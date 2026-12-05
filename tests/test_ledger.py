"""Crash-safe, logically exactly-once history ingestion.

Every test kills processing at one point (``ledger.Crash``), restarts the
server from what was on disk, lets the phone retry as it does (same batch ID,
same content, until it hears a receipt) and then compares the stored
statistics with what the phone sent. A test passes only when the stored
totals equal the expected totals: an HTTP 200 alone is never the check.
"""

import asyncio

import pytest

from model import Disk, FakeRecorder, HistoryServer, ledger, logic, payload

DEVICE, OTHER = "3f2a91bc-0000-4000-8000-00000000000b", "7c1d0e22-0000-4000-8000-00000000000c"
H = 1_700_000_000 // 3600 * 3600  # an hour boundary
NOW = H + 400 * 3600
STEPS = "health.steps"
SID = logic.statistic_id(DEVICE, STEPS)


def run(coro):
    return asyncio.run(coro)


def deliver(disk, recorder, device, batch, body, *, crash=None, crash_import=None, attempts=5):
    """The phone: send until a receipt naming this batch arrives. Restart the server after each crash."""
    server = HistoryServer(disk, recorder, NOW)
    server.fault_at, server.importer.crash_at = crash, crash_import
    for _ in range(attempts):
        try:
            status, answer = run(server.history(device, batch, body))
        except ledger.Crash:
            server = HistoryServer(disk, recorder, NOW)  # Home Assistant restarts; memory is gone
            continue
        if status == 200 and answer.get("batch") == batch and answer.get("ok"):
            return answer
        if status in (409, 422):
            return answer
    raise AssertionError("never confirmed")


def rows(values, start=H):
    return [[start + i * 3600, v] for i, v in enumerate(values)]


POINTS = ["before_validation", "after_validation", "after_pending", "after_import", "before_receipt", "after_receipt"]


@pytest.mark.parametrize("point", POINTS)
def test_a_crash_at_any_step_ends_with_each_hour_counted_once(point):
    disk, recorder = Disk(), FakeRecorder()
    deliver(disk, recorder, DEVICE, "batch-0001", payload(STEPS, rows([100, 200, 300])))
    later = payload(STEPS, rows([50, 60], start=H + 10 * 3600))
    deliver(disk, recorder, DEVICE, "batch-0003", later)
    answer = deliver(disk, recorder, DEVICE, "batch-0002", payload(STEPS, rows([110, 0, 300, 400])), crash=point)
    assert answer["ok"] and answer["rows"] == 4
    assert recorder.totals(SID) == {H: 110, H + 3600: 0, H + 7200: 300, H + 10800: 400, H + 36000: 50, H + 39600: 60}
    assert recorder.continuous(SID), "the running sum continues across every join"
    assert disk.files["receipts"][DEVICE]["batch-0002"]["state"] == "committed"


@pytest.mark.parametrize("where", ["mid_write", "between_write_and_adjust"])
def test_a_crash_during_persistence_heals_on_the_retry(where):
    disk, recorder = Disk(), FakeRecorder()
    deliver(disk, recorder, DEVICE, "batch-0001", payload(STEPS, rows([10] * 6)))
    deliver(disk, recorder, DEVICE, "batch-0002", payload(STEPS, rows([1, 2, 3])), crash_import=where)
    assert recorder.totals(SID) == {H: 1, H + 3600: 2, H + 7200: 3, H + 10800: 10, H + 14400: 10, H + 18000: 10}
    assert recorder.continuous(SID)
    assert recorder.series[SID][H + 18000]["sum"] == 36


def test_0_5_0_left_a_gap_in_the_running_sum_after_that_crash():
    """The old rule: move later rows by (new span total - old span total). After a
    crash between writing the span and moving them, the retry sees the span
    already rewritten, computes zero, and the gap stays for good."""
    recorder = FakeRecorder()
    sid = SID
    recorder.add(sid, {H + i * 3600: {"state": 10, "sum": 10 * (i + 1)} for i in range(6)})
    existing = {h: r["state"] for h, r in recorder.rows(sid, H, H + 3 * 3600)}
    new = {H: 1, H + 3600: 2, H + 7200: 3}
    written, _ = logic.merge_sum(existing, new, 0.0)
    recorder.add(sid, {h: {"state": a, "sum": s} for h, a, s in written})  # then the crash
    existing = {h: r["state"] for h, r in recorder.rows(sid, H, H + 3 * 3600)}
    _, old_delta = logic.merge_sum(existing, new, 0.0)  # the retry under 0.5.0
    assert old_delta == 0 and not recorder.continuous(sid)
    following = recorder.rows(sid, H + 3 * 3600, None)[0][1]
    assert logic.continuity_delta(written[-1][2], (following["state"], following["sum"])) == -24


def test_an_identical_retry_returns_the_original_receipt_without_importing_again():
    disk, recorder = Disk(), FakeRecorder()
    body = payload(STEPS, rows([5, 6]))
    first = deliver(disk, recorder, DEVICE, "batch-0001", body)
    writes = recorder.writes
    again = deliver(disk, recorder, DEVICE, "batch-0001", body)
    assert again == {**first, "repeat": True}
    assert recorder.writes == writes


def test_a_batch_id_reused_for_other_content_is_refused_and_changes_nothing():
    disk, recorder = Disk(), FakeRecorder()
    deliver(disk, recorder, DEVICE, "batch-0001", payload(STEPS, rows([5, 6])))
    answer = deliver(disk, recorder, DEVICE, "batch-0001", payload(STEPS, rows([500, 600])))
    assert answer["error"] == "batch_conflict"
    assert recorder.totals(SID) == {H: 5, H + 3600: 6}
    # Also while the first attempt is still pending after a crash.
    deliver_pending = HistoryServer(disk, recorder, NOW)
    deliver_pending.fault_at = "after_pending"
    with pytest.raises(ledger.Crash):
        run(deliver_pending.history(DEVICE, "batch-0002", payload(STEPS, rows([7]))))
    assert deliver(disk, recorder, DEVICE, "batch-0002", payload(STEPS, rows([8])))["error"] == "batch_conflict"


def test_concurrent_duplicates_import_once():
    disk, recorder = Disk(), FakeRecorder()
    server = HistoryServer(disk, recorder, NOW)
    body = payload(STEPS, rows([1, 2, 3]))

    async def both():
        return await asyncio.gather(*(server.history(DEVICE, "batch-0001", body) for _ in range(4)))

    answers = run(both())
    assert [status for status, _ in answers].count(200) == 1
    assert all(answer["error"] == "in_progress" for status, answer in answers if status != 200)
    assert deliver(disk, recorder, DEVICE, "batch-0001", body)["repeat"] is True
    assert recorder.totals(SID) == {H: 1, H + 3600: 2, H + 7200: 3}


def test_a_refusal_is_remembered_and_never_imports_anything():
    disk, recorder = Disk(), FakeRecorder()
    bad = payload(STEPS, [[H + 1, 5]])  # not on the hour
    answer = deliver(disk, recorder, DEVICE, "batch-0001", bad)
    assert answer["ok"] is False and answer["error"] == "invalid_batch"
    assert deliver(disk, recorder, DEVICE, "batch-0001", bad)["repeat"] is True
    assert recorder.series == {}


def test_a_full_disk_never_gives_a_receipt_it_cannot_repeat():
    disk, recorder = Disk(), FakeRecorder()
    server = HistoryServer(disk, recorder, NOW)
    disk.full = True
    status, answer = run(server.history(DEVICE, "batch-0001", payload(STEPS, rows([4]))))
    assert (status, answer["error"]) == (503, "storage_unavailable")
    assert recorder.series == {}, "nothing is written before its intent is on disk"
    disk.full = False
    assert deliver(disk, recorder, DEVICE, "batch-0001", payload(STEPS, rows([4])))["ok"]

    # Full only when the receipt is saved: imported, verified, but not confirmed.
    original = disk.saver
    calls = []

    def flaky(name, source):
        save = original(name, source)

        async def maybe():
            calls.append(name)
            if len(calls) == 2:
                raise OSError(28, "No space left on device")
            await save()
        return maybe

    disk.saver = flaky
    server = HistoryServer(disk, recorder, NOW)
    status, answer = run(server.history(DEVICE, "batch-0002", payload(STEPS, rows([9], start=H + 3600))))
    assert status == 503
    assert server.ledger.get(DEVICE, "batch-0002")["state"] == "pending", "no receipt held only in memory"
    disk.saver = original
    assert deliver(disk, recorder, DEVICE, "batch-0002", payload(STEPS, rows([9], start=H + 3600)))["ok"]
    assert recorder.totals(SID) == {H: 4, H + 3600: 9} and recorder.continuous(SID)


def test_a_phone_that_crashes_while_processing_its_receipt_hears_it_again():
    disk, recorder = Disk(), FakeRecorder()
    body = payload(STEPS, rows([3, 4]))
    first = deliver(disk, recorder, DEVICE, "batch-0001", body)
    # The phone died before marking the batch done; it sends it again after relaunch.
    server = HistoryServer(disk, recorder, NOW)  # and Home Assistant restarted meanwhile
    status, again = run(server.history(DEVICE, "batch-0001", body))
    assert status == 200 and again["repeat"] and again["rows"] == first["rows"]
    assert recorder.totals(SID) == {H: 3, H + 3600: 4}


def test_out_of_order_updates_in_the_order_the_phone_sends_them():
    """The phone holds back a newer batch for a metric until the older one is
    confirmed (SyncEngine), so the newest reading of each hour is what stays."""
    disk, recorder = Disk(), FakeRecorder()
    deliver(disk, recorder, DEVICE, "batch-0001", payload(STEPS, rows([10, 20, 30])), crash="after_import")
    deliver(disk, recorder, DEVICE, "batch-0002", payload(STEPS, rows([11, 21, 31, 41])))
    assert recorder.totals(SID) == {H: 11, H + 3600: 21, H + 7200: 31, H + 10800: 41}
    # Back-filling older history after newer hours exist moves the later sums, once.
    deliver(disk, recorder, DEVICE, "batch-0003", payload(STEPS, rows([7, 8], start=H - 2 * 3600)))
    assert recorder.continuous(SID) and recorder.series[SID][H + 10800]["sum"] == 7 + 8 + 11 + 21 + 31 + 41


def test_devices_are_kept_apart_even_with_the_same_batch_id():
    disk, recorder = Disk(), FakeRecorder()
    deliver(disk, recorder, DEVICE, "batch-0001", payload(STEPS, rows([1])))
    answer = deliver(disk, recorder, OTHER, "batch-0001", payload(STEPS, rows([1000])))
    assert answer["ok"] and not answer.get("repeat")
    assert recorder.totals(SID) == {H: 1}
    assert recorder.totals(logic.statistic_id(OTHER, STEPS)) == {H: 1000}


def test_mean_metrics_survive_crashes_too():
    disk, recorder = Disk(), FakeRecorder()
    body = payload("health.heart_rate", [[H, 60, 50, 70], [H + 3600, 65, 55, 80]])
    deliver(disk, recorder, DEVICE, "batch-0001", body, crash="after_import")
    assert recorder.series[logic.statistic_id(DEVICE, "health.heart_rate")] == {H: (60, 50, 70), H + 3600: (65, 55, 80)}


def test_a_0_5_0_ledger_is_read_as_committed_receipts():
    old = {DEVICE: {"batch-0001": {"ok": True, "rows": 3, "at": NOW - 10}}}
    restored = ledger.HistoryLedger.from_dict(old, NOW)
    verdict, row = restored.begin(DEVICE, "batch-0001", "anything", NOW)
    assert verdict == "repeat" and row["rows"] == 3


def test_the_ledger_stays_bounded():
    book = ledger.HistoryLedger(keep=1000, per_device=50)
    for i in range(500):
        book.begin(DEVICE, f"batch-{i:04}", "s", 10_000 + i)
        book.finish(DEVICE, f"batch-{i:04}", "s", {"ok": True, "rows": 1}, 10_000 + i)
    assert book.diagnostics()["records"] == 50
    assert ledger.HistoryLedger.from_dict(book.to_dict(), 20_000, keep=1000).diagnostics()["records"] == 0


def test_a_commit_visible_only_after_the_first_read_still_gets_its_receipt():
    """The observed 500: hours stored correctly, receipt withheld, because the one
    read-back ran before the recorder's commit was visible. Re-read before believing it."""
    disk, recorder = Disk(), FakeRecorder()
    deliver(disk, recorder, DEVICE, "batch-0001", payload(STEPS, rows([10] * 6)))
    body = payload(STEPS, rows([1, 2, 3]))  # rewrites the first hours: later sums must move

    old = HistoryServer(disk, recorder, NOW)
    old.importer.single_read = True
    recorder.lag = 1
    status, answer = run(old.history(DEVICE, "batch-0002", body))
    assert (status, answer["error"]) == (500, "unverified"), "one read reproduces the withheld receipt"
    assert recorder.totals(SID)[H] == 1 and recorder.continuous(SID), "while the hours are in fact stored"

    disk2, recorder2 = Disk(), FakeRecorder()
    deliver(disk2, recorder2, DEVICE, "batch-0001", payload(STEPS, rows([10] * 6)))
    server = HistoryServer(disk2, recorder2, NOW)
    recorder2.lag = 1
    status, answer = run(server.history(DEVICE, "batch-0002", body))
    assert status == 200 and answer["ok"] and server.importer.reads == 2
    assert recorder2.totals(SID) == {H: 1, H + 3600: 2, H + 7200: 3, H + 10800: 10, H + 14400: 10, H + 18000: 10}
    assert recorder2.continuous(SID)


def test_a_commit_that_never_shows_gets_no_receipt():
    disk, recorder = Disk(), FakeRecorder()
    server = HistoryServer(disk, recorder, NOW)
    recorder.lag = 100
    status, answer = run(server.history(DEVICE, "batch-0001", payload(STEPS, rows([4, 5]))))
    assert (status, answer["error"]) == (500, "unverified")
    assert server.importer.reads == logic.READ_BACK_ATTEMPTS
    assert server.ledger.get(DEVICE, "batch-0001")["state"] == "pending", "never committed on an unseen write"
    recorder.lag, recorder._stale_reads = 0, 0
    assert deliver(disk, recorder, DEVICE, "batch-0001", payload(STEPS, rows([4, 5])))["ok"]
    assert recorder.totals(SID) == {H: 4, H + 3600: 5} and recorder.continuous(SID)


def test_read_back_problems_carry_counts_never_values():
    problem = logic.mismatch("sum", {H: 1234.0, H + 3600: 5678.0}, {H: 1234.0})
    assert problem == "1 of 2 hours as sent, 1 missing"
    assert "1234" not in problem and "5678" not in problem


# ---- what diagnostics say about each phone's committed history (the device test reads this) ----

def test_receipts_never_carry_the_private_fields():
    disk, recorder = Disk(), FakeRecorder()
    first = deliver(disk, recorder, DEVICE, "batch-p001", payload(STEPS, rows([4, 5])))
    again = deliver(disk, recorder, DEVICE, "batch-p001", payload(STEPS, rows([4, 5])))
    for answer in (first, again):
        assert set(answer) <= {"ok", "rows", "batch", "repeat"}


def test_diagnostics_tell_historical_from_recent_commits_per_phone():
    disk, recorder = Disk(), FakeRecorder()
    deliver(disk, recorder, DEVICE, "batch-h001", payload(STEPS, rows([1, 2, 3])))  # 400 hours before NOW: historical
    deliver(disk, recorder, DEVICE, "batch-r001", payload(STEPS, rows([7], start=NOW - 5 * 3600)))  # recent
    deliver(disk, recorder, OTHER, "batch-o001", payload(STEPS, rows([9], start=NOW - 3600)))
    server = HistoryServer(disk, recorder, NOW)  # after a restart: the summary comes from what was saved
    summary = server.ledger.diagnostics()["by_device"]
    mine, other = summary[ledger.device_key(DEVICE)], summary[ledger.device_key(OTHER)]
    steps = mine["metrics"][STEPS]
    assert (mine["committed"], steps["committed"], steps["historical"], steps["rows"]) == (2, 2, 1, 4)
    assert steps["oldest_hour"] == H and steps["last_historical_at"] == steps["last_at"] == NOW
    assert other["metrics"][STEPS]["historical"] == 0 and other["metrics"][STEPS]["last_historical_at"] is None
    text = str(server.ledger.diagnostics())
    assert DEVICE not in text and OTHER not in text and DEVICE[:8] not in text and "batch-" not in text


def test_refusals_and_old_receipts_are_counted_but_never_as_history():
    book = ledger.HistoryLedger.from_dict({DEVICE: {"batch-0001": {"ok": True, "rows": 3, "at": NOW - 10}}}, NOW)
    book.begin(DEVICE, "batch-x", "s", NOW)
    book.finish(DEVICE, "batch-x", "s", {"ok": False, "error": "invalid_batch"}, NOW)
    mine = book.diagnostics()["by_device"][ledger.device_key(DEVICE)]
    assert (mine["committed"], mine["rejected"], mine["metrics"], mine["last_rejected_at"]) == (1, 1, {}, NOW)


def test_commit_times_keep_the_order_of_moments_within_one_second():
    book = ledger.HistoryLedger()
    book.begin(DEVICE, "batch-t", "s", NOW + 0.4)
    book.finish(DEVICE, "batch-t", "s", {"ok": True, "rows": 1}, NOW + 0.4, {"metric": STEPS, "first": H})
    assert book.diagnostics()["by_device"][ledger.device_key(DEVICE)]["metrics"][STEPS]["last_at"] > NOW + 0.3
