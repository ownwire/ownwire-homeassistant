"""History in groups (protocol 6): the same promises as one batch per request, far fewer disk writes."""

import asyncio

from model import Disk, FakeRecorder, ModelImporter, ledger, logic, payload

DEVICE = "3f2a91bc-0000-4000-8000-00000000000b"
H = 1_700_000_000 // 3600 * 3600
NOW = H + 4000 * 3600
STEPS, ENERGY = "health.steps", "health.active_energy"


def rows(values, start=H):
    return [[start + i * 3600, v] for i, v in enumerate(values)]


class CountingDisk(Disk):
    def __init__(self):
        super().__init__()
        self.saves = 0

    def saver(self, name, source):
        inner = super().saver(name, source)

        async def save():
            self.saves += 1
            await inner()
        return save


def group(disk, recorder, items, importer=None):
    book = ledger.HistoryLedger.from_dict(disk.files.get("receipts"), NOW)
    importer = importer or ModelImporter(recorder, NOW)
    results = asyncio.run(ledger.ingest_group(book, disk.saver("receipts", book.to_dict), importer, DEVICE, items,
                                              NOW, logic.InvalidPayload))
    return results, book


def test_a_group_imports_every_batch_and_saves_the_ledger_twice_not_twice_per_batch():
    disk, recorder = CountingDisk(), FakeRecorder()
    items = [(f"batch-{i:04d}", payload(STEPS, rows([i + 1, i + 2], start=H + i * 7200))) for i in range(20)]
    results, _ = group(disk, recorder, items)
    assert [status for status, _ in results] == [200] * 20
    assert all(answer["rows"] == 2 and answer["batch"] == items[i][0] for i, (_, answer) in enumerate(results))
    assert disk.saves == 2
    sid = logic.statistic_id(DEVICE, STEPS)
    assert sum(recorder.totals(sid).values()) == sum((i + 1) + (i + 2) for i in range(20))
    assert recorder.continuous(sid)


def test_a_repeated_group_is_answered_from_receipts_without_importing_again():
    disk, recorder = CountingDisk(), FakeRecorder()
    items = [("batch-0001", payload(STEPS, rows([5, 6])))]
    group(disk, recorder, items)
    results, _ = group(disk, recorder, items)
    assert results[0][0] == 200 and results[0][1]["repeat"]


def test_a_refused_batch_does_not_stop_the_rest():
    disk, recorder = Disk(), FakeRecorder()
    bad = payload(STEPS, rows([1]))
    bad["kind"] = "nonsense"
    items = [("batch-0001", bad), ("batch-0002", payload(ENERGY, rows([7, 8])))]
    results, _ = group(disk, recorder, items)
    assert [s for s, _ in results] == [422, 200]


def test_after_a_failed_batch_its_items_later_batches_wait_and_other_items_go_on():
    disk, recorder = Disk(), FakeRecorder()

    class Failing(ModelImporter):
        async def async_import(self, batch):
            if min(batch.rows) == H:
                raise RuntimeError("recorder hiccup")
            await super().async_import(batch)

    items = [("batch-0001", payload(STEPS, rows([1, 2]))),
             ("batch-0002", payload(STEPS, rows([3], start=H + 7200))),
             ("batch-0003", payload(ENERGY, rows([4], start=H + 3600)))]
    results, book = group(disk, recorder, items, Failing(recorder, NOW))
    assert [(s, a.get("error")) for s, a in results] == [(500, "import_failed"), (409, "in_progress"), (200, None)]
    # Both waiting batches are still pending, so a retry imports them in order.
    results, _ = group(disk, recorder, items[:2])
    assert [s for s, _ in results] == [200, 200]
    sid = logic.statistic_id(DEVICE, STEPS)
    assert recorder.totals(sid) == {H: 1, H + 3600: 2, H + 7200: 3} and recorder.continuous(sid)


def test_no_receipt_is_given_when_the_ledger_cannot_be_saved():
    disk, recorder = Disk(), FakeRecorder()
    disk.full = True
    results, _ = group(disk, recorder, [("batch-0001", payload(STEPS, rows([1])))])
    assert results[0] == (503, {"error": "storage_unavailable", "batch": "batch-0001"})
    assert recorder.totals(logic.statistic_id(DEVICE, STEPS)) == {}


def test_checks_prepared_in_a_worker_thread_give_the_same_answers_as_checks_done_inline():
    """0.10.1 works out digests and validation off the event loop; the answers must not change."""
    bad = payload(STEPS, rows([1]))
    bad["unit"] = "km"
    items = [("batch-0001", payload(STEPS, rows([5, 6]))), ("batch-0002", bad),
             ("batch-0003", payload(ENERGY, rows([1.5, 2.5])))]
    inline, _ = group(Disk(), FakeRecorder(), items)

    disk, recorder = Disk(), FakeRecorder()
    book = ledger.HistoryLedger.from_dict(None, NOW)
    importer = ModelImporter(recorder, NOW)
    prepared = ledger.prepare(items, DEVICE, importer.parse, logic.InvalidPayload)
    worker = asyncio.run(ledger.ingest_group(book, disk.saver("receipts", book.to_dict), importer, DEVICE, items,
                                             NOW, logic.InvalidPayload, prepared))
    assert worker == inline
    assert [status for status, _ in worker] == [200, 422, 200]
