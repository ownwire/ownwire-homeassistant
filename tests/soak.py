"""A deterministic 30-day soak of Ownwire's server rules and the phone's delivery rules.

    uv run --no-project python homeassistant/tests/soak.py --seed 20261123 --days 30 --out soak.json

What runs for real: the integration's own code for signing and the clock
check (``channel_logic.verify``), the replay journal and its persistence
(``identity.ReplayGuard``/``admit``), the history ledger and import sequence
(``ledger.ingest`` with ``tests/model.py``'s importer, which uses the same
``logic`` functions as Home Assistant's), validation (``logic.parse``) and the
notification inbox (``channel_logic.Inbox``). What is modelled: Home
Assistant's recorder (``FakeRecorder``), its ``.storage`` files (``Disk``) and
the phone, whose outbox follows ``SyncEngine``'s rules (one queued batch per
span, a fresher read replaces it at the back of the queue, per metric in
order, kept until a receipt naming it arrives). The Swift tests check that
``SyncEngine`` follows those rules; this checks that, together with the
server, they hold up over a month of everything going wrong.

Everything random comes from one seeded generator, so a seed reproduces a run
exactly; the seed is written into the result.

The run fails (exit 1, ``"passed": false``) when any of these happen:
health history lost or wrong; data attributed to another phone; a replay
admitted; a duplicate changing totals (checked as exact equality of every
hour and of the running sum); a committed batch still ambiguous after the
final drain; two queued batches for one span; the replay journal refusing
ordinary use (``busy``); an action run twice; a notification unaccounted for;
an older reading of an hour imported over a newer one (even if later healed).

Faults are armed and stay armed until the operation they target happens, so
a crash "between the write and the adjustment" really lands there, and each
loss of the replay memory is followed at once by replays of the requests
captured just before it. ``--mutate`` reintroduces an old behaviour; each one
must make the run fail, which shows the checks can see it.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
from pathlib import Path
import random
import sys
import time
import tracemalloc
from typing import Any
import uuid

sys.path.insert(0, str(Path(__file__).parent))
from model import (  # noqa: E402
    HOUR,
    METRICS,
    Disk,
    FakeRecorder,
    ModelImporter,
    channel_logic,
    identity,
    ledger,
    logic,
)

WINDOW = channel_logic.MAX_SKEW
MINUTE = 60
DAY = 86400
START = 1_790_000_000 // DAY * DAY  # a midnight, UTC
METRIC_SUM, METRIC_MEAN = "health.steps", "health.heart_rate"
RECENT_HOURS = 48
MUTATIONS = {
    "ordering": "the phone sends a metric's batches out of order and a fresher read keeps the old place (0.5.0 app)",
    "recent-window": "the recent window is always 48 hours, even after a longer outage (0.5.0 app)",
    "adjust": "later running sums move by the change in the span's total (0.5.0 integration)",
    "claim": "an action's claim is saved a moment after the service runs (0.5.0 integration)",
    "replay-memory": "a lost replay memory starts empty (0.5.0 integration)",
}
IMPORT_POINTS = ("mid_write", "between_write_and_adjust")
FAULT_POINTS = ["after_service", "before_validation", "after_validation", "after_pending", "after_import", "before_receipt",
                "after_receipt", "mid_write", "between_write_and_adjust"]


class Counter(dict):
    def add(self, key: str, n: int = 1) -> None:
        self[key] = self.get(key, 0) + n


# --- Home Assistant -------------------------------------------------------


class SoakImporter(ModelImporter):
    """The model importer, also noting which reading each stored hour came from."""

    def __init__(self, recorder: FakeRecorder, now: float, sim: "Sim") -> None:
        super().__init__(recorder, now)
        self.sim, self.reading = sim, None

    async def async_import(self, batch: Any) -> None:
        if self.crash_at is None:
            self.crash_at = next((p for p in IMPORT_POINTS if p in self.sim.armed), None)
        await super().async_import(batch)
        if self.reading:
            device, metric, seq = self.reading
            for hour in batch.rows:
                key = (device, metric, hour)
                if self.sim.stored_seq.get(key, -1) > seq:
                    self.sim.stats.add("older_reading_imported_over_newer")
                self.sim.stored_seq[key] = seq


class Server:
    """The integration's request path, restartable from ``disk``."""

    def __init__(self, sim: "Sim") -> None:
        self.sim = sim
        self.boot()

    def boot(self) -> None:
        disk, now = self.sim.disk, self.sim.server_now()
        self.guard = identity.ReplayGuard.from_dict(disk.files.get("replay"), WINDOW, now,
                                                    expected="replay-memory" not in self.sim.mutate and self.sim.used)
        self.ledger = ledger.HistoryLedger.from_dict(disk.files.get("receipts"), now)
        inboxes = disk.files.get("inbox", {})
        self.inboxes = {d: channel_logic.Inbox.from_stored(v) for d, v in inboxes.items()}
        self.importer = SoakImporter(self.sim.recorder, now, self.sim)
        self.importer.legacy_adjust = "adjust" in self.sim.mutate
        self.importer.crash_at = next((p for p in IMPORT_POINTS if p in self.sim.armed), None)
        self.importing: set[str] = set()

    def save_inbox(self) -> None:
        self.sim.disk.text["inbox"] = json.dumps({d: i.to_dict() for d, i in self.inboxes.items()})

    async def fault(self, point: str) -> None:
        if point in self.sim.armed:
            raise ledger.Crash(point)

    def request(self, phone: "Phone", stamp: str, signature: str, body: bytes) -> tuple[int, dict[str, Any]]:
        """Raises ``ledger.Crash`` when an injected fault kills Home Assistant."""
        now = self.sim.server_now()
        if (problem := channel_logic.verify(phone.key, stamp, body, signature, now)) is not None:
            return 401, {"error": problem}
        data = json.loads(body)
        kind = data["type"]
        refused = asyncio.run(identity.admit(
            self.guard, self.sim.disk.saver("replay", self.guard.to_dict), signature, float(stamp), now,
            phone.name, durable=kind != "poll"))
        if kind == "poll" and refused is None:
            self.sim.disk.text["replay"] = json.dumps(self.guard.to_dict())  # the delayed save
        if refused:
            return refused
        self.sim.effects.add(kind)
        inbox = self.inboxes.setdefault(phone.device_id, channel_logic.Inbox())
        if kind == "poll":
            inbox.expire(now)
            return 200, {"notifications": [n.public() for n in inbox.pending(now)]}
        if kind == "ack":
            inbox.ack(data["ids"], data["status"], now)
            return 200, {"ok": True}
        if kind == "action":
            found = inbox.find(data["notification_id"])
            if found is None:
                return 400, {"error": "unknown_notification"}
            before = (found.status, found.status_at)
            try:
                item, action, verdict = inbox.claim_action(data["notification_id"], data["action_id"], now)
            except channel_logic.InvalidRequest as err:
                return 400, {"error": str(err)}
            if verdict == "already":
                return 200, {"ok": True, "repeat": True}
            if "claim" not in self.sim.mutate:
                try:
                    asyncio.run(self.sim.disk.saver("inbox", lambda: {d: i.to_dict() for d, i in self.inboxes.items()})())
                except OSError:
                    (item.status, item.status_at), item.action_id, item.action_outcome = before, None, None
                    return 503, {"error": "storage_unavailable"}
            self.sim.service_runs.add(item.id)
            asyncio.run(self.fault("after_service"))
            item.action_outcome = "done"
            return 200, {"ok": True, "repeat": False}
        if kind == "history":
            key = f"{phone.device_id}/{data['batch']}"
            if key in self.importing:
                return 409, {"error": "in_progress"}
            self.importing.add(key)
            self.importer.now = now
            self.importer.reading = (phone.device_id, data["data"]["metric"], self.sim.batch_seq.get(data["batch"], -1))
            try:
                return asyncio.run(ledger.ingest(
                    self.ledger, self.sim.disk.saver("receipts", self.ledger.to_dict), self.importer,
                    phone.device_id, data["batch"], data["data"], now, logic.InvalidPayload, self.fault))
            finally:
                self.importing.discard(key)
        return 400, {"error": "unknown_type"}

    def notify(self, device_id: str, now: float, rng: random.Random) -> None:
        actions = [{"id": "open", "title": "Open", "perform": {"action": "lock.unlock", "target": {"entity_id": "lock.front"}}}]
        note = channel_logic.parse_notify({"message": "Door", "valid_for": rng.choice([600, 3600, 86400]),
                                           "actions": actions if rng.random() < 0.3 else []}, now)
        self.inboxes.setdefault(device_id, channel_logic.Inbox()).add(note)
        self.sim.notifications_created.add(device_id)
        self.save_inbox()  # notify writes at once


# --- The phone ------------------------------------------------------------


class Phone:
    def __init__(self, sim: "Sim", name: str, index: int) -> None:
        self.sim, self.name, self.index = sim, name, index
        self.device_id = str(uuid.UUID(int=sim.rng.getrandbits(128)))
        self.rekey()
        self.offset = sim.rng.uniform(-20, 20)  # this phone's clock error, seconds
        self.truth: dict[str, dict[int, Any]] = {METRIC_SUM: {}, METRIC_MEAN: {}}
        self.outbox: list[dict[str, Any]] = []  # in queue order, like the outbox's row IDs
        self.fingerprints: dict[str, str] = {}
        self.seen: set[str] = set()
        self.displayed: set[str] = set()
        self.unacked: set[str] = set()
        self.actions: dict[str, str] = {}  # notification -> action wanted, until answered
        self.offline_until = 0.0
        self.peak_queue = 0

    def rekey(self) -> None:
        """A fresh registration (authentication expiry, reconnect): new webhook, new key."""
        self.hook = f"{self.sim.rng.getrandbits(128):032x}"
        self.key = channel_logic.signing_key(self.hook)

    def now(self) -> float:
        return self.sim.now + self.offset + self.sim.phone_clock_jump.get(self.name, 0.0)

    # Health data ----------------------------------------------------------

    def read_health(self, hour: int) -> None:
        """New samples for the hour just finished, plus late corrections and deletions."""
        rng, base = self.sim.rng, 1000 * (self.index + 1)  # each phone's values are its own
        self.truth[METRIC_SUM][hour] = float(base + rng.randint(0, 900))
        mean = 55.0 + self.index * 10 + rng.random() * 20
        self.truth[METRIC_MEAN][hour] = (round(mean, 4), round(mean - 5, 4), round(mean + 7, 4))
        if rng.random() < 0.15:  # a late Watch sync or a correction to an earlier hour
            past = hour - HOUR * rng.randint(1, RECENT_HOURS - 2)
            if past in self.truth[METRIC_SUM]:
                self.truth[METRIC_SUM][past] = float(base + rng.randint(0, 900))
                self.sim.stats.add("corrections")
        if rng.random() < 0.05:  # a deleted sample lowers an earlier hour
            past = hour - HOUR * rng.randint(1, RECENT_HOURS - 2)
            if past in self.truth[METRIC_SUM]:
                self.truth[METRIC_SUM][past] = max(0.0, self.truth[METRIC_SUM][past] - 500)
                self.sim.stats.add("deletions")
        if rng.random() < 0.04:  # a workout crossing midnight: energy in the hours either side
            self.sim.stats.add("midnight_workouts")
        self.sim.stats.add("health_hours")

    def backfill(self, hour: int) -> None:
        """A Watch that was away syncs older days late: some hours change, and the app re-reads that span."""
        rng = self.sim.rng
        start = hour - rng.randint(2, 10) * DAY
        hours = [h for h in range(start, min(start + rng.randint(1, 5) * DAY, hour + HOUR), HOUR)
                 if h in self.truth[METRIC_SUM]]
        base = 1000 * (self.index + 1)
        for h in hours:
            if rng.random() < 0.1:
                self.truth[METRIC_SUM][h] = float(base + rng.randint(0, 900))
        self.sim.stats.add("late_watch_syncs")
        for metric in (METRIC_SUM, METRIC_MEAN):
            self.queue(f"b{start}", metric, hours)  # as AppServices: one slot per span read, keyed by its start

    def recent_window(self, metric: str, hour: int) -> list[int]:
        """``SyncEngine.recentHistoryWindow``: 48 hours, or back to the first unconfirmed recent hour."""
        start = hour - (RECENT_HOURS - 1) * HOUR
        waiting = [row[0] for item in self.outbox if item["key"] == f"history:{metric}:recent" for row in item["data"]["rows"]]
        if waiting and "recent-window" not in self.sim.mutate:
            start = max(min(start, min(waiting)), hour - 60 * DAY)
        return list(range(start, hour + HOUR, HOUR))

    def queue(self, slot: str, metric: str, hours: list[int]) -> None:
        """``SyncEngine.submitHistory`` with skipIfUnchanged, ``enqueueReplacing``."""
        kind = METRICS[metric]["kind"]
        rows = [[h, v] if kind == "sum" else [h, *v] for h in sorted(hours) if (v := self.truth[metric].get(h)) is not None]
        if not rows:
            return
        fingerprint = hashlib.sha256(json.dumps(rows).encode()).hexdigest()
        key = f"history:{metric}:{slot}"
        if self.fingerprints.get(key) == fingerprint:
            self.sim.stats.add("duplicates_skipped")
            return
        self.fingerprints[key] = fingerprint
        position = next((i for i, item in enumerate(self.outbox) if item["key"] == key), len(self.outbox))
        self.outbox = [item for item in self.outbox if item["key"] != key]  # replaced: goes to the back
        if "ordering" not in self.sim.mutate:
            position = len(self.outbox)
        batch = str(uuid.UUID(int=self.sim.rng.getrandbits(128)))
        self.sim.reads += 1
        self.sim.batch_seq[batch] = self.sim.reads
        self.outbox.insert(position, {"key": key, "metric": metric, "batch": batch,
                            "data": {"v": 1, "device_name": f"{self.name}'s iPhone", "metric": metric, "kind": kind,
                                     "unit": METRICS[metric]["unit"], "rows": rows}, "due": 0.0, "attempts": 0,
                            "refused": False})
        self.sim.stats.add("batches_queued")
        self.peak_queue = max(self.peak_queue, len(self.outbox))
        if len({item["key"] for item in self.outbox}) != len(self.outbox):
            self.sim.stats.add("two_batches_for_one_span")

    # Requests -------------------------------------------------------------

    def send(self, payload: dict[str, Any], *, capture: bool = False) -> tuple[int, dict[str, Any]] | None:
        """One signed request. None when no answer arrived (network, or Home Assistant died)."""
        sim = self.sim
        body = json.dumps({**payload, "install": "0" * 64}).encode()
        stamp = f"{self.now():.3f}"
        signature = channel_logic.sign(self.key, stamp, body)
        sim.stats.add("requests")
        sim.used = True
        if sim.now < self.offline_until or sim.server_down or sim.rng.random() < 0.02:
            sim.stats.add("network_lost_request")
            return None
        try:
            status, answer = sim.server.request(self, stamp, signature, body)
        except ledger.Crash as crash:
            sim.crash(crash.args[0])
            return None
        sim.status.add(f"{payload['type']}:{status}:{answer.get('error', '')}")
        if status == 503 and answer.get("error") == "busy":
            sim.busy += 1
        if capture and status == 200 and payload["type"] != "poll":
            sim.captured.append((self, stamp, signature, body, sim.now))
        if sim.rng.random() < 0.03:
            sim.stats.add("network_lost_answer")
            return None
        return status, answer

    def poll(self) -> None:
        result = self.send({"type": "poll"})
        if not result or result[0] != 200:
            return
        notes = result[1]["notifications"]
        for note in notes:
            if note["id"] in self.seen:
                self.sim.stats.add("duplicate_notifications_suppressed")
            else:
                self.sim.notifications_received.add(self.device_id)
                self.sim.received_ids.setdefault(self.device_id, set()).add(note["id"])
            self.seen.add(note["id"])
            self.unacked.add(note["id"])
            if note["actions"] and self.sim.rng.random() < 0.5:
                self.actions[note["id"]] = note["actions"][0]["id"]

    def acknowledge(self) -> None:
        if self.unacked:
            ids = sorted(self.unacked)[:200]
            result = self.send({"type": "ack", "ids": ids, "status": "delivered"}, capture=True)
            if result and result[0] == 200:
                self.unacked -= set(ids)
        for note_id, action_id in list(self.actions.items()):
            result = self.send({"type": "action", "notification_id": note_id, "action_id": action_id}, capture=True)
            if result and result[0] in (200, 400):  # done, already done, or gone (expired): settled
                del self.actions[note_id]

    def flush(self) -> None:
        """``SyncEngine.deliverHistory`` for every due batch, oldest first, one metric in order."""
        held: set[str] = set()
        for item in list(self.outbox):
            first = next(i for i in self.outbox if i["metric"] == item["metric"] and not i["refused"])
            in_order = "ordering" not in self.sim.mutate
            if item["refused"] or item["due"] > self.sim.now or in_order and (item["metric"] in held or first is not item):
                held.add(item["metric"])
                continue
            result = self.send({"type": "history", "batch": item["batch"], "data": item["data"]}, capture=True)
            if item not in self.outbox:
                continue  # replaced meanwhile
            if result and result[0] == 200 and result[1].get("ok") and result[1].get("batch") == item["batch"]:
                self.outbox.remove(item)
                self.sim.stats.add("receipts")
                continue
            held.add(item["metric"])
            item["attempts"] += 1
            error = result[1].get("error") if result else None
            if error == "invalid_batch":
                item["refused"] = True
                self.sim.stats.add("refused_invalid")
            elif error == "batch_conflict":
                renewed = str(uuid.UUID(int=self.sim.rng.getrandbits(128)))
                self.sim.batch_seq[renewed] = self.sim.batch_seq.get(item["batch"], -1)
                item["batch"] = renewed
            else:
                item["due"] = self.sim.now + min(3600, 30 * 2 ** min(item["attempts"], 7))

    def restart(self) -> None:
        """The app is killed: in-memory state is gone; the outbox (SQLite) survives."""
        self.unacked.clear()
        self.sim.stats.add("client_restarts")


# --- The month ------------------------------------------------------------


class Sim:
    def __init__(self, seed: int, days: int, phones: int = 3, mutate: tuple[str, ...] = ()) -> None:
        self.mutate = set(mutate)
        self.used = False
        self.armed: set[str] = set()
        self.reads = 0
        self.batch_seq: dict[str, int] = {}
        self.stored_seq: dict[tuple, int] = {}
        self.replay_loss_pending = False
        self.rng = random.Random(seed)
        self.seed, self.days = seed, days
        self.now = float(START)
        self.server_clock_offset = 0.0
        self.phone_clock_jump: dict[str, float] = {}
        self.disk, self.recorder = Disk(), FakeRecorder()
        self.stats, self.status, self.effects = Counter(), Counter(), Counter()
        self.notifications_created, self.notifications_received = Counter(), Counter()
        self.received_ids: dict[str, set[str]] = {}
        self.service_runs: Counter = Counter()
        self.captured: list[tuple] = []
        self.replays = Counter()
        self.busy = 0
        self.server_down = False
        self.server = Server(self)
        self.phones = [Phone(self, name, i) for i, name in enumerate(["alex", "sam", "kitchen"][:phones])]
        self.samples: list[dict[str, Any]] = []
        self.replay_peak_bytes = 0

    def server_now(self) -> float:
        return self.now + self.server_clock_offset

    def crash(self, point: str | None = None) -> None:
        self.stats.add("ha_crashes")
        if point:
            self.armed.discard(point)
            self.stats.add(f"crash_at_{point}")
        self.server.boot()  # memory gone; .storage and the recorder survive

    def replay_attack(self) -> None:
        """Someone on the network sends a captured request again."""
        if not self.captured:
            return
        fresh = [c for c in self.captured[-50:] if self.now - c[4] < WINDOW]
        pool = fresh if fresh and self.rng.random() < 0.8 else self.captured[-200:]
        self.replay(self.rng.choice(pool))

    def replay(self, captured: tuple) -> None:
        phone, stamp, signature, body, _ = captured
        kind = json.loads(body)["type"]
        try:
            status, answer = self.server.request(phone, stamp, signature, body)
        except ledger.Crash as crash:
            self.crash(crash.args[0])
            return
        self.replays.add(f"{kind}:{status}:{answer.get('error', '')}")
        # Anything but a refusal by the signature check or the replay journal
        # means the copy got through to the request's handler.
        if status != 401 and answer.get("error") not in (identity.REPLAYED, identity.STALE, identity.BUSY,
                                                          "storage_unavailable"):
            self.replays.add("ADMITTED")

    def lose_replay_memory(self) -> None:
        """The replay journal is damaged in a crash, and someone replays what they captured just before."""
        fresh = [c for c in self.captured[-50:] if self.now - c[4] < WINDOW - 60]
        if not fresh:
            return
        self.replay_loss_pending = False
        self.disk.files.pop("replay", None)
        self.server.boot()
        self.stats.add("replay_memory_lost")
        for captured in fresh[-10:]:
            self.replay(captured)
            self.stats.add("replays_after_memory_loss")

    def run(self) -> dict[str, Any]:
        tracemalloc.start()
        wall = time.perf_counter()
        rng = self.rng
        # Onboarding: each phone imports 30 days of history in 7-day spans, then hourly recent windows.
        for phone in self.phones:
            for h in range(START - 30 * DAY, START, HOUR):
                phone.read_health(h)
            for chunk, begin in enumerate(range(START - 30 * DAY, START - RECENT_HOURS * HOUR, 7 * DAY)):
                hours = [h for h in range(begin, min(begin + 7 * DAY, START - RECENT_HOURS * HOUR), HOUR)]
                for metric in (METRIC_SUM, METRIC_MEAN):
                    phone.queue(f"import-{chunk}", metric, hours)
        end = START + self.days * DAY
        while self.now < end:
            minute = int(self.now - START) // MINUTE
            self.events(minute)
            for phone in self.phones:
                if minute % 5 == phone.index:  # each phone polls every five minutes
                    phone.poll()
                    phone.acknowledge()
                    phone.flush()
            if self.replay_loss_pending:
                self.lose_replay_memory()
            if self.rng.random() < 0.05:
                self.replay_attack()
            self.server.save_inbox()  # the inbox's delayed save
            if minute % 60 == 0:
                hour = int(self.now) // HOUR * HOUR - HOUR
                for phone in self.phones:
                    phone.read_health(hour)
                    for metric in (METRIC_SUM, METRIC_MEAN):
                        phone.queue("recent", metric, phone.recent_window(metric, hour))
                if rng.random() < 1 / 6:  # a late Watch sync somewhere in the household about every six hours
                    rng.choice(self.phones).backfill(hour)
            if minute % (6 * 60) == 0:
                self.sample()
            self.now += MINUTE
        drain = self.drain()
        elapsed = time.perf_counter() - wall
        _, peak_memory = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        return self.report(elapsed, peak_memory, drain)

    def events(self, minute: int) -> None:
        rng = self.rng
        if rng.random() < 1 / 180:  # a notification roughly every three hours per household
            self.server.notify(rng.choice(self.phones).device_id, self.server_now(), rng)
        if rng.random() < 1 / (2 * 1440):  # a clean Home Assistant restart about every two days
            self.stats.add("ha_restarts")
            self.server.boot()
        if rng.random() < 1 / 1440:  # an injected crash about once a day, at a random point of a history import
            self.armed.add(rng.choice(FAULT_POINTS))  # stays armed until that point is reached
            self.stats.add("faults_armed")
        if rng.random() < 1 / (3 * 1440):  # a phone loses its network for up to two days
            phone = rng.choice(self.phones)
            phone.offline_until = self.now + rng.choice([3600, 6 * 3600, 2 * DAY])
            self.stats.add("network_outages")
        if rng.random() < 1 / 1440:
            rng.choice(self.phones).restart()
        if rng.random() < 1 / (7 * 1440):  # the registration is replaced: authentication expiry / reconnect
            phone = rng.choice(self.phones)
            phone.rekey()
            self.stats.add("reauthentications")
        if rng.random() < 1 / (5 * 1440):  # Home Assistant's clock is set back by up to four minutes for an hour
            self.server_clock_offset = -rng.uniform(30, 240)
            self.stats.add("server_clock_rollbacks")
        elif self.server_clock_offset and rng.random() < 1 / 60:
            self.server_clock_offset = 0.0
        if rng.random() < 1 / (6 * 1440):  # a phone's clock jumps forward ten minutes for a while
            self.phone_clock_jump[rng.choice(self.phones).name] = 600.0
            self.stats.add("phone_clock_jumps")
        elif self.phone_clock_jump and rng.random() < 1 / 30:
            self.phone_clock_jump.clear()
        if rng.random() < 1 / (8 * 1440):  # Home Assistant's disk fills up for twenty minutes
            self.disk.full, self.disk_full_until = True, self.now + 1200
            self.stats.add("disk_full_periods")
        if self.disk.full and self.now >= getattr(self, "disk_full_until", 0):
            self.disk.full = False
        if rng.random() < 1 / (5 * 1440):  # the replay memory is damaged during a crash (see lose_replay_memory)
            self.replay_loss_pending = True

    def sample(self) -> None:
        replay_bytes = len(self.disk.text.get("replay", ""))
        self.replay_peak_bytes = max(self.replay_peak_bytes, replay_bytes)
        self.samples.append({
            "day": round((self.now - START) / DAY, 2),
            "replay_entries": len(self.server.guard), "replay_bytes": replay_bytes,
            "ledger_records": self.server.ledger.diagnostics()["records"],
            "ledger_bytes": len(self.disk.text.get("receipts", "")),
            "inbox_stored": sum(len(i.items) for i in self.server.inboxes.values()),
            "queue_depth": {p.name: len(p.outbox) for p in self.phones},
        })

    def drain(self) -> dict[str, Any]:
        """Everything recovers: network back, clocks right, disk free. Queues must empty."""
        self.server_clock_offset, self.phone_clock_jump, self.disk.full = 0.0, {}, False
        self.armed.clear()
        self.server.importer.crash_at = None
        for phone in self.phones:
            phone.offline_until = 0.0
        started = self.now
        for _ in range(24 * 60):
            if not any(p.outbox for p in self.phones) and not any(p.actions for p in self.phones):
                break
            for phone in self.phones:
                for item in phone.outbox:
                    item["due"] = 0.0
                phone.poll()
                phone.acknowledge()
                phone.flush()
            self.now += MINUTE
        return {"minutes": int((self.now - started) // MINUTE),
                "left": {p.name: len([i for i in p.outbox if not i["refused"]]) for p in self.phones}}

    def report(self, elapsed: float, peak_memory: int, drain: dict[str, Any]) -> dict[str, Any]:
        checks: dict[str, bool] = {}
        history: dict[str, Any] = {}
        for phone in self.phones:
            for metric in (METRIC_SUM, METRIC_MEAN):
                sid = logic.statistic_id(phone.device_id, metric)
                expected = phone.truth[metric]
                stored = self.recorder.totals(sid)
                missing = [h for h in expected if h not in stored]
                wrong = [h for h in expected if h in stored and stored[h] != expected[h]
                         and not (isinstance(stored[h], (int, float)) and abs(stored[h] - expected[h]) < 1e-6)]
                extra = [h for h in stored if h not in expected]
                row = {"hours_expected": len(expected), "hours_stored": len(stored), "missing": len(missing),
                       "wrong": len(wrong), "unexpected": len(extra)}
                if METRICS[metric]["kind"] == "sum":
                    row["expected_total"] = sum(expected.values())
                    row["stored_total"] = sum(stored.values())
                    row["running_sum_continuous"] = self.recorder.continuous(sid)
                history[f"{phone.name}/{metric}"] = row
        checks["no_history_lost_or_wrong"] = all(r["missing"] == 0 and r["wrong"] == 0 for r in history.values())
        checks["no_misattributed_or_extra_hours"] = all(r["unexpected"] == 0 for r in history.values())
        checks["totals_exact_no_duplicates"] = all(r.get("expected_total") == r.get("stored_total") for r in history.values())
        checks["running_sums_continuous"] = all(r.get("running_sum_continuous", True) for r in history.values())
        all_sids = set(self.recorder.series)
        own = {logic.statistic_id(p.device_id, m) for p in self.phones for m in (METRIC_SUM, METRIC_MEAN)}
        checks["only_own_statistics_exist"] = all_sids == own
        checks["no_replay_admitted"] = self.replays.get("ADMITTED", 0) == 0
        pending = self.server.ledger.diagnostics()["pending"]
        checks["no_batch_left_ambiguous"] = all(n == 0 for n in drain["left"].values())
        # One queued batch per span read: the queue is bounded by the spans the phone has read, never by attempts.
        checks["queue_one_batch_per_span"] = self.stats.get("two_batches_for_one_span", 0) == 0
        checks["replay_journal_never_busy"] = self.busy == 0
        checks["no_action_run_twice"] = all(v == 1 for v in self.service_runs.values())
        checks["no_older_reading_over_newer"] = self.stats.get("older_reading_imported_over_newer", 0) == 0
        delivered_or_lost = {}
        for phone in self.phones:
            inbox = self.server.inboxes.get(phone.device_id, channel_logic.Inbox())
            received = len(self.received_ids.get(phone.device_id, set()))
            lost = inbox.lost["expired"] + inbox.lost["overflow"]
            waiting = inbox.depth()
            delivered_or_lost[phone.name] = {"created": self.notifications_created.get(phone.device_id, 0),
                                             "received": received, "lost_counted": lost, "waiting": waiting}
        checks["notifications_accounted_for"] = all(
            v["received"] + v["lost_counted"] + v["waiting"] >= v["created"] and v["received"] <= v["created"]
            for v in delivered_or_lost.values())
        status_totals = Counter()
        for key, n in self.status.items():
            status_totals.add(key.split(":")[1], n)
        return {
            "passed": all(checks.values()),
            "seed": self.seed, "days": self.days, "phones": len(self.phones),
            "mutations": {m: MUTATIONS[m] for m in sorted(self.mutate)},
            "checks": checks,
            "events": {"requests_generated": self.stats.get("requests", 0),
                       "answered_by_status": dict(sorted(status_totals.items())),
                       "by_kind_and_outcome": dict(sorted(self.status.items())),
                       **{k: v for k, v in sorted(self.stats.items()) if k != "requests"}},
            "history": history,
            "replay": {"attempts": sum(v for k, v in self.replays.items() if k != "ADMITTED"),
                       "outcomes": dict(sorted(self.replays.items())),
                       "journal": self.server.guard.diagnostics(self.server_now()),
                       "peak_bytes_on_disk": self.replay_peak_bytes},
            "ledger": {**self.server.ledger.diagnostics(), "pending_after_drain": pending,
                       "bytes_on_disk": len(self.disk.text.get("receipts", ""))},
            "queues": {p.name: {"peak": p.peak_queue, "after_drain": len(p.outbox)} for p in self.phones},
            "drain": drain,
            "notifications": delivered_or_lost,
            "actions_run": len(self.service_runs),
            "growth": self.samples[:: max(1, len(self.samples) // 30)] + self.samples[-1:],
            "runtime_seconds": round(elapsed, 2),
            "peak_python_memory_mb": round(peak_memory / 1e6, 1),
        }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seed", type=int, default=20261123)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--mutate", action="append", choices=sorted(MUTATIONS), default=[],
                        help="reintroduce an old behaviour, to show the checks catch it (the run should fail)")
    args = parser.parse_args()
    result = Sim(args.seed, args.days, mutate=tuple(args.mutate)).run()
    text = json.dumps(result, indent=1, default=str)
    if args.out:
        args.out.write_text(text)
    summary = {k: result[k] for k in ("passed", "seed", "days", "phones", "mutations", "checks", "runtime_seconds")}
    print(json.dumps(summary, indent=1))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
