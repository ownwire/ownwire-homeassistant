"""Crash-safe, logically exactly-once import of history batches.

Pure logic plus one async function, no Home Assistant imports, tested on its
own with injected crashes (``tests/test_ledger.py``).

What the platform does and does not give us
-------------------------------------------
Home Assistant cannot store a batch's statistics and our record of that
batch in one transaction: statistics go to the recorder's database, the
ledger to a JSON file in ``.storage``. So nothing here pretends to be
atomic. Instead three properties together make the outcome exactly-once:

1. **Imports are repeatable.** A batch *sets* hourly values for the hours
   it names (see ``logic.merge_sum``) and the running sum after the span is
   re-derived from what is stored (``logic.continuity_delta``). Applying a
   batch twice, or applying it again after a crash part-way through, leaves
   the same statistics as applying it once. Nothing is ever added twice.
2. **Intent is written first, the receipt last.** Before the import the
   ledger records ``pending`` with the batch's digest; only after the
   recorder has committed *and the stored rows have been read back and
   match* is it ``committed`` and saved, and only then is the receipt sent.
   A receipt therefore never runs ahead of the data. A crash anywhere in
   between leaves ``pending`` (or nothing), the phone hears no receipt and
   retries the same batch, and the retry re-imports and verifies it.
3. **Order per metric is kept by the phone.** The phone does not send a
   newer batch for a metric while an older one for it is unconfirmed (see
   ``SyncEngine``), so a re-import after a lost receipt can never overwrite
   newer values.

A batch ID is bound to its digest. The same ID with different content is a
``batch_conflict`` and is refused; nothing is imported.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
import hashlib
import json
import logging
from typing import Any

_LOGGER = logging.getLogger(__name__)

PENDING, COMMITTED, REJECTED = "pending", "committed", "rejected"
# A committed batch reaching further back than this before it was committed
# is "historical": the app's routine sync re-sends only its last 48 hours.
HISTORICAL_AGE = 3 * 86400
# Kept with a record for diagnostics only; never part of a receipt.
_PRIVATE = ("at", "sha", "state", "metric", "first")


def device_key(device_id: str) -> str:
    """How diagnostics name a phone: a salted hash, never its device ID."""
    return hashlib.sha256(("lifebridge-diagnostics:" + device_id).encode()).hexdigest()[:12]


class Crash(BaseException):
    """Raised by fault injection to stop processing on the spot (tests only)."""


def digest(payload: dict[str, Any]) -> str:
    """A canonical digest of what the phone sent (``device_id`` is ours, not theirs)."""
    canonical = {k: v for k, v in payload.items() if k != "device_id"}
    text = json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(text.encode()).hexdigest()


class HistoryLedger:
    """Per device: batch ID -> digest, state and the receipt to give again.

    Bounded: ``per_device`` most recent records per phone, none older than
    ``keep``. Pruning a committed record is safe because a re-import of the
    same batch is harmless (property 1) and cannot be stale (property 3).
    """

    def __init__(self, keep: float = 7 * 86400, per_device: int = 1000) -> None:
        self._keep = keep
        self._per_device = per_device
        self._by_device: dict[str, dict[str, dict[str, Any]]] = {}

    def get(self, device_id: str, batch: str) -> dict[str, Any] | None:
        return self._by_device.get(device_id, {}).get(batch)

    def _put(self, device_id: str, batch: str, row: dict[str, Any], now: float) -> None:
        rows = self._by_device.setdefault(device_id, {})
        rows.pop(batch, None)
        rows[batch] = row
        cutoff = now - self._keep
        kept = [(b, r) for b, r in rows.items() if r.get("at", 0) >= cutoff]
        self._by_device[device_id] = dict(kept[-self._per_device:])

    def begin(self, device_id: str, batch: str, sha: str, now: float) -> tuple[str, dict[str, Any] | None]:
        """``("repeat", receipt)``, ``("conflict", None)`` or ``("go", None)`` (pending is recorded)."""
        row = self.get(device_id, batch)
        if row is not None:
            known = row.get("sha")
            if known is not None and known != sha:
                return "conflict", None
            if row.get("state", COMMITTED) in (COMMITTED, REJECTED):
                return "repeat", row
            # pending: an earlier attempt may or may not have finished. Do it again.
        self._put(device_id, batch, {"sha": sha, "state": PENDING, "at": now}, now)
        return "go", None

    def finish(self, device_id: str, batch: str, sha: str, outcome: dict[str, Any], now: float,
               private: dict[str, Any] | None = None) -> None:
        """``private`` (the metric and first hour of a committed batch) is kept for ``diagnostics`` only."""
        state = COMMITTED if outcome.get("ok") else REJECTED
        self._put(device_id, batch, {**(private or {}), "sha": sha, "state": state, "at": now, **outcome}, now)

    def mark_pending(self, device_id: str, batch: str, sha: str, now: float) -> None:
        """Undo ``finish`` in memory when it could not be saved: a receipt must be durable first."""
        self._put(device_id, batch, {"sha": sha, "state": PENDING, "at": now}, now)

    def forget_device(self, device_id: str) -> None:
        self._by_device.pop(device_id, None)

    def diagnostics(self) -> dict[str, Any]:
        """Counts and times only. ``by_device`` lets an administrator's tooling (the device test) see what this
        server committed for one phone, under ``device_key``: per metric, how many batches were committed, how
        many of them reached back more than ``HISTORICAL_AGE`` and when the latest of each was committed. It
        covers the records still kept (seven days, 1000 per phone). No readings, IDs, names or batch IDs."""
        states = [r.get("state", COMMITTED) for rows in self._by_device.values() for r in rows.values()]
        return {"devices": len(self._by_device), "records": len(states),
                "pending": states.count(PENDING), "committed": states.count(COMMITTED),
                "rejected": states.count(REJECTED),
                "by_device": {device_key(d): _summary(rows) for d, rows in self._by_device.items()}}

    def to_dict(self) -> dict[str, Any]:
        return {device: dict(rows) for device, rows in self._by_device.items()}

    @classmethod
    def from_dict(cls, data: Any, now: float, keep: float = 7 * 86400, per_device: int = 1000) -> "HistoryLedger":
        """Load. 0.5.0 stored ``{device: {batch: {ok, rows, at}}}`` with no digest or state:
        those are committed (or rejected) receipts whose content can no longer be checked."""
        ledger = cls(keep, per_device)
        if isinstance(data, dict):
            for device, rows in data.items():
                if not isinstance(rows, dict):
                    continue
                for batch, row in sorted(((b, r) for b, r in rows.items() if isinstance(r, dict)),
                                         key=lambda kv: kv[1].get("at", 0) if isinstance(kv[1].get("at"), (int, float)) else 0):
                    at = row.get("at")
                    if not isinstance(at, (int, float)) or isinstance(at, bool):
                        continue
                    if "state" not in row:
                        row = {**row, "state": COMMITTED if row.get("ok") else REJECTED}
                    ledger._put(str(device), str(batch), dict(row), now)
        return ledger


class Importer:
    """What ``ingest`` needs from the statistics side (``StatisticsImporter`` in HA)."""

    def parse(self, payload: dict[str, Any]) -> Any: ...
    async def async_import(self, parsed: Any) -> None: ...
    async def async_verify(self, parsed: Any) -> bool: ...


def _public(row: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in row.items() if k not in _PRIVATE}


def _summary(rows: dict[str, dict[str, Any]]) -> dict[str, Any]:
    def latest(values: list[float]) -> float | None:
        # To the millisecond: a whole second could put a commit before a moment it followed.
        return round(max(values), 3) if values else None

    records = list(rows.values())
    state = [r.get("state", COMMITTED) for r in records]
    metrics: dict[str, dict[str, Any]] = {}
    for r in records:
        metric, first, at = r.get("metric"), r.get("first"), r.get("at")
        if r.get("state", COMMITTED) != COMMITTED or not isinstance(metric, str) or not isinstance(first, (int, float)):
            continue  # older receipts don't say what they held
        m = metrics.setdefault(metric, {"committed": 0, "rows": 0, "historical": 0, "_at": [], "_old": [], "_first": []})
        m["committed"] += 1
        m["rows"] += r.get("rows", 0) if isinstance(r.get("rows"), int) else 0
        m["_at"].append(at)
        m["_first"].append(first)
        if first < at - HISTORICAL_AGE:
            m["historical"] += 1
            m["_old"].append(at)
    return {
        "committed": state.count(COMMITTED), "rejected": state.count(REJECTED), "pending": state.count(PENDING),
        "last_at": latest([r["at"] for r in records]),
        "last_rejected_at": latest([r["at"] for r in records if r.get("state") == REJECTED]),
        "metrics": {name: {"committed": m["committed"], "rows": m["rows"], "historical": m["historical"],
                           "last_at": latest(m["_at"]), "last_historical_at": latest(m["_old"]),
                           "oldest_hour": int(min(m["_first"]))} for name, m in sorted(metrics.items())},
    }


async def ingest(
    ledger: HistoryLedger,
    save: Callable[[], Awaitable[None]],
    importer: Importer,
    device_id: str,
    batch: str,
    payload: dict[str, Any],
    now: float,
    invalid: type[Exception],
    fault: Callable[[str], Awaitable[None]] | None = None,
) -> tuple[int, dict[str, Any]]:
    """Import one batch for ``device_id`` and return ``(http_status, answer)``.

    ``save`` persists the ledger (raises ``OSError`` when storage is
    unavailable). ``fault(point)`` is called at each step for failure
    injection. 200 is a receipt; 422 a refusal for content (never retried
    as is); 409 ``batch_conflict``; 5xx means "not yet, retry the same batch".
    """
    async def at(point: str) -> None:
        if fault is not None:
            await fault(point)

    await at("before_validation")
    payload = {**payload, "device_id": device_id}
    sha = digest(payload)
    verdict, row = ledger.begin(device_id, batch, sha, now)
    if verdict == "conflict":
        return 409, {"error": "batch_conflict", "batch": batch}
    if verdict == "repeat":
        assert row is not None
        return (200 if row.get("ok") else 422), {**_public(row), "batch": batch, "repeat": True}
    try:
        parsed = importer.parse(payload)
    except invalid as err:
        outcome = {"ok": False, "error": "invalid_batch", "detail": str(err)[:120]}
        ledger.finish(device_id, batch, sha, outcome, now)
        try:
            await save()
        except OSError:
            ledger.mark_pending(device_id, batch, sha, now)
            return 503, {"error": "storage_unavailable", "batch": batch}
        return 422, {**outcome, "batch": batch}
    await at("after_validation")
    try:
        await save()  # pending, on disk before any statistic is written
    except OSError:
        return 503, {"error": "storage_unavailable", "batch": batch}
    await at("after_pending")
    await importer.async_import(parsed)  # exceptions: the caller answers 500, the batch stays pending
    await at("after_import")
    if not await importer.async_verify(parsed):
        return 500, {"error": "unverified", "batch": batch}
    await at("before_receipt")
    outcome = {"ok": True, "rows": len(parsed.rows)}
    ledger.finish(device_id, batch, sha, outcome, now, {"metric": parsed.metric, "first": min(parsed.rows)})
    try:
        await save()
    except OSError:
        # Imported and verified, but the receipt cannot be made durable.
        # Saying "committed" now could not be repeated after a restart, so
        # say "retry": the retry re-imports (harmlessly) and tries again.
        ledger.mark_pending(device_id, batch, sha, now)
        return 503, {"error": "storage_unavailable", "batch": batch}
    await at("after_receipt")
    return 200, {**outcome, "batch": batch}


def prepare(items: list[tuple[str, dict[str, Any]]], device_id: str, parse: Callable[[dict[str, Any]], Any],
            invalid: type[Exception]) -> list[tuple[str, Any]]:
    """Each batch's digest and parsed form (or its ``invalid`` error): the CPU-heavy part of a group.

    Pure, so it can run in a worker thread: a 4 MB group takes about a
    second of CPU on a Raspberry Pi, which must not block the event loop.
    """
    result: list[tuple[str, Any]] = []
    for _batch, raw in items:
        payload = {**raw, "device_id": device_id}
        try:
            parsed: Any = parse(payload)
        except invalid as err:
            parsed = err
        result.append((digest(payload), parsed))
    return result


GROUP_MAX = 500  # batches in one "history_group" request (25 in protocol 6; 500 from 7)


async def ingest_group(
    ledger: HistoryLedger,
    save: Callable[[], Awaitable[None]],
    importer: Importer,
    device_id: str,
    items: list[tuple[str, dict[str, Any]]],
    now: float,
    invalid: type[Exception],
    prepared: list[tuple[str, Any]] | None = None,
) -> list[tuple[int, dict[str, Any]]]:
    """``ingest`` for several batches in one request, with the same promises.

    ``prepared`` is ``prepare(items, ...)`` worked out beforehand, off Home
    Assistant's event loop: each batch's digest and its parsed form (or the
    ``invalid`` error parsing raised).

    Every new batch is recorded pending, and that is saved, before any
    statistic is written; every receipt is saved before it is returned. The
    ledger is saved twice per group instead of twice per batch, which is what
    made a large import slow. Batches are imported in the order sent. Once a
    batch for an item fails, that item's later batches in the group are left
    pending ("in_progress"), so an item's hours are never committed out of order.
    Returns ``(http_status, answer)`` per batch, in order.
    """
    results: list[tuple[int, dict[str, Any]]] = [(503, {"error": "unavailable"})] * len(items)
    todo: list[tuple[int, str, str, Any]] = []
    refused: list[tuple[int, str, str]] = []
    for index, (batch, raw) in enumerate(items):
        payload = {**raw, "device_id": device_id}
        sha = prepared[index][0] if prepared is not None else digest(payload)
        verdict, row = ledger.begin(device_id, batch, sha, now)
        if verdict == "conflict":
            results[index] = (409, {"error": "batch_conflict", "batch": batch})
            continue
        if verdict == "repeat":
            assert row is not None
            results[index] = ((200 if row.get("ok") else 422), {**_public(row), "batch": batch, "repeat": True})
            continue
        try:
            if prepared is None:
                parsed = importer.parse(payload)
            elif isinstance(prepared[index][1], invalid):
                raise prepared[index][1]
            else:
                parsed = prepared[index][1]
        except invalid as err:
            outcome = {"ok": False, "error": "invalid_batch", "detail": str(err)[:120]}
            ledger.finish(device_id, batch, sha, outcome, now)
            results[index] = (422, {**outcome, "batch": batch})
            refused.append((index, batch, sha))
            continue
        todo.append((index, batch, sha, parsed))
    if todo or refused:
        try:
            await save()  # pending (and refusals), on disk before any statistic is written
        except OSError:
            for index, batch, sha in refused:
                ledger.mark_pending(device_id, batch, sha, now)
            for index, batch, *_ in [*refused, *todo]:
                results[index] = (503, {"error": "storage_unavailable", "batch": batch})
            return results
    failed: set[str] = set()
    done: list[tuple[int, str, str]] = []
    for index, batch, sha, parsed in todo:
        if parsed.metric in failed:
            results[index] = (409, {"error": "in_progress", "batch": batch})
            continue
        try:
            await importer.async_import(parsed)
            verified = await importer.async_verify(parsed)
        except Exception:  # noqa: BLE001 - this batch stays pending and is retried; the others go on
            _LOGGER.exception("Could not import an Ownwire history batch")
            failed.add(parsed.metric)
            results[index] = (500, {"error": "import_failed", "batch": batch})
            continue
        if not verified:
            failed.add(parsed.metric)
            results[index] = (500, {"error": "unverified", "batch": batch})
            continue
        outcome = {"ok": True, "rows": len(parsed.rows)}
        ledger.finish(device_id, batch, sha, outcome, now, {"metric": parsed.metric, "first": min(parsed.rows)})
        results[index] = (200, {**outcome, "batch": batch})
        done.append((index, batch, sha))
    if done:
        try:
            await save()
        except OSError:
            for index, batch, sha in done:
                ledger.mark_pending(device_id, batch, sha, now)
                results[index] = (503, {"error": "storage_unavailable", "batch": batch})
    return results
