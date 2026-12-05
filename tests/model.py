"""A stand-in for Home Assistant's recorder, and the importer run against it.

``ModelImporter`` performs the same steps, in the same order, with the same
pure functions (``logic.merge_sum``, ``logic.continuity_delta``,
``logic.rows_match``) as ``StatisticsImporter`` in ``__init__.py``; only the
database calls are replaced by ``FakeRecorder``. Each recorder call is
atomic, as each recorder job is; a crash can fall between any two of them.
Separate live tests run the real importer against a throwaway server.
"""

from __future__ import annotations

import asyncio
import importlib
import json
from pathlib import Path
import sys
import types
from typing import Any

_dir = Path(__file__).parent.parent / "custom_components" / "lifebridge"
if "lb_model_pkg" not in sys.modules:
    _pkg = types.ModuleType("lb_model_pkg")
    _pkg.__path__ = [str(_dir)]
    sys.modules["lb_model_pkg"] = _pkg
logic = importlib.import_module("lb_model_pkg.logic")
ledger = importlib.import_module("lb_model_pkg.ledger")
identity = importlib.import_module("lb_model_pkg.identity")
channel_logic = importlib.import_module("lb_model_pkg.channel_logic")
METRICS = json.loads((_dir / "metrics.json").read_text("utf-8"))
HOUR = logic.HOUR


class FakeRecorder:
    """sid -> {hour: {"state", "sum"}} for sums, {hour: (mean, min, max)} for means."""

    def __init__(self) -> None:
        self.series: dict[str, dict[int, Any]] = {}
        self.writes = 0
        # A commit that becomes visible late: the next ``lag`` verification reads after an
        # import still see what was there before it (a read made before the recorder thread
        # committed). The importer's own reads run inside the recorder job and are never stale.
        self.lag = 0
        self._before: dict[str, dict[int, Any]] | None = None
        self._stale_reads = 0

    def _snapshot(self) -> None:
        if self.lag and not self._stale_reads:
            self._before = {sid: {h: (dict(r) if isinstance(r, dict) else r) for h, r in rows.items()}
                            for sid, rows in self.series.items()}
            self._stale_reads = self.lag

    def rows(self, sid: str, start: int, end: int | None, view: dict[str, dict[int, Any]] | None = None) -> list[tuple[int, Any]]:
        series = (self.series if view is None else view).get(sid, {})
        return [(h, series[h]) for h in sorted(series) if h >= start and (end is None or h < end)]

    def view(self) -> dict[str, dict[int, Any]]:
        """What one verification read sees: stale for ``lag`` reads after an import."""
        if self._stale_reads and self._before is not None:
            self._stale_reads -= 1
            return self._before
        return self.series

    def add(self, sid: str, rows: dict[int, Any]) -> None:
        self._snapshot()
        self.series.setdefault(sid, {}).update(rows)
        self.writes += 1

    def adjust(self, sid: str, after: int, delta: float) -> None:
        self._snapshot()
        for hour, row in self.series.get(sid, {}).items():
            if hour >= after:
                row["sum"] += delta
        self.writes += 1

    def totals(self, sid: str) -> dict[int, float]:
        return {h: (r["state"] if isinstance(r, dict) else r) for h, r in self.series.get(sid, {}).items()}

    def continuous(self, sid: str) -> bool:
        running = 0.0
        for _, row in sorted(self.series.get(sid, {}).items()):
            running += row["state"]
            if abs(running - row["sum"]) > 1e-6 * max(1.0, abs(running)):
                return False
        return True


class ModelImporter:
    def __init__(self, recorder: FakeRecorder, now: float = 2_000_000_000.0) -> None:
        self.recorder = recorder
        self.now = now
        self.crash_at: str | None = None  # "mid_write" or "between_write_and_adjust"
        self.legacy_adjust = False  # 0.5.0's rule, for showing that the tests notice it
        self.single_read = False  # before read_back: one read decided (for showing the test notices)
        self.reads = 0

    def parse(self, payload: dict[str, Any]) -> Any:
        return logic.parse(payload, METRICS, self.now)

    def _following(self, sid: str, after: int, view: Any = None) -> tuple[float, float] | None:
        rows = self.recorder.rows(sid, after, None, view)
        return (rows[0][1]["state"], rows[0][1]["sum"]) if rows else None

    async def async_import(self, batch: Any) -> None:
        sid = logic.statistic_id(batch.device_id, batch.metric)
        if batch.kind == "mean":
            self.recorder.add(sid, dict(batch.rows))
            return
        first, after = min(batch.rows), max(batch.rows) + HOUR
        existing = {h: r["state"] for h, r in self.recorder.rows(sid, first, after)}
        previous = self.recorder.rows(sid, 0, first)
        base = previous[-1][1]["sum"] if previous else 0.0
        rows, _ = logic.merge_sum(existing, batch.rows, base)
        if self.crash_at == "mid_write":
            # Not possible with one atomic recorder job; modelled anyway as the worst case.
            half = rows[: len(rows) // 2]
            self.recorder.add(sid, {h: {"state": a, "sum": s} for h, a, s in half})
            self.crash_at = None
            raise ledger.Crash("mid_write")
        self.recorder.add(sid, {h: {"state": a, "sum": s} for h, a, s in rows})
        # Only meaningful when later rows exist to move; otherwise it is the same as after_import.
        if self.crash_at == "between_write_and_adjust" and self._following(sid, after) is not None:
            self.crash_at = None
            raise ledger.Crash("between_write_and_adjust")
        if self.legacy_adjust:
            _, delta = logic.merge_sum(existing, batch.rows, base)
        else:
            delta = logic.continuity_delta(rows[-1][2], self._following(sid, after))
        if abs(delta) > 1e-9:
            self.recorder.adjust(sid, after, delta)

    async def async_verify(self, batch: Any) -> bool:
        matched, self.reads, _ = await logic.read_back(lambda: self._check_once(batch), self._settle,
                                                        attempts=1 if self.single_read else logic.READ_BACK_ATTEMPTS,
                                                        pause=self._settle_pause)
        return matched

    async def _settle(self) -> None:
        return None

    async def _settle_pause(self, _: float) -> None:
        return None

    async def _check_once(self, batch: Any) -> str | None:
        sid = logic.statistic_id(batch.device_id, batch.metric)
        first, after = min(batch.rows), max(batch.rows) + HOUR
        view = self.recorder.view()
        span = self.recorder.rows(sid, first, after, view)
        if batch.kind == "mean":
            return logic.mismatch("mean", batch.rows, dict(span))
        if (problem := logic.mismatch("sum", batch.rows, {h: r["state"] for h, r in span})) is not None:
            return problem
        following = self._following(sid, after, view)
        if following is not None and span and abs(logic.continuity_delta(span[-1][1]["sum"], following)) > 1e-6:
            return "running sum does not continue"
        return None


class Disk:
    """What survives a crash: ``.storage`` files, each written atomically (as JSON text)."""

    def __init__(self) -> None:
        self.text: dict[str, str] = {}
        self.full = False

    @property
    def files(self) -> "_Files":
        return _Files(self.text)

    def saver(self, name: str, source: Any):
        async def save() -> None:
            await asyncio.sleep(0)  # a real save suspends; other requests run meanwhile
            if self.full:
                raise OSError(28, "No space left on device")
            self.text[name] = json.dumps(source())
        return save


class _Files:
    """Read access to ``Disk`` as parsed JSON (what Home Assistant's Store loads)."""

    def __init__(self, text: dict[str, str]) -> None:
        self._text = text

    def get(self, name: str, default: Any = None) -> Any:
        return json.loads(self._text[name]) if name in self._text else default

    def __getitem__(self, name: str) -> Any:
        return json.loads(self._text[name])

    def __contains__(self, name: str) -> bool:
        return name in self._text

    def pop(self, name: str, default: Any = None) -> Any:
        return self._text.pop(name, default)


class HistoryServer:
    """The integration's history path, restartable from ``Disk``."""

    def __init__(self, disk: Disk, recorder: FakeRecorder, now: float) -> None:
        self.disk, self.recorder, self.now = disk, recorder, now
        self.ledger = ledger.HistoryLedger.from_dict(disk.files.get("receipts"), now)
        self.importer = ModelImporter(recorder, now)
        self.fault_at: str | None = None
        self.importing: set[str] = set()

    async def fault(self, point: str) -> None:
        if point == self.fault_at:
            self.fault_at = None
            raise ledger.Crash(point)

    async def history(self, device_id: str, batch: str, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        # As ChannelManager._history: one attempt per batch at a time.
        key = f"{device_id}/{batch}"
        if key in self.importing:
            return 409, {"error": "in_progress", "batch": batch}
        self.importing.add(key)
        try:
            return await ledger.ingest(self.ledger, self.disk.saver("receipts", self.ledger.to_dict), self.importer,
                                       device_id, batch, payload, self.now, logic.InvalidPayload, self.fault)
        except ledger.Crash:
            raise
        except Exception:  # noqa: BLE001 - as the channel does
            return 500, {"error": "import_failed", "batch": batch}
        finally:
            self.importing.discard(key)


def payload(metric: str, rows: list[list[float]], read_at: str = "2026-11-01T00:00:00Z") -> dict[str, Any]:
    kind, unit = METRICS[metric]["kind"], METRICS[metric]["unit"]
    return {"v": 1, "device_name": "iPhone", "metric": metric, "kind": kind, "unit": unit, "rows": rows,
            "event_id": read_at, "occurred_at": read_at}
