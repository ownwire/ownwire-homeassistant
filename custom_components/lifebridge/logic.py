"""Validation and arithmetic for Ownwire history batches.

This module deliberately imports nothing from Home Assistant so that every
rule in it can be unit-tested on its own. Everything arriving in an event is
untrusted input and is checked here before it can reach the database.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
import math
import re
from typing import Any

PROTOCOL_VERSION = 1
MAX_ROWS = 1000
HOUR = 3600
# HealthKit launched in 2014; nothing legitimate is older.
MIN_START = 1388534400
MAX_VALUE = 10_000_000.0
# The current hour is still filling up, so a little clock skew is tolerated.
MAX_FUTURE_SECONDS = 2 * HOUR

_DEVICE_ID = re.compile(r"^[A-Za-z0-9-]{8,64}$")


class InvalidPayload(ValueError):
    """Raised when a history batch fails validation."""


@dataclass(frozen=True)
class Batch:
    """A validated batch of hourly values for one metric of one device."""

    device_id: str
    device_name: str
    metric: str
    kind: str  # "sum" or "mean"
    unit: str
    name: str
    # sum:  {start: value}
    # mean: {start: (mean, minimum, maximum)}
    rows: dict[int, Any]


def statistic_id(device_id: str, metric: str) -> str:
    """Return the stable external statistic ID for a device's metric."""
    device = re.sub(r"[^a-z0-9]", "", device_id.lower())[:8]
    slug = re.sub(r"[^a-z0-9]+", "_", metric.lower()).strip("_")
    return f"lifebridge:{slug}_{device}"


def _number(value: Any, what: str) -> float:
    # bool is a subclass of int in Python and must not pass as a number.
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise InvalidPayload(f"{what} is not a number")
    number = float(value)
    if not math.isfinite(number) or number < 0 or number > MAX_VALUE:
        raise InvalidPayload(f"{what} is out of range")
    return number


def parse(data: Any, metrics: dict[str, dict[str, str]], now: float) -> Batch:
    """Validate an event payload and return a Batch, or raise InvalidPayload."""
    if not isinstance(data, dict):
        raise InvalidPayload("payload is not an object")
    if data.get("v") != PROTOCOL_VERSION:
        raise InvalidPayload("unsupported protocol version")

    device_id = data.get("device_id")
    if not isinstance(device_id, str) or not _DEVICE_ID.match(device_id):
        raise InvalidPayload("bad device_id")

    metric = data.get("metric")
    if not isinstance(metric, str) or metric not in metrics:
        raise InvalidPayload("unknown metric")
    definition = metrics[metric]

    # The app states the kind and unit it used. They must match what this
    # integration expects, so a unit change can never silently corrupt data.
    if data.get("kind") != definition["kind"] or data.get("unit") != definition["unit"]:
        raise InvalidPayload("kind or unit does not match this metric")

    device_name = data.get("device_name")
    if not isinstance(device_name, str) or not device_name.strip():
        device_name = "iPhone"
    device_name = " ".join(device_name.split())[:60]

    raw_rows = data.get("rows")
    if not isinstance(raw_rows, list) or not raw_rows:
        raise InvalidPayload("no rows")
    if len(raw_rows) > MAX_ROWS:
        raise InvalidPayload("too many rows")

    width = 2 if definition["kind"] == "sum" else 4
    rows: dict[int, Any] = {}
    for raw in raw_rows:
        if not isinstance(raw, list) or len(raw) != width:
            raise InvalidPayload("malformed row")
        start_value = raw[0]
        if isinstance(start_value, bool) or not isinstance(start_value, (int, float)):
            raise InvalidPayload("row start is not a number")
        if not math.isfinite(start_value) or start_value != int(start_value):
            raise InvalidPayload("row start is not a whole second")
        start = int(start_value)
        if start % HOUR != 0:
            raise InvalidPayload("row start is not on the hour")
        if start < MIN_START or start > now + MAX_FUTURE_SECONDS:
            raise InvalidPayload("row start is outside the accepted range")

        if width == 2:
            rows[start] = _number(raw[1], "value")
        else:
            mean = _number(raw[1], "mean")
            minimum = _number(raw[2], "min")
            maximum = _number(raw[3], "max")
            if not minimum <= mean <= maximum:
                raise InvalidPayload("mean is not between min and max")
            rows[start] = (mean, minimum, maximum)

    return Batch(
        device_id=device_id,
        device_name=device_name,
        metric=metric,
        kind=definition["kind"],
        unit=definition["unit"],
        name=definition["name"],
        rows=rows,
    )


def merge_sum(
    existing: dict[int, float], incoming: dict[int, float], base: float
) -> tuple[list[tuple[int, float, float]], float]:
    """Merge incoming hourly amounts into the stored ones for the same span.

    Long-term statistics keep a running ``sum`` that only makes sense if it
    is continuous. This recomputes the running sum across the affected span
    starting from ``base`` (the sum just before the span) and returns:

    * the rows to write, as ``(start, amount, running_sum)``;
    * ``delta``: how much the span's total changed, which the caller must
      add to every later row so the series stays continuous.

    Hours present in ``existing`` but not in ``incoming`` keep their value,
    so a batch never erases data it does not mention. Sending the same batch
    twice yields a delta of zero: imports are idempotent.
    """
    merged = dict(existing)
    merged.update(incoming)
    rows: list[tuple[int, float, float]] = []
    running = base
    for start in sorted(merged):
        running += merged[start]
        rows.append((start, merged[start], running))
    delta = math.fsum(merged.values()) - math.fsum(existing.values())
    return rows, delta


def continuity_delta(running_end: float, following: tuple[float, float] | None) -> float:
    """How far the rows after a span must move so the running sum is continuous.

    ``following`` is the first stored row after the span as ``(amount, sum)``.
    Its sum should be ``running_end + amount``. Derived from what is stored,
    not from what the span used to hold, so it is right however often an
    import is repeated, including after a crash between writing the span and
    moving the rows after it (where "what the span used to hold" is already
    overwritten and would give zero).
    """
    if following is None:
        return 0.0
    amount, stored_sum = following
    return running_end + amount - stored_sum


def rows_match(kind: str, expected: dict[int, Any], stored: dict[int, Any], tolerance: float = 1e-6) -> bool:
    """True when every hour the batch names is stored with the batch's value."""
    for start, value in expected.items():
        have = stored.get(start)
        if have is None:
            return False
        wanted = value if kind == "mean" else (value,)
        have = have if isinstance(have, tuple) else (have,)
        if len(have) != len(wanted) or any(
            abs(float(a) - float(b)) > tolerance * max(1.0, abs(float(b))) for a, b in zip(have, wanted)
        ):
            return False
    return True


READ_BACK_ATTEMPTS = 4


def mismatch(kind: str, expected: dict[int, Any], stored: dict[int, Any], tolerance: float = 1e-6) -> str | None:
    """Why the stored hours differ from the batch, in counts only (never values); None if they match."""
    if rows_match(kind, expected, stored, tolerance):
        return None
    missing = sum(1 for start in expected if start not in stored)
    matched = sum(1 for start in expected if start in stored and rows_match(kind, {start: expected[start]}, stored, tolerance))
    return f"{matched} of {len(expected)} hours as sent, {missing} missing"


async def read_back(
    check: Callable[[], Awaitable[str | None]],
    settle: Callable[[], Awaitable[None]],
    attempts: int = READ_BACK_ATTEMPTS,
    pause: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> tuple[bool, int, str | None]:
    """Read the import back until it matches, at most ``attempts`` times.

    The recorder commits on its own thread and "block till done" does not
    promise the import is visible (it does not wait at all when its queue
    looks idle, and a retried job goes behind the wait). One read is a single
    sample; a mismatch is re-read after ``settle`` (sync with the recorder,
    then a short pause) before it is believed. A receipt still needs a full
    match: this only stops a slow commit being reported as a failure.

    Returns ``(matched, reads, last_problem)``; the problem is counts only.
    """
    problem: str | None = None
    for attempt in range(1, attempts + 1):
        problem = await check()
        if problem is None:
            return True, attempt, None
        if attempt < attempts:
            await settle()
            await pause(0.25 * attempt)
    return False, attempts, problem
