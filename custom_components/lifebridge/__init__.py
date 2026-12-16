"""Ownwire: hourly Apple Health history for Home Assistant statistics.

The Ownwire iPhone app already creates sensors through the built-in
Mobile App integration. Those sensors can only ever show a current value,
because that API has no timestamps. This optional integration adds what is
missing: it listens for history batches the app sends through the same
webhook (as ``lifebridge_statistics`` events) and writes them into
long-term statistics with their true hourly timestamps.

It also provides the Ownwire channel (see ``channel.py``): notifications
to the phone, actions back, and live values, over one signed webhook per
phone. It stores no credentials of its own; the channel's key is derived
from the secret the phone and Home Assistant already share.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
from datetime import UTC, datetime, timedelta
import hmac
import json
import logging
from pathlib import Path
import time
from typing import Any

from homeassistant.components.recorder import get_instance
from homeassistant.components.recorder.models import StatisticMeanType
from homeassistant.components.recorder.statistics import (
    STATISTIC_UNIT_TO_UNIT_CONVERTER,
    async_add_external_statistics,
    statistics_during_period,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import Event, EventOrigin, HomeAssistant
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.typing import ConfigType

from .channel import ChannelManager, async_setup_services
from .channel_logic import channel_id, channel_key
from .const import DOMAIN, EVENT_STATISTICS, LIFEBRIDGE_APP_ID
from .logic import (
    HOUR,
    Batch,
    InvalidPayload,
    continuity_delta,
    merge_sum,
    mismatch,
    parse,
    read_back,
    statistic_id,
)
from .faults import fault, install_recorder_delay

_LOGGER = logging.getLogger(__name__)

# How far back to look for the row preceding a batch before falling back to
# scanning the whole series.
_LOOKBACK = timedelta(days=45)
_EPOCH = datetime(2014, 1, 1, tzinfo=UTC)
# How long a history request waits for the recorder to run a bulk write before answering "not yet".
_WRITE_TIMEOUT = 120


def _neighbour(hass: HomeAssistant, sid: str, at: float, following: bool) -> tuple[float, float] | None:
    """The stored hour nearest ``at`` as ``(amount, sum)``: the first at or after it, or the last before it.

    One indexed row instead of every hour up to today: reading forward to
    "now" cost seconds per batch once years were stored. Uses the recorder's
    tables directly; callers fall back to the public API if this ever fails.
    """
    from sqlalchemy import select  # noqa: PLC0415 - Home Assistant's own dependency

    from homeassistant.components.recorder.db_schema import Statistics, StatisticsMeta  # noqa: PLC0415
    from homeassistant.helpers.recorder import session_scope  # noqa: PLC0415

    query = (
        select(Statistics.state, Statistics.sum)
        .join(StatisticsMeta, Statistics.metadata_id == StatisticsMeta.id)
        .where(StatisticsMeta.statistic_id == sid)
    )
    if following:
        query = query.where(Statistics.start_ts >= at).order_by(Statistics.start_ts.asc())
    else:
        query = query.where(Statistics.start_ts < at).order_by(Statistics.start_ts.desc())
    with session_scope(hass=hass, read_only=True) as session:
        row = session.execute(query.limit(1)).first()
    return None if row is None else (float(row[0] or 0.0), float(row[1] or 0.0))


def _read_span(hass: HomeAssistant, sid: str, start: float, end: float | None) -> list[dict[str, Any]]:
    """Stored hours of ``sid`` from ``start`` up to (not including) ``end``, oldest first.

    The same rows as ``statistics_during_period`` gives, read with one indexed
    query: the public read took about two seconds per batch on a real
    Home Assistant. Callers fall back to the public API if this ever fails.
    """
    from sqlalchemy import select  # noqa: PLC0415 - Home Assistant's own dependency

    from homeassistant.components.recorder.db_schema import Statistics, StatisticsMeta  # noqa: PLC0415
    from homeassistant.helpers.recorder import session_scope  # noqa: PLC0415

    query = (
        select(Statistics.start_ts, Statistics.state, Statistics.sum, Statistics.mean, Statistics.min, Statistics.max)
        .join(StatisticsMeta, Statistics.metadata_id == StatisticsMeta.id)
        .where(StatisticsMeta.statistic_id == sid, Statistics.start_ts >= start)
    )
    if end is not None:
        query = query.where(Statistics.start_ts < end)
    with session_scope(hass=hass, read_only=True) as session:
        rows = session.execute(query.order_by(Statistics.start_ts.asc())).all()
    return [{"start": r[0], "state": r[1], "sum": r[2], "mean": r[3], "min": r[4], "max": r[5]} for r in rows]


def _bulk_write_task(metadata: dict[str, Any], stats: list[dict[str, Any]], done: Any) -> Any:
    """A recorder job that stores ``stats`` the way ``import_statistics`` does, in two statements.

    Home Assistant's own import looks up and writes every hour on its own
    (about three seconds for 400 hours on a real install); this reads the
    span's existing rows once, then inserts the new hours and updates the
    rest in bulk, in one transaction on the recorder's thread. Any error
    rolls the whole job back, and the caller writes through the public API.
    """
    from sqlalchemy import select, update  # noqa: PLC0415
    from sqlalchemy.exc import SQLAlchemyError  # noqa: PLC0415

    from homeassistant.components.recorder.db_schema import Statistics  # noqa: PLC0415
    from homeassistant.components.recorder.tasks import RecorderTask  # noqa: PLC0415
    from homeassistant.helpers.recorder import session_scope  # noqa: PLC0415

    class BulkWrite(RecorderTask):
        commit_before = True

        def run(self, instance: Any) -> None:
            try:
                with session_scope(session=instance.get_session()) as session:
                    meta = instance.statistics_meta_manager
                    old = meta.get_many(session, statistic_ids={metadata["statistic_id"]})
                    _, metadata_id = meta.update_or_add(session, metadata, old)
                    starts = [stat["start"].timestamp() for stat in stats]
                    existing = dict(session.execute(
                        select(Statistics.start_ts, Statistics.id).where(
                            Statistics.metadata_id == metadata_id,
                            Statistics.start_ts >= min(starts), Statistics.start_ts <= max(starts))).all())
                    now = time.time()
                    new = [Statistics.from_stats(metadata_id, stat, now)
                           for stat, start in zip(stats, starts, strict=True) if start not in existing]
                    changed = [{"id": existing[start], "mean": stat.get("mean"), "min": stat.get("min"),
                                "max": stat.get("max"), "last_reset_ts": None, "state": stat.get("state"),
                                "sum": stat.get("sum")}
                               for stat, start in zip(stats, starts, strict=True) if start in existing]
                    session.add_all(new)
                    if changed:
                        session.execute(update(Statistics), changed)
            except SQLAlchemyError as err:
                done.set_exception(err)
                raise  # the recorder's own handling (rollback, reconnect, recovery) still runs
            except Exception as err:  # noqa: BLE001 - reported to the caller, which falls back
                done.set_exception(err)
                return
            done.set_result(len(stats))

    return BulkWrite()


CONFIG_SCHEMA = cv.config_entry_only_config_schema(DOMAIN)


async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Register the integration's actions once, so they exist whether or not its entry is loaded (0.10.1)."""
    async_setup_services(hass)
    return True


def _load_metrics() -> dict[str, dict[str, str]]:
    return json.loads((Path(__file__).parent / "metrics.json").read_text("utf-8"))


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Start listening for history batches."""
    metrics = await hass.async_add_executor_job(_load_metrics)
    channel = ChannelManager(hass)
    await channel.async_start()
    entry.runtime_data = channel
    importer = StatisticsImporter(hass, metrics, channel)
    channel.importer = importer
    install_recorder_delay(hass)  # test-only; inert unless LIFEBRIDGE_FAULT=slow_recorder

    # Home Assistant's recorder would otherwise store each event's payload
    # in its events table. The values belong in statistics only, so the
    # event type is excluded from recording. Best effort: if the recorder's
    # internals change, the import itself still works.
    try:
        get_instance(hass).exclude_event_types.add(EVENT_STATISTICS)
    except AttributeError:  # pragma: no cover - depends on recorder internals
        _LOGGER.debug("Could not exclude %s from the recorder", EVENT_STATISTICS)

    entry.async_on_unload(hass.bus.async_listen(EVENT_STATISTICS, importer.async_handle_event))
    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Stop listening, once any history request in progress has finished. Imported statistics are kept."""
    channel: ChannelManager | None = getattr(entry, "runtime_data", None)
    if channel is not None:
        await channel.async_stop()
    return True


def _timestamp(value: Any) -> int:
    """Rows come back with ``start`` as epoch seconds (or a datetime on old cores)."""
    if isinstance(value, datetime):
        return int(value.timestamp())
    return int(value)


class StatisticsImporter:
    """Validates history batches and writes them to long-term statistics."""

    def __init__(self, hass: HomeAssistant, metrics: dict[str, dict[str, str]], channel: ChannelManager) -> None:
        self._hass = hass
        self._metrics = metrics
        self._channel = channel
        # One batch at a time: each import reads the series before writing
        # it, so two overlapping imports would compute sums from stale data.
        self._lock = asyncio.Lock()
        self._fast: dict[int, bool] = {}  # batch -> its last write was the bulk one
        self._queued: asyncio.Future[int] | None = None  # a bulk write that timed out but may still run

    async def async_handle_event(self, event: Event) -> None:
        """Handle one ``lifebridge_statistics`` event."""
        data = dict(event.data)
        signed = data.get("v") == 2
        try:
            if signed:
                entry, data = self._unwrap_signed(event, data)
                if entry is None:
                    _LOGGER.warning("Ignored an Ownwire history batch from an unknown device")
                    return
                # The registration that signed the batch decides which iPhone it is for.
                data["device_id"] = entry.data["device_id"]
            batch = parse(data, self._metrics, time.time())
        except InvalidPayload as err:
            # The reason is logged; the payload (health data) never is.
            _LOGGER.warning("Ignored an Ownwire history batch: %s", err)
            return

        if not signed:
            entry = self._is_from_registered_device(event, batch.device_id, event.data.get("channel"))
            if entry is None:
                _LOGGER.warning("Ignored an Ownwire history batch from an unknown device")
                return
        if self._channel.authorise(entry, data.get("install"), unsigned=not signed):
            return  # logged by authorise
        if self._channel.bindings.uses_receipts(entry.data["device_id"]):
            # This iPhone sends history through the channel, which has
            # timestamps, replay protection and receipts. A batch arriving the
            # old way is a replay or a forgery.
            _LOGGER.warning("Ignored an Ownwire history batch sent the old way by %s, which uses receipts",
                            entry.data.get("device_name"))
            return
        # An app too old to get receipts: its history is accepted, but nobody can
        # confirm it was imported. Tell the administrator to update that iPhone.
        self._channel.note_outdated_app(entry)

        try:
            await self.async_import(batch)
        except Exception:  # noqa: BLE001 - one bad batch must not stop the listener
            _LOGGER.exception("Could not import an Ownwire history batch")
        finally:
            self._fast.pop(id(batch), None)  # the old way has no read-back to clear it (0.10.1)

    def parse(self, data: dict[str, Any]) -> Batch:
        """Validate a batch (raises ``InvalidPayload``)."""
        return parse(data, self._metrics, time.time())

    async def async_import(self, batch: Batch) -> None:
        """Write a validated batch; raises if the recorder could not."""
        async with self._lock:
            await self._settle_queued_write()
            await self._async_import(batch)

    async def _settle_queued_write(self) -> None:
        """Wait for a bulk write that timed out but is still queued in the recorder (lock held).

        Every import reads the series before writing it. Reading it while an
        earlier write of the same hours is still waiting to run would compute
        sums from rows that are about to change.
        """
        if self._queued is not None:
            queued, self._queued = self._queued, None
            try:
                await queued
            except Exception:  # noqa: BLE001 - it rolled back; this batch's own write decides what is stored
                _LOGGER.debug("A queued Ownwire history write failed after it timed out", exc_info=True)

    def _unwrap_signed(self, event: Event, data: dict[str, Any]) -> tuple[ConfigEntry | None, dict[str, Any]]:
        """Version 2: ``body`` is the batch as JSON text, ``sig`` its HMAC with the channel key.

        Proves the batch was written by the holder of that registration's
        webhook secret, not merely by someone who knows its channel ID.
        """
        channel, body, sig = data.get("channel"), data.get("body"), data.get("sig")
        if not all(isinstance(value, str) for value in (channel, body, sig)) or len(body) > 256 * 1024:
            raise InvalidPayload("malformed signed batch")
        if event.origin is not EventOrigin.remote or event.context.user_id is None:
            return None, {}
        for entry in self._hass.config_entries.async_entries("mobile_app"):
            hook = entry.data.get("webhook_id")
            if entry.data.get("app_id") != LIFEBRIDGE_APP_ID or not isinstance(hook, str):
                continue
            if not hmac.compare_digest(channel_id(hook), channel):
                continue
            expected = hmac.new(channel_key(entry.data), body.encode(), "sha256").hexdigest()
            if entry.data.get("user_id") != event.context.user_id or not hmac.compare_digest(expected, sig):
                return None, {}
            try:
                inner = json.loads(body)
            except ValueError as err:
                raise InvalidPayload("signed batch is not JSON") from err
            if not isinstance(inner, dict):
                raise InvalidPayload("signed batch is not an object")
            return entry, inner
        return None, {}

    def _is_from_registered_device(self, event: Event, device_id: str, channel: Any) -> ConfigEntry | None:
        """Accept only batches that arrived through the claimed phone's own webhook.

        Mobile App fires webhook events as *remote* events in the context of
        the user who registered the device. That alone does not say which
        phone sent it: a household often connects several phones with one
        account. So the batch also carries its phone's channel ID, derived
        from that phone's webhook ID, which only that phone and Home
        Assistant know. The registration it names must be the claimed device,
        registered by the same user, or the batch is ignored and one person's
        history can never be filed under another's phone.
        """
        if event.origin is not EventOrigin.remote or event.context.user_id is None:
            return None
        if not isinstance(channel, str):
            return None
        return next((
            entry for entry in self._hass.config_entries.async_entries("mobile_app")
            if entry.data.get("app_id") == LIFEBRIDGE_APP_ID
            and entry.data.get("device_id") == device_id
            and entry.data.get("user_id") == event.context.user_id
            and isinstance(entry.data.get("webhook_id"), str)
            and channel_id(entry.data["webhook_id"]) == channel
        ), None)

    async def _async_rows(self, sid: str, start: datetime, end: datetime | None,
                          types: set[str] | None = None) -> list[dict[str, Any]]:
        recorder = get_instance(self._hass)
        try:
            return await recorder.async_add_executor_job(
                _read_span, self._hass, sid, start.timestamp(), None if end is None else end.timestamp())
        except Exception:  # noqa: BLE001 - recorder internals changed: the slower public read still works
            _LOGGER.debug("Fast span read failed; reading the slow way", exc_info=True)
        result = await recorder.async_add_executor_job(
            statistics_during_period, self._hass, start, end, {sid}, "hour", None, types or {"state", "sum"}
        )
        return list(result.get(sid, []))

    async def _write(self, metadata: dict[str, Any], stats: list[dict[str, Any]], fast: bool) -> bool:
        """Store ``stats``; True if the bulk write did it, False if the public import did."""
        recorder = get_instance(self._hass)
        if fast:
            done: concurrent.futures.Future[int] = concurrent.futures.Future()
            try:
                recorder.queue_task(_bulk_write_task(metadata, stats, done))
                result = asyncio.wrap_future(done)
                await asyncio.wait_for(asyncio.shield(result), timeout=_WRITE_TIMEOUT)
                return True
            except TimeoutError:
                # The job is still queued (a backup, a migration or a purge is holding the
                # recorder) and will run later. Never write the same hours twice at once, and
                # make the next import wait for it before reading the series (0.10.1).
                self._queued = result
                raise
            except Exception:  # noqa: BLE001 - rolled back; Home Assistant's own import is slower but sure
                _LOGGER.warning("Fast Ownwire history write failed; using Home Assistant's import", exc_info=True)
        async_add_external_statistics(self._hass, metadata, stats)
        await recorder.async_block_till_done()
        return False

    async def _following(self, sid: str, after: datetime) -> tuple[float, float] | None:
        """The first stored row at or after ``after``, as ``(amount, sum)``."""
        try:
            return await get_instance(self._hass).async_add_executor_job(
                _neighbour, self._hass, sid, after.timestamp(), True)
        except Exception:  # noqa: BLE001 - recorder internals changed: the slower public read still works
            _LOGGER.debug("Fast next-row read failed; reading the slow way", exc_info=True)
        rows = await self._async_rows(sid, after, after + _LOOKBACK) or await self._async_rows(sid, after, None)
        if not rows:
            return None
        return float(rows[0].get("state") or 0.0), float(rows[0].get("sum") or 0.0)

    async def _sum_before(self, sid: str, first: datetime) -> float:
        """The running sum of the last stored hour before ``first`` (0 if none)."""
        try:
            row = await get_instance(self._hass).async_add_executor_job(
                _neighbour, self._hass, sid, first.timestamp(), False)
            return row[1] if row else 0.0
        except Exception:  # noqa: BLE001 - recorder internals changed: the slower public read still works
            _LOGGER.debug("Fast previous-row read failed; reading the slow way", exc_info=True)
        previous = await self._async_rows(sid, first - _LOOKBACK, first)
        if not previous:
            previous = await self._async_rows(sid, _EPOCH, first)
        return float(previous[-1].get("sum") or 0.0) if previous else 0.0

    async def async_verify(self, batch: Batch) -> bool:
        """Read back what the recorder committed (see ``logic.read_back``). Logs counts only.

        Holds the import lock: the read-back, and the import again after one
        that does not match, must not interleave with another batch's import.
        """
        async with self._lock:
            return await self._async_verify(batch)

    async def _async_verify(self, batch: Batch) -> bool:
        recorder = get_instance(self._hass)
        matched, reads, problem = await read_back(lambda: self._check_once(batch), recorder.async_block_till_done)
        if not matched and self._fast.pop(id(batch), False):
            _LOGGER.warning("Ownwire %s history from the fast write did not read back (%s); "
                            "writing it again through Home Assistant's import", batch.metric, problem)
            await self._settle_queued_write()
            await self._async_import(batch, fast=False)
            matched, reads, problem = await read_back(lambda: self._check_once(batch), recorder.async_block_till_done)
        self._fast.pop(id(batch), None)
        if not matched:
            _LOGGER.warning("Ownwire %s history did not read back as sent after %d reads: %s",
                            batch.metric, reads, problem)
        elif reads > 1:
            _LOGGER.warning("Ownwire %s history read back as sent only on read %d (the recorder committed late)",
                            batch.metric, reads)
        return matched

    async def _check_once(self, batch: Batch) -> str | None:
        """None if every hour is stored as sent and, for a running sum, the next row continues from it."""
        sid = statistic_id(batch.device_id, batch.metric)
        first = datetime.fromtimestamp(min(batch.rows), UTC)
        after = datetime.fromtimestamp(max(batch.rows) + HOUR, UTC)
        if batch.kind == "mean":
            stored = {
                _timestamp(r["start"]): (float(r.get("mean") or 0.0), float(r.get("min") or 0.0), float(r.get("max") or 0.0))
                for r in await self._async_rows(sid, first, after, {"mean", "min", "max"})
            }
            return mismatch("mean", batch.rows, stored)
        span = await self._async_rows(sid, first, after)
        stored = {_timestamp(r["start"]): float(r.get("state") or 0.0) for r in span}
        if (problem := mismatch("sum", batch.rows, stored)) is not None:
            return problem
        following = await self._following(sid, after)
        if following is not None and span:
            end = float(span[-1].get("sum") or 0.0)
            if abs(continuity_delta(end, following)) > 1e-6 * max(1.0, abs(following[1])):
                return "hours as sent, but the running sum does not continue into the next stored hour"
        return None

    async def _async_import(self, batch: Batch, fast: bool = True) -> None:
        sid = statistic_id(batch.device_id, batch.metric)
        converter = STATISTIC_UNIT_TO_UNIT_CONVERTER.get(batch.unit)
        metadata = {
            "mean_type": StatisticMeanType.NONE if batch.kind == "sum" else StatisticMeanType.ARITHMETIC,
            "has_sum": batch.kind == "sum",
            "name": f"{batch.device_name} {batch.name}",
            "source": DOMAIN,
            "statistic_id": sid,
            "unit_class": converter.UNIT_CLASS if converter else None,
            "unit_of_measurement": batch.unit,
        }
        recorder = get_instance(self._hass)

        if batch.kind == "mean":
            self._fast[id(batch)] = await self._write(metadata, [
                {"start": datetime.fromtimestamp(start, UTC), "mean": mean, "min": low, "max": high}
                for start, (mean, low, high) in sorted(batch.rows.items())
            ], fast)
            return

        first = datetime.fromtimestamp(min(batch.rows), UTC)
        after = datetime.fromtimestamp(max(batch.rows) + HOUR, UTC)

        existing = {
            _timestamp(row["start"]): float(row.get("state") or 0.0)
            for row in await self._async_rows(sid, first, after)
        }
        base = await self._sum_before(sid, first)

        rows, _ = merge_sum(existing, batch.rows, base)
        self._fast[id(batch)] = await self._write(metadata, [
            {"start": datetime.fromtimestamp(start, UTC), "state": amount, "sum": running}
            for start, amount, running in rows
        ], fast)
        await fault("between_write_and_adjust")
        # Everything after this span must continue from its new end, or the
        # running sum would jump at the join. Measured from what is stored, so
        # a repeat (or a repeat after a crash right here) moves it exactly once.
        delta = continuity_delta(rows[-1][2], await self._following(sid, after))
        if abs(delta) > 1e-9:
            recorder.async_adjust_statistics(sid, after, delta, batch.unit)
        # Wait until the recorder has committed, so the next batch reads the result.
        await recorder.async_block_till_done()
        _LOGGER.debug("Imported %d hourly rows for %s", len(rows), sid)
