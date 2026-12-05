"""Failure injection for the live crash tests, which run against a throwaway server.

Inert unless Home Assistant is started with ``LIFEBRIDGE_FAULT=<point>``;
then the process is killed outright (as by a power cut) the first time
processing reaches that point, after letting the recorder commit what it
was given. Nothing else changes, and nothing here is reachable from a request.

``LIFEBRIDGE_FAULT=slow_recorder`` instead forces one interleaving of Home
Assistant's recorder: its thread takes a statistics import off its queue
before the integration asks it to "block till done", then takes two seconds
to run it. With an empty queue ``async_block_till_done`` does not wait, so a
read-back made then sees the rows as they were.
"""

from __future__ import annotations

import os

_POINT = os.environ.get("LIFEBRIDGE_FAULT") or None


async def fault(point: str) -> None:
    if _POINT is None or point != _POINT:
        return
    import logging  # noqa: PLC0415

    logging.getLogger(__name__).error("LIFEBRIDGE_FAULT: killing Home Assistant at %s", point)
    for handler in logging.getLogger().handlers:
        handler.flush()
    os._exit(137)


def install_recorder_delay(hass) -> None:
    """``slow_recorder``: see the module docstring. Test-only; inert otherwise."""
    if _POINT != "slow_recorder":
        return
    import logging  # noqa: PLC0415
    import time  # noqa: PLC0415

    from homeassistant.components.recorder import get_instance  # noqa: PLC0415
    from homeassistant.components.recorder.tasks import ImportStatisticsTask, RecorderTask  # noqa: PLC0415

    instance = get_instance(hass)

    class _Slow(RecorderTask):
        def __init__(self, inner: ImportStatisticsTask) -> None:
            self.inner = inner

        def run(self, instance) -> None:  # noqa: ANN001
            time.sleep(2.0)
            self.inner.run(instance)

    def import_statistics(metadata, stats, table) -> None:  # noqa: ANN001
        instance.queue_task(_Slow(ImportStatisticsTask(metadata, stats, table)))
        deadline = time.monotonic() + 1.0
        while not instance._queue.empty() and time.monotonic() < deadline:  # noqa: SLF001
            time.sleep(0.001)  # until the recorder thread has taken it

    instance.async_import_statistics = import_statistics
    logging.getLogger(__name__).error("LIFEBRIDGE_FAULT: recorder imports are taken at once and run 2 s late")
