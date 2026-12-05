"""Tests for the pure validation and arithmetic in the Ownwire integration.

Run with:  uv run --no-project --with pytest pytest homeassistant/tests
"""

import importlib.util
import json
import math
from pathlib import Path

import pytest

COMPONENT = Path(__file__).parent.parent / "custom_components" / "lifebridge"
# Loaded by path so the tests need no Home Assistant installation.
_spec = importlib.util.spec_from_file_location("lifebridge_logic", COMPONENT / "logic.py")
logic = importlib.util.module_from_spec(_spec)
import sys  # noqa: E402

sys.modules["lifebridge_logic"] = logic
_spec.loader.exec_module(logic)

METRICS = json.loads((COMPONENT / "metrics.json").read_text())
NOW = 1_795_000_000.0  # late 2026
H = 1_794_996_000  # an exact hour before NOW
assert H % 3600 == 0 and H < NOW


def payload(**overrides):
    data = {
        "v": 1,
        "device_id": "3F2A91BC-0000-4000-8000-ABCDEF012345",
        "device_name": "Test iPhone",
        "metric": "health.steps",
        "kind": "sum",
        "unit": "steps",
        "rows": [[H - 3600, 120], [H, 80.5]],
    }
    data.update(overrides)
    return data


def test_accepts_a_valid_sum_batch():
    batch = logic.parse(payload(), METRICS, NOW)
    assert batch.kind == "sum"
    assert batch.rows == {H - 3600: 120.0, H: 80.5}
    assert batch.name == "Steps"


def test_accepts_a_valid_mean_batch():
    batch = logic.parse(
        payload(metric="health.heart_rate", kind="mean", unit="bpm", rows=[[H, 62.5, 55, 91]]),
        METRICS,
        NOW,
    )
    assert batch.rows == {H: (62.5, 55.0, 91.0)}


def test_ignores_extra_keys_added_by_the_app():
    assert logic.parse(payload(event_id="x", occurred_at="y"), METRICS, NOW).metric == "health.steps"


def test_last_row_wins_for_a_repeated_hour():
    batch = logic.parse(payload(rows=[[H, 10], [H, 25]]), METRICS, NOW)
    assert batch.rows == {H: 25.0}


@pytest.mark.parametrize(
    "overrides",
    [
        {"v": 2},
        {"v": None},
        {"device_id": "short"},
        {"device_id": "../../etc/passwd"},
        {"device_id": 12345678},
        {"metric": "health.not_a_metric"},
        {"metric": "device.battery_level"},
        {"metric": ["health.steps"]},
        {"kind": "mean"},
        {"unit": "kcal"},
        {"rows": []},
        {"rows": "nope"},
        {"rows": [[H, 1]] * 1001},
        {"rows": [[H]]},
        {"rows": [[H, 1, 2]]},
        {"rows": [{"start": H, "value": 1}]},
        {"rows": [[H + 1, 5]]},
        {"rows": [[H + 0.5, 5]]},
        {"rows": [[str(H), 5]]},
        {"rows": [[True, 5]]},
        {"rows": [[H, "5"]]},
        {"rows": [[H, True]]},
        {"rows": [[H, None]]},
        {"rows": [[H, -1]]},
        {"rows": [[H, float("nan")]]},
        {"rows": [[H, float("inf")]]},
        {"rows": [[H, 1e12]]},
        {"rows": [[0, 5]]},
        {"rows": [[1_262_304_000, 5]]},  # 2010, before HealthKit existed
        {"rows": [[H + 3 * 86_400, 5]]},  # the future
    ],
)
def test_rejects_malformed_or_hostile_payloads(overrides):
    with pytest.raises(logic.InvalidPayload):
        logic.parse(payload(**overrides), METRICS, NOW)


@pytest.mark.parametrize("data", [None, [], "text", 7])
def test_rejects_non_object_payloads(data):
    with pytest.raises(logic.InvalidPayload):
        logic.parse(data, METRICS, NOW)


@pytest.mark.parametrize("row", [[H, 50, 60, 70], [H, 80, 60, 70], [H, 60, 70, 65]])
def test_rejects_mean_outside_min_and_max(row):
    with pytest.raises(logic.InvalidPayload):
        logic.parse(payload(metric="health.heart_rate", kind="mean", unit="bpm", rows=[row]), METRICS, NOW)


def test_device_name_is_bounded_and_defaulted():
    assert logic.parse(payload(device_name="  A   b \n c  " + "x" * 200), METRICS, NOW).device_name.startswith("A b c")
    assert len(logic.parse(payload(device_name="x" * 200), METRICS, NOW).device_name) == 60
    assert logic.parse(payload(device_name=42), METRICS, NOW).device_name == "iPhone"


def test_statistic_ids_are_valid_and_stable():
    import re

    valid = re.compile(r"^(?!.+__)(?!_)[\da-z_]+(?<!_):(?!_)[\da-z_]+(?<!_)$")  # Home Assistant's own rule
    for metric in METRICS:
        sid = logic.statistic_id("3F2A91BC-0000-4000-8000-ABCDEF012345", metric)
        assert valid.match(sid), sid
    assert logic.statistic_id("3F2A91BC-0000-4000-8000-ABCDEF012345", "health.steps") == "lifebridge:health_steps_3f2a91bc"


def test_first_import_builds_a_running_sum():
    rows, delta = logic.merge_sum({}, {H: 100.0, H + 3600: 50.0}, base=0.0)
    assert rows == [(H, 100.0, 100.0), (H + 3600, 50.0, 150.0)]
    assert delta == 150.0


def test_importing_the_same_batch_twice_changes_nothing():
    incoming = {H: 100.0, H + 3600: 50.0}
    rows, delta = logic.merge_sum(dict(incoming), incoming, base=40.0)
    assert delta == 0.0
    assert rows == [(H, 100.0, 140.0), (H + 3600, 50.0, 190.0)]


def test_a_corrected_hour_reports_the_difference_for_later_rows():
    # The Watch synced late: the 09:00 hour was 100 steps and is really 400.
    rows, delta = logic.merge_sum({H: 100.0, H + 3600: 50.0}, {H: 400.0}, base=1000.0)
    assert rows == [(H, 400.0, 1400.0), (H + 3600, 50.0, 1450.0)]
    assert delta == 300.0


def test_a_deleted_sample_reduces_the_total():
    rows, delta = logic.merge_sum({H: 100.0}, {H: 0.0}, base=10.0)
    assert rows == [(H, 0.0, 10.0)]
    assert delta == -100.0


def test_hours_not_mentioned_are_kept():
    rows, delta = logic.merge_sum({H: 100.0, H + 7200: 30.0}, {H + 3600: 20.0}, base=0.0)
    assert [r[0] for r in rows] == [H, H + 3600, H + 7200]
    assert rows[-1][2] == 150.0
    assert delta == 20.0


def test_backfilling_older_history_keeps_the_series_continuous():
    """Old days imported after recent ones must not make the running sum jump."""
    series: dict[int, tuple[float, float]] = {}  # start -> (amount, running sum)

    def apply(incoming: dict[int, float]) -> None:
        first, last = min(incoming), max(incoming)
        existing = {s: a for s, (a, _) in series.items() if first <= s <= last}
        before = [s for s in series if s < first]
        base = series[max(before)][1] if before else 0.0
        rows, delta = logic.merge_sum(existing, incoming, base)
        for start, amount, running in rows:
            series[start] = (amount, running)
        for start in [s for s in series if s > last]:  # what async_adjust_statistics does
            series[start] = (series[start][0], series[start][1] + delta)

    day = 86_400
    apply({H: 10.0, H + 3600: 20.0})                 # live data arrives first
    apply({H - 2 * day: 5.0, H - 2 * day + 3600: 5.0})  # then history, oldest chunk
    apply({H - day: 7.0})                            # then a newer chunk
    apply({H - 2 * day: 6.0})                        # then a correction far in the past
    apply({H: 10.0, H + 3600: 20.0})                 # and a replay of the live data

    running = 0.0
    for start in sorted(series):
        amount, total = series[start]
        running += amount
        assert math.isclose(total, running), "running sum must equal the sum of all earlier hours"
    assert math.isclose(running, 6 + 5 + 7 + 10 + 20)


# Integration 0.7.0 (channel protocol 5): sleep hours and workout minutes per hour (ADR-022).
@pytest.mark.parametrize("metric", ["health.sleep_duration", "health.time_in_bed", "health.sleep_deep",
                                    "health.sleep_rem", "health.sleep_core", "health.sleep_awake"])
def test_accepts_sleep_hours_per_hour(metric):
    batch = logic.parse(payload(metric=metric, kind="sum", unit="h", rows=[[H, 0.75], [H + 3600, 1]]), METRICS, NOW)
    assert batch.metric == metric and batch.kind == "sum" and batch.unit == "h"


def test_accepts_workout_minutes_per_hour():
    batch = logic.parse(payload(metric="health.workout_minutes_today", kind="sum", unit="min", rows=[[H, 20]]), METRICS, NOW)
    assert batch.kind == "sum" and batch.unit == "min"


def test_still_refuses_metrics_with_no_history():
    with pytest.raises(logic.InvalidPayload):
        logic.parse(payload(metric="health.last_workout", kind="sum", unit="min"), METRICS, NOW)


def test_the_channel_advertises_protocol_8_so_the_app_sends_history_for_the_new_health_types():
    source = (COMPONENT / "channel.py").read_text()
    assert "PROTOCOL = 8" in source
    assert json.loads((COMPONENT / "manifest.json").read_text())["version"] == "0.10.0"


@pytest.mark.parametrize("metric,kind,unit", [
    ("health.wrist_temperature", "mean", "°C"), ("health.time_in_daylight", "sum", "min"),
    ("health.environmental_sound", "mean", "dB"), ("health.headphone_sound", "mean", "dB"),
    ("health.walking_steadiness", "mean", "%"), ("health.afib_burden", "mean", "%"),
    ("health.state_of_mind", "mean", "%"),
])
def test_accepts_the_data_types_added_in_0_10(metric, kind, unit):
    rows = [[H, 50, 25, 75]] if kind == "mean" else [[H, 12]]
    assert logic.parse(payload(metric=metric, kind=kind, unit=unit, rows=rows), METRICS, NOW).metric == metric


@pytest.mark.parametrize("metric,kind,unit", [
    ("health.blood_glucose", "mean", "mg/dL"), ("health.dietary_energy", "sum", "kcal"),
    ("health.dietary_protein", "sum", "g"), ("health.dietary_carbohydrates", "sum", "g"),
    ("health.dietary_fat", "sum", "g"), ("health.mindful_minutes", "sum", "min"),
])
def test_accepts_the_data_types_added_in_0_7(metric, kind, unit):
    rows = [[H, 98, 90, 110]] if kind == "mean" else [[H, 12]]
    assert logic.parse(payload(metric=metric, kind=kind, unit=unit, rows=rows), METRICS, NOW).metric == metric


@pytest.mark.parametrize("metric", ["health.menstrual_flow", "health.woke_up"])
def test_cycle_and_wake_have_no_statistics(metric):
    with pytest.raises(logic.InvalidPayload):
        logic.parse(payload(metric=metric), METRICS, NOW)
