"""Short, seeded runs of the soak (``soak.py``) on every test run.

The full 30-day run is ``uv run --no-project python homeassistant/tests/soak.py``.
Each mutation puts back one behaviour from 0.5.0 (integration or app); the
soak must fail on it, or its checks could not see that defect.
"""

import pytest

from soak import MUTATIONS, Sim


@pytest.mark.parametrize("seed,days", [(7, 5), (3, 6)])
def test_days_of_everything_going_wrong_leave_every_hour_right(seed, days):
    result = Sim(seed=seed, days=days).run()
    failed = [name for name, ok in result["checks"].items() if not ok]
    assert not failed, failed
    assert result["events"]["receipts"] > 500 and result["events"]["ha_crashes"] >= 1
    assert result["replay"]["attempts"] > 0 and "ADMITTED" not in result["replay"]["outcomes"]


# The shortest seeded runs that reach each defect's trigger (measured, 23 November 2026).
CAUGHT_BY = {
    "ordering": (7, 4, "no_older_reading_over_newer"),
    "claim": (7, 4, "no_action_run_twice"),
    "replay-memory": (7, 4, "no_replay_admitted"),
    "recent-window": (3, 6, "no_history_lost_or_wrong"),  # needs an outage longer than 48 hours
    "adjust": (3, 6, "running_sums_continuous"),  # needs a crash between the write and the adjustment
}


@pytest.mark.parametrize("mutation", sorted(MUTATIONS))
def test_each_old_behaviour_makes_the_soak_fail(mutation):
    seed, days, check = CAUGHT_BY[mutation]
    result = Sim(seed=seed, days=days, mutate=(mutation,)).run()
    assert not result["passed"] and not result["checks"][check]
