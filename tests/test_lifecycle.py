"""The integration's notification lifecycle, as a table: every state against every event.

Later or repeated callbacks (a "delivered" after "displayed", an
acknowledgement after an action, a sweep after expiry) must never move a
notification backwards, and actioned/expired are final.
"""

import importlib.util
from pathlib import Path
import random
import sys

import pytest

_path = Path(__file__).parent.parent / "custom_components" / "lifebridge" / "channel_logic.py"
_spec = importlib.util.spec_from_file_location("channel_logic_lifecycle", _path)
logic = importlib.util.module_from_spec(_spec)
sys.modules["channel_logic_lifecycle"] = logic
_spec.loader.exec_module(logic)

NOW = 1_800_000_000.0
Q, DL, DP, AC, EX = logic.QUEUED, logic.DELIVERED, logic.DISPLAYED, logic.ACTIONED, logic.EXPIRED


def inbox_with(status, *, expires_in=600.0):
    note = logic.parse_notify({"message": "m", "valid_for": expires_in, "actions": [
        {"id": "go", "title": "Go", "perform": {"action": "light.turn_on", "target": {"entity_id": "light.porch"}}}]}, NOW)
    note.status = status
    if status == AC:
        note.action_id, note.action_outcome = "go", "done"
    return logic.Inbox([note]), note


def apply(inbox, note, event, now):
    if event == "ack_delivered":
        inbox.ack([note.id], DL, now)
    elif event == "ack_displayed":
        inbox.ack([note.id], DP, now)
    elif event == "sweep":
        inbox.expire(now)
    elif event == "press":
        try:
            inbox.claim_action(note.id, "go", now)
        except logic.InvalidRequest:
            pass
    elif event == "press_other":
        try:
            inbox.claim_action(note.id, "nope", now)
        except logic.InvalidRequest:
            pass


# (state, event, before expiry?) -> resulting state
TABLE = {
    (Q, "ack_delivered"): DL, (Q, "ack_displayed"): DP, (Q, "sweep"): Q, (Q, "press"): AC, (Q, "press_other"): Q,
    (DL, "ack_delivered"): DL, (DL, "ack_displayed"): DP, (DL, "sweep"): DL, (DL, "press"): AC, (DL, "press_other"): DL,
    (DP, "ack_delivered"): DP, (DP, "ack_displayed"): DP, (DP, "sweep"): DP, (DP, "press"): AC, (DP, "press_other"): DP,
    (AC, "ack_delivered"): AC, (AC, "ack_displayed"): AC, (AC, "sweep"): AC, (AC, "press"): AC, (AC, "press_other"): AC,
    (EX, "ack_delivered"): EX, (EX, "ack_displayed"): EX, (EX, "sweep"): EX, (EX, "press"): EX, (EX, "press_other"): EX,
}


@pytest.mark.parametrize(("state", "event"), sorted(TABLE))
def test_each_event_in_each_state_before_expiry(state, event):
    inbox, note = inbox_with(state)
    apply(inbox, note, event, NOW + 1)
    assert note.status == TABLE[(state, event)]


@pytest.mark.parametrize("state", [Q, DL, DP, AC, EX])
@pytest.mark.parametrize("event", ["ack_delivered", "ack_displayed", "sweep", "press"])
def test_after_expiry_only_unfinished_notifications_expire(state, event):
    inbox, note = inbox_with(state, expires_in=60)
    apply(inbox, note, event, NOW + 120)
    if state == AC:
        assert note.status == AC  # an answered notification is never relabelled expired
    elif event.startswith("ack"):
        # A late acknowledgement is still the truth: the phone has it. It is
        # recorded (never backwards), not overridden, and not counted as lost.
        assert note.status == TABLE[(state, event)]
        assert inbox.lost["expired"] == 0
        return
    else:
        assert note.status == EX
    # Only a notification that never reached the phone counts as lost.
    assert inbox.lost["expired"] == (1 if state == Q else 0)


def test_random_interleavings_never_move_backwards():
    rank = {Q: 0, DL: 1, DP: 2, AC: 3, EX: 3}
    rng = random.Random(0x11FE)
    for _ in range(3000):
        inbox, note = inbox_with(Q, expires_in=rng.choice([30, 600]))
        now, seen = NOW, Q
        for _ in range(10):
            now += rng.choice([0, 1, 20])
            apply(inbox, note, rng.choice(["ack_delivered", "ack_displayed", "sweep", "press", "press_other"]), now)
            assert rank[note.status] >= rank[seen], (seen, note.status)
            if seen in (AC, EX):
                assert note.status == seen
            seen = note.status


def test_a_second_press_while_the_first_runs_reports_running_not_failed():
    inbox, note = inbox_with(Q)
    _, action, verdict = inbox.claim_action(note.id, "go", NOW)
    assert verdict == "run" and action is not None and note.action_outcome == "running"
    again, action, verdict = inbox.claim_action(note.id, "go", NOW + 1)
    assert verdict == "already" and action is None and again.action_outcome == "running"


def test_actioned_survives_storage_with_its_outcome():
    inbox, note = inbox_with(AC)
    again = logic.Inbox.from_stored(inbox.to_dict())
    assert again.items[0].status == AC and again.items[0].action_outcome == "done"
    with pytest.raises(logic.InvalidRequest, match="already_actioned"):
        again.claim_action(note.id, "other", NOW)


@pytest.mark.parametrize("status,live", [(Q, True), (DL, True), (DP, True), (AC, False), (EX, False)])
def test_an_inbox_is_kept_for_a_departed_registration_only_while_something_is_live(status, live):
    # A phone that re-registers (or recovers from a copy) collects what is
    # still live; an inbox with only final notifications can go.
    inbox, _ = inbox_with(status)
    assert inbox.has_live() is live
    inbox.expire(NOW + 3600)
    assert inbox.has_live() is False
