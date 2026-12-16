"""Tests for the channel's pure logic: signing, validation, inbox rules."""

import hashlib
import importlib.util
from pathlib import Path
import sys

import pytest

_path = Path(__file__).parent.parent / "custom_components" / "lifebridge" / "channel_logic.py"
_spec = importlib.util.spec_from_file_location("channel_logic", _path)
logic = importlib.util.module_from_spec(_spec)
sys.modules["channel_logic"] = logic
_spec.loader.exec_module(logic)

NOW = 1_800_000_000.0
VECTOR = "a4b0cff7ea8f2caebf5e22e183dea08e0a7acfdccc0d21892930085d360526a0"
HOOK = "a" * 64


def note(**extra):
    return logic.parse_notify({"message": "Front door opened", **extra}, NOW)


# --- signing ---

def test_channel_id_and_key_are_stable_and_distinct():
    assert logic.channel_id(HOOK) == logic.channel_id(HOOK)
    assert logic.channel_id(HOOK) != logic.channel_id("b" * 64)
    assert logic.channel_id(HOOK) != logic.signing_key(HOOK).hex()
    assert HOOK not in logic.channel_id(HOOK)


def test_known_vector_shared_with_the_app():
    # The Swift client has the same vector; if either side changes, both tests fail.
    assert logic.channel_id("webhook-123") == "838c542bffb0605dc584e85d4a0f3ffc1ce45759b379b23c3c32a3382a3cfe14"
    key = logic.signing_key("webhook-123")
    assert logic.sign(key, "1800000000", b'{"type":"poll"}') == "8dfe0167fef496fa579229ff01288ccc6f1a7f3c0576582bc89cc42e5b1f35b3"


def test_signature_accepts_only_the_right_key_body_and_time():
    key = logic.signing_key(HOOK)
    body = b'{"type":"poll"}'
    good = logic.sign(key, str(NOW), body)
    assert logic.verify(key, str(NOW), body, good, NOW) is None
    assert logic.verify(key, str(NOW), body, good.upper(), NOW) is None
    assert logic.verify(key, str(NOW), b'{"type":"action"}', good, NOW) == "bad_signature"
    assert logic.verify(logic.signing_key("other"), str(NOW), body, good, NOW) == "bad_signature"
    assert logic.verify(key, str(NOW), body, None, NOW) == "unsigned"
    assert logic.verify(key, None, body, good, NOW) == "unsigned"
    assert logic.verify(key, "soon", body, good, NOW) == "unsigned"


def test_old_or_future_requests_are_refused_as_clock_problems():
    key = logic.signing_key(HOOK)
    stamp = str(NOW - 301)
    assert logic.verify(key, stamp, b"{}", logic.sign(key, stamp, b"{}"), NOW) == "clock"
    stamp = str(NOW + 301)
    assert logic.verify(key, stamp, b"{}", logic.sign(key, stamp, b"{}"), NOW) == "clock"
    stamp = str(NOW - 299)
    assert logic.verify(key, stamp, b"{}", logic.sign(key, stamp, b"{}"), NOW) is None


def test_a_forged_timestamp_is_reported_as_a_bad_signature_not_a_clock_problem():
    key = logic.signing_key(HOOK)
    assert logic.verify(key, str(NOW - 9999), b"{}", "00" * 32, NOW) == "bad_signature"


# --- validation ---

def test_minimal_notification():
    n = note()
    assert n.message == "Front door opened" and n.title == "" and n.actions == []
    assert n.status == logic.QUEUED and n.expires == NOW + logic.DEFAULT_TTL and len(n.id) == 32


def test_actions_keep_their_service_private():
    n = note(actions=[{"id": "lock", "title": "Lock it", "perform": {"action": "lock.lock", "target": {"entity_id": "lock.front"}}}])
    assert n.actions[0].service == {"domain": "lock", "service": "lock", "data": {}, "target": {"entity_id": "lock.front"}}
    assert "service" not in n.public()["actions"][0]
    assert "perform" not in n.public()["actions"][0]
    assert logic.Notification.from_dict(n.to_dict()).actions[0].service == n.actions[0].service


@pytest.mark.parametrize("bad, reason", [
    ({"message": ""}, "message_missing"),
    ({"message": None}, "message_missing"),
    ({"message": 5}, "message_missing"),
    ({"message": "x" * 1001}, "message_too_long"),
    ({"message": "ok", "title": "x" * 121}, "title_too_long"),
    ({"message": "ok", "tag": "Has Spaces"}, "tag_invalid"),
    ({"message": "ok", "valid_for": 5}, "valid_for_invalid"),
    ({"message": "ok", "valid_for": 10**9}, "valid_for_invalid"),
    ({"message": "ok", "valid_for": True}, "valid_for_invalid"),
    ({"message": "ok", "actions": "lock"}, "actions_invalid"),
    ({"message": "ok", "actions": [{"id": str(i), "title": "t"} for i in range(5)]}, "actions_invalid"),
    ({"message": "ok", "actions": ["lock"]}, "actions_invalid"),
    ({"message": "ok", "actions": [{"id": "Bad Id", "title": "t"}]}, "action_id_invalid"),
    ({"message": "ok", "actions": [{"id": "a", "title": "t"}, {"id": "a", "title": "u"}]}, "action_id_invalid"),
    ({"message": "ok", "actions": [{"id": "a", "title": ""}]}, "action_title_missing"),
    ({"message": "ok", "actions": [{"id": "a", "title": "x" * 41}]}, "action_title_too_long"),
    ({"message": "ok", "actions": [{"id": "a", "title": "t", "perform": "lock.lock"}]}, "service_invalid"),
    ({"message": "ok", "actions": [{"id": "a", "title": "t", "perform": {"action": "not a service"}}]}, "service_invalid"),
    ({"message": "ok", "actions": [{"id": "a", "title": "t", "perform": {"action": "lock.lock", "data": []}}]}, "service_invalid"),
])
def test_bad_notifications_are_refused(bad, reason):
    with pytest.raises(logic.InvalidRequest, match=reason):
        logic.parse_notify(bad, NOW)


def test_watch_list_validation():
    assert logic.parse_watch(None) == []
    assert logic.parse_watch(["sensor.a", "sensor.a", "light.b"]) == ["sensor.a", "light.b"]
    for bad in ("sensor.a", ["nope"], [5], ["sensor.a"] * 25, ["{{ states }}"]):
        with pytest.raises(logic.InvalidRequest):
            logic.parse_watch(bad)


# --- inbox ---

def test_pending_until_acknowledged_then_not_resent():
    inbox = logic.Inbox()
    a, b = note(), note()
    inbox.add(a); inbox.add(b)
    assert [n.id for n in inbox.pending(NOW)] == [a.id, b.id]
    inbox.ack([a.id], logic.DELIVERED, NOW + 1)
    assert [n.id for n in inbox.pending(NOW + 2)] == [b.id]


def test_an_unacknowledged_notification_is_offered_again():
    inbox = logic.Inbox()
    inbox.add(note())
    assert len(inbox.pending(NOW)) == 1
    assert len(inbox.pending(NOW + 60)) == 1  # the phone never confirmed, so it is still pending


def test_acks_only_move_forwards():
    inbox = logic.Inbox()
    n = note(); inbox.add(n)
    inbox.ack([n.id], logic.DISPLAYED, NOW + 1)
    assert inbox.ack([n.id], logic.DELIVERED, NOW + 2) == []
    assert n.status == logic.DISPLAYED and n.status_at == NOW + 1
    assert inbox.ack(["missing"], logic.DELIVERED, NOW) == []
    with pytest.raises(logic.InvalidRequest):
        inbox.ack([n.id], logic.ACTIONED, NOW)


def test_expired_notifications_are_not_delivered():
    inbox = logic.Inbox()
    n = note(valid_for=60); inbox.add(n)
    assert inbox.pending(NOW + 61) == []
    assert n.status == logic.EXPIRED


def test_an_undelivered_expiry_is_counted_once_and_a_delivered_one_is_not():
    inbox = logic.Inbox()
    never = note(valid_for=60); seen = note(valid_for=60)
    inbox.add(never); inbox.add(seen)
    inbox.ack([seen.id], logic.DELIVERED, NOW + 1)
    assert [n.id for n in inbox.expire(NOW + 61)] == [never.id]
    assert inbox.expire(NOW + 62) == []            # not counted again
    assert inbox.lost == {"expired": 1, "overflow": 0}


def test_same_tag_replaces_the_older_notification():
    inbox = logic.Inbox()
    inbox.add(note(tag="door")); newer = note(tag="door"); inbox.add(newer); inbox.add(note(tag="window"))
    assert [n.tag for n in inbox.items] == ["door", "window"]
    assert inbox.items[0].id == newer.id


def test_a_full_inbox_sheds_finished_notifications_before_undelivered_ones():
    inbox = logic.Inbox()
    finished = [note() for _ in range(logic.MAX_INBOX - 1)]
    for n in finished:
        inbox.add(n)
    inbox.ack([n.id for n in finished], logic.DISPLAYED, NOW + 1)
    waiting = note(); inbox.add(waiting)
    for _ in range(50):                             # room is made by shedding what the phone already has
        assert inbox.add(note()) == []
    assert len(inbox.items) == logic.MAX_INBOX and waiting in inbox.items
    assert inbox.lost["overflow"] == 0


def test_only_when_everything_is_undelivered_is_one_dropped_and_it_is_counted():
    inbox = logic.Inbox()
    first = note(); inbox.add(first)
    for _ in range(logic.MAX_INBOX - 1):
        assert inbox.add(note()) == []
    dropped = inbox.add(note())
    assert [n.id for n in dropped] == [first.id]    # the oldest undelivered one, and the caller is told
    assert len(inbox.items) == logic.MAX_INBOX and inbox.lost["overflow"] == 1
    assert inbox.depth() == logic.MAX_INBOX


def test_the_home_proof_needs_the_key_and_a_proper_nonce():
    key = logic.signing_key(HOOK)
    nonce = "ab" * 16
    assert logic.home_proof(key, nonce) == logic.home_proof(key, nonce)
    assert logic.home_proof(key, nonce) != logic.home_proof(key, "cd" * 16)
    assert logic.home_proof(key, nonce) != logic.home_proof(logic.signing_key("other"), nonce)
    # Shared with the Swift client's test.
    assert logic.home_proof(logic.signing_key("webhook-123"), "00112233445566778899aabbccddeeff") == VECTOR
    for bad in (None, "", "short", "zz" * 16, "AB" * 16, 5):
        with pytest.raises(logic.InvalidRequest, match="nonce_invalid"):
            logic.home_proof(key, bad)


def test_the_test_notification_is_short_lived_and_replaces_itself():
    inbox = logic.Inbox()
    inbox.add(logic.test_notification(NOW)); inbox.add(logic.test_notification(NOW + 5))
    assert len(inbox.items) == 1 and inbox.items[0].expires == NOW + 605
    assert [a.id for a in inbox.items[0].actions] == ["confirm"] and inbox.items[0].actions[0].service is None


def test_an_action_runs_exactly_once():
    inbox = logic.Inbox()
    n = note(actions=[{"id": "lock", "title": "Lock"}, {"id": "ignore", "title": "Ignore"}]); inbox.add(n)
    item, action, verdict = inbox.claim_action(n.id, "lock", NOW + 5)
    assert verdict == "run" and action.id == "lock" and item.status == logic.ACTIONED
    # A retry of the same request is recognised and does not run again.
    _, action, verdict = inbox.claim_action(n.id, "lock", NOW + 6)
    assert verdict == "already" and action is None
    # A different action on an already-answered notification is refused.
    with pytest.raises(logic.InvalidRequest, match="already_actioned"):
        inbox.claim_action(n.id, "ignore", NOW + 7)


def test_actions_are_refused_when_unknown_or_expired():
    inbox = logic.Inbox()
    n = note(valid_for=60, actions=[{"id": "lock", "title": "Lock"}]); inbox.add(n)
    with pytest.raises(logic.InvalidRequest, match="unknown_notification"):
        inbox.claim_action("nope", "lock", NOW)
    with pytest.raises(logic.InvalidRequest, match="unknown_action"):
        inbox.claim_action(n.id, "open_garage", NOW)
    with pytest.raises(logic.InvalidRequest, match="expired"):
        inbox.claim_action(n.id, "lock", NOW + 61)


def test_inbox_survives_a_round_trip_to_storage():
    inbox = logic.Inbox()
    n = note(title="Door", tag="door", urgent=True, actions=[{"id": "lock", "title": "Lock", "destructive": True, "perform": {"action": "lock.lock"}}])
    inbox.add(n); inbox.ack([n.id], logic.DELIVERED, NOW + 1)
    inbox.lost["expired"] = 3
    restored = logic.Inbox.from_stored(inbox.to_dict())
    assert restored.to_dict() == inbox.to_dict() and restored.lost == {"expired": 3, "overflow": 0}
    assert restored.items[0].status == logic.DELIVERED and restored.items[0].actions[0].destructive
    # Version 0.2.0 stored a bare list; it still loads.
    old = logic.Inbox.from_stored(inbox.to_dict()["items"])
    assert [n.id for n in old.items] == [n.id] and old.lost == {"expired": 0, "overflow": 0}


# --- choosing which iPhone a notification goes to (households) ---

SAM = logic.Phone("e1", "AAAA-1111", "reg-sam", ("iPhone", "Sam's iPhone"))
ALEX = logic.Phone("e2", "BBBB-2222", "reg-alex", ("iPhone", "Alex's iPhone"))
PHONES = [SAM, ALEX]


def test_no_target_means_every_phone():
    assert logic.match_phones(None, PHONES) == PHONES
    assert logic.match_phones([], PHONES) == PHONES


def test_the_name_given_in_home_assistant_finds_one_phone():
    assert logic.match_phones("sam's iphone", PHONES) == [SAM]
    assert logic.match_phones(["Alex's iPhone"], PHONES) == [ALEX]


def test_a_name_shared_by_two_phones_is_refused_not_sent_to_both():
    # Regression: every iPhone registers as "iPhone"; this reached the whole household.
    with pytest.raises(logic.TargetError, match="matches 2 iPhones"):
        logic.match_phones("iPhone", PHONES)


def test_device_picker_ids_and_lifebridge_ids_are_exact():
    assert logic.match_phones("reg-alex", PHONES) == [ALEX]
    assert logic.match_phones("AAAA-1111", PHONES) == [SAM]
    assert logic.match_phones(["reg-sam", "reg-alex", "reg-sam"], PHONES) == [SAM, ALEX]


def test_an_unknown_target_is_refused():
    with pytest.raises(logic.TargetError, match="No Ownwire iPhone called 'Kim'"):
        logic.match_phones("Kim", PHONES)


def test_a_single_phone_called_iphone_is_fine():
    assert logic.match_phones("iPhone", [SAM]) == [SAM]


def test_typographic_apostrophes_and_spacing_match_what_people_type():
    # Regression, found in the Simulator: iOS smart punctuation registers
    # "Sam’s iPhone" (curly apostrophe); YAML is typed with a straight one.
    curly = logic.Phone("e3", "CCCC-3333", "reg-kim", ("iPhone", "Kim’s  iPhone"))
    assert logic.match_phones("Kim's iPhone", [curly, ALEX]) == [curly]
    assert logic.match_phones("kim‘s iphone ", [curly, ALEX]) == [curly]
    assert logic.match_phones("Alex’s iPhone", [curly, ALEX]) == [ALEX]


# --- history signed earlier (protocol 7) ---

def test_history_groups_may_have_been_signed_up_to_six_hours_ago():
    # iOS may hold a background upload back before sending it; the signature
    # is fixed when it is queued. Only history groups get the longer age.
    key = logic.signing_key(HOOK)
    stamp = str(NOW - 5 * 3600)
    signature = logic.sign(key, stamp, b"{}")
    assert logic.verify(key, stamp, b"{}", signature, NOW, window=logic.HISTORY_SKEW) is None
    assert logic.age_allowed("history_group", NOW - 5 * 3600, NOW)
    assert not logic.age_allowed("history_group", NOW - 6 * 3600 - 1, NOW)
    assert not logic.age_allowed("poll", NOW - 301, NOW)
    assert not logic.age_allowed("history", NOW - 301, NOW)
    assert logic.age_allowed("poll", NOW - 299, NOW)


def test_history_groups_signed_in_the_future_get_no_extra_room():
    assert not logic.age_allowed("history_group", NOW + 301, NOW)
    assert logic.age_allowed("history_group", NOW + 299, NOW)


def test_the_channel_key_comes_from_mobile_apps_secret_once_encryption_is_on():
    """Protocol 9: the webhook ID is in every plain-HTTP request's URL; the secret never is."""
    secret = "ab" * 32
    plain = {"webhook_id": HOOK, "supports_encryption": False, "secret": None}
    assert logic.channel_key(plain) == logic.signing_key(HOOK)
    assert logic.channel_key({"webhook_id": HOOK}) == logic.signing_key(HOOK)
    encrypted = {"webhook_id": HOOK, "supports_encryption": True, "secret": secret}
    assert logic.channel_key(encrypted) == hashlib.sha256(b"lifebridge-key-v2:" + secret.encode()).digest()
    assert logic.channel_key(encrypted) != logic.signing_key(HOOK)
    # Encryption claimed with no usable secret is not trusted to mean anything: the old key.
    assert logic.channel_key({"webhook_id": HOOK, "supports_encryption": True, "secret": None}) == logic.signing_key(HOOK)


def test_known_v2_vector_shared_with_the_app():
    # The Swift client has the same vector; if either side changes, both tests fail.
    key = logic.channel_key({"webhook_id": "webhook-123", "supports_encryption": True, "secret": "00" * 32})
    assert logic.sign(key, "1800000000", b'{"type":"poll"}') == "47850d7980b35315dc9ed4b001c3873920946d2933394fa1908c92eef4de6a2d"
