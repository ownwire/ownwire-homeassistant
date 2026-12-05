"""Negative tests for device identity: which registration may act for which iPhone.

Each scenario is an attack or a mistake a household member's phone could
make against another's. A live counterpart runs the same scenarios against a real server.
"""

import hashlib
import hmac
import importlib
from pathlib import Path
import sys
import types

_dir = Path(__file__).parent.parent / "custom_components" / "lifebridge"
_pkg = types.ModuleType("lb_identity_pkg")
_pkg.__path__ = [str(_dir)]
sys.modules["lb_identity_pkg"] = _pkg
identity = importlib.import_module("lb_identity_pkg.identity")

B = "3f2a91bc-0000-4000-8000-00000000000b"
KEY_B = b"\x01" * 32
KEY_A = b"\x02" * 32


def proof(key):
    return hmac.new(key, b"lifebridge-install-v1", hashlib.sha256).hexdigest()


def everyone_alive(_entry):
    return True


def allow(bindings, device_id, entry, key=None, *, alive=everyone_alive, older_rival=False):
    refusal, _ = bindings.authorise(device_id, entry, proof(key) if key else None, alive=alive, older_rival=older_rival)
    return refusal is None


def test_first_registration_binds_and_keeps_working():
    b = identity.Bindings()
    assert allow(b, B, "entry-b", KEY_B)
    assert allow(b, B, "entry-b", KEY_B)
    assert allow(b, B, "entry-b")  # a request without the proof, from the bound registration
    assert b.bound_entry(B) == "entry-b"


def test_copied_device_id_is_refused_with_or_without_a_proof():
    b = identity.Bindings()
    assert allow(b, B, "entry-b", KEY_B)
    assert not allow(b, B, "entry-attacker")
    assert not allow(b, B, "entry-attacker", KEY_A)
    assert b.bound_entry(B) == "entry-b"


def test_copied_device_id_cannot_take_over_even_after_the_victim_is_removed():
    b = identity.Bindings()
    allow(b, B, "entry-b", KEY_B)
    assert not allow(b, B, "entry-attacker", KEY_A, alive=lambda e: e != "entry-b")


def test_same_installation_registering_again_takes_its_identity_back():
    b = identity.Bindings()
    allow(b, B, "entry-b", KEY_B)
    assert allow(b, B, "entry-b2", KEY_B)
    assert b.bound_entry(B) == "entry-b2"
    assert not allow(b, B, "entry-b")  # the superseded registration no longer speaks for it


def test_a_later_registration_is_not_bound_while_an_older_one_exists():
    # Upgrade from a version without bindings: two registrations already
    # share a device_id. The newer one must not win by asking first.
    b = identity.Bindings()
    assert not allow(b, B, "entry-newer", KEY_A, older_rival=True)
    assert allow(b, B, "entry-older", KEY_B)


def test_binding_from_an_older_app_upgrades_to_a_claim_and_then_holds():
    b = identity.Bindings()
    assert allow(b, B, "entry-b")  # old app: no proof
    assert not allow(b, B, "entry-attacker", KEY_A)  # still bound, still alive
    assert allow(b, B, "entry-b", KEY_B)  # app updated: proof recorded
    assert not allow(b, B, "entry-attacker", KEY_A, alive=lambda e: e != "entry-b")


def test_unclaimed_binding_moves_only_when_its_registration_is_gone():
    b = identity.Bindings()
    allow(b, B, "entry-b")
    assert not allow(b, B, "entry-b2")
    assert allow(b, B, "entry-b2", alive=lambda e: e != "entry-b")


def test_statistic_prefix_collision_is_refused():
    b = identity.Bindings()
    allow(b, B, "entry-b", KEY_B)
    lookalike = "3f2a91bc-ffff-4fff-8fff-ffffffffffff"  # same first eight characters
    assert not allow(b, lookalike, "entry-attacker", KEY_A)
    assert allow(b, "aaaa0000-0000-4000-8000-000000000000", "entry-c", KEY_A)


def test_malformed_proofs_are_ignored_not_trusted():
    b = identity.Bindings()
    allow(b, B, "entry-b", KEY_B)
    for junk in ("", "zz" * 32, proof(KEY_B).upper(), proof(KEY_B)[:-1], 42, None, ["x"]):
        refusal, _ = b.authorise(B, "entry-attacker", junk, alive=everyone_alive, older_rival=False)
        assert refusal == identity.CONFLICT


def test_stored_proofs_are_digests_and_survive_a_restart():
    b = identity.Bindings()
    allow(b, B, "entry-b", KEY_B)
    stored = b.to_dict()
    assert proof(KEY_B) not in str(stored)
    again = identity.Bindings(stored)
    assert allow(again, B, "entry-b2", KEY_B)
    assert not allow(again, B, "entry-x", KEY_A)


def test_corrupt_storage_is_dropped_row_by_row():
    again = identity.Bindings({B: {"entry": "entry-b", "claim": 7}, "x": "junk", 3: {"entry": "y"}})
    assert again.to_dict() == {B: {"entry": "entry-b", "claim": None}}


def test_replay_guard_refuses_a_repeated_signature():
    guard = identity.ReplayGuard(window=300)
    assert guard.first_time("sig-1", 1000.0)
    assert not guard.first_time("sig-1", 1001.0)
    assert guard.first_time("sig-2", 1001.0)


def test_replay_guard_forgets_old_signatures_and_refuses_when_flooded():
    guard = identity.ReplayGuard(window=1, limit=4)
    for i in range(4):
        assert guard.first_time(f"s{i}", 1000.0)
    assert guard.check("s-new", 1000.0, 1000.0) == "busy"  # full of fresh entries: temporary, not "replayed"
    assert guard.first_time("s-new", 1010.0)  # old ones expired


# --- Durable replay memory -------------------------------------------------

SIG = "ab" * 32


def test_a_signature_seen_before_a_restart_is_still_refused_after_it():
    guard = identity.ReplayGuard(window=300)
    assert guard.first_time(SIG, now=1000, sent=1000)
    restored = identity.ReplayGuard.from_dict(guard.to_dict(), window=300, now=1200)
    assert restored.first_time(SIG, now=1200, sent=1000) is False


def test_the_saved_memory_holds_only_signatures_still_inside_their_window():
    guard = identity.ReplayGuard(window=300)
    guard.first_time("01" * 32, now=1000, sent=1000)
    guard.first_time("02" * 32, now=1250, sent=1250)
    restored = identity.ReplayGuard.from_dict(guard.to_dict(), window=300, now=1400)
    assert len(restored) == 1  # the first one's timestamp is now too old to be accepted anyway


def test_a_timestamp_from_the_future_is_remembered_until_it_has_passed():
    # A phone whose clock runs ahead (allowed up to the skew) signs a request
    # that stays acceptable longer; its signature must be kept that long.
    guard = identity.ReplayGuard(window=300)
    guard.first_time(SIG, now=1000, sent=1250)
    restored = identity.ReplayGuard.from_dict(guard.to_dict(), window=300, now=1500)
    assert restored.first_time(SIG, now=1500, sent=1250) is False


def test_only_a_bounded_prefix_of_each_signature_is_stored():
    guard = identity.ReplayGuard(window=300)
    guard.first_time(SIG, now=1000, sent=1000)
    assert all(len(key) == 32 for key in guard.to_dict()["seen"])


def test_a_damaged_saved_memory_refuses_what_it_might_have_held():
    # 0.5.0 kept the newest entries of a damaged file and accepted the rest
    # afresh; a "garbage" file started empty. Both reopened the window.
    data = {"seen": {f"{i:032x}": 1000 + i for i in range(50)} | {"bad": "x", "bool": True}}
    restored = identity.ReplayGuard.from_dict(data, window=300, now=1000, limit=10)
    assert restored.check(SIG, sent=1000, now=1000) == "stale"
    assert restored.check(SIG, sent=1400, now=1400) is None  # a freshly signed request gets through
    garbage = identity.ReplayGuard.from_dict("garbage", window=300, now=1000)
    assert garbage.check(SIG, sent=999, now=1000) == "stale"


def test_once_an_iphone_uses_receipts_the_old_way_is_closed_for_it_even_after_it_reconnects():
    bindings = identity.Bindings()
    proof = "0b" * 32
    assert bindings.authorise(B, "entry-1", proof, alive=lambda _: True, older_rival=False) == (None, True)
    assert not bindings.uses_receipts(B)
    assert bindings.mark_receipted(B) and not bindings.mark_receipted(B)
    restored = identity.Bindings(bindings.to_dict())
    assert restored.uses_receipts(B)
    assert restored.authorise(B, "entry-2", proof, alive=lambda _: False, older_rival=False) == (None, True)
    assert restored.uses_receipts(B)


def test_a_lost_history_replay_memory_refuses_only_the_next_few_minutes():
    # The history guard remembers six hours; losing it must not block history
    # for six hours. Requests can't be signed more than `ahead` in the future,
    # so refusing those signed before now + ahead covers every captured one.
    guard = identity.ReplayGuard.from_dict(None, window=6 * 3600, now=1000, expected=True, ahead=300)
    assert guard.floor == 1300
    assert guard.check("a" * 64, 1299, 1000) == identity.STALE
    assert guard.check("b" * 64, 1301, 1301) is None
