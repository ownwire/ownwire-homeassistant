"""The replay journal under long-term and adverse conditions.

Each test is one requirement: long legitimate use never locks the channel,
and no replay is ever admitted, across restarts, damage, interrupted writes,
full disks and clock changes. ``verify`` (the signature and clock check) is
applied as the channel applies it, so the two together are what is tested.
"""

import asyncio
import hashlib
import importlib
import json
from pathlib import Path
import sys
import time
import types

_dir = Path(__file__).parent.parent / "custom_components" / "lifebridge"
_pkg = types.ModuleType("lb_replay_pkg")
_pkg.__path__ = [str(_dir)]
sys.modules["lb_replay_pkg"] = _pkg
identity = importlib.import_module("lb_replay_pkg.identity")
channel_logic = importlib.import_module("lb_replay_pkg.channel_logic")

WINDOW = channel_logic.MAX_SKEW
KEYS = {name: hashlib.sha256(name.encode()).digest() for name in ("kitchen", "alex", "sam")}


def signed(device, sent, body=b'{"type":"ack"}'):
    stamp = f"{sent:.3f}"
    return stamp, channel_logic.sign(KEYS[device], stamp, body), body


class Server:
    """The channel's admission path: verify, then the journal, then (for a change) disk."""

    def __init__(self, disk=None, now=0.0):
        self.disk = disk if disk is not None else {}
        self.guard = identity.ReplayGuard.from_dict(self.disk.get("replay"), WINDOW, now, expected="replay" in self.disk)
        self.effects = 0
        self.disk_full = False

    async def save(self):
        if self.disk_full:
            raise OSError(28, "No space left on device")
        self.disk["replay"] = json.loads(json.dumps(self.guard.to_dict()))

    def request(self, device, stamp, signature, body, now, *, durable=True):
        problem = channel_logic.verify(KEYS[device], stamp, body, signature, now)
        if problem:
            return 401, problem
        refused = asyncio.run(identity.admit(self.guard, self.save, signature, float(stamp), now, device, durable=durable))
        if refused:
            return refused[0], refused[1]["error"]
        self.effects += 1
        return 200, "ok"


def test_ten_thousand_sequential_legitimate_requests_never_fill_the_journal():
    server, now, started = Server(), 1_000_000.0, time.perf_counter()
    sizes = []
    for i in range(10_000):
        device = ("kitchen", "alex", "sam")[i % 3]
        now += 0.5  # one request every half second, around the clock: far beyond normal use
        assert server.request(device, *signed(device, now), now)[0] == 200
        sizes.append(len(server.guard))
    elapsed = time.perf_counter() - started
    assert server.effects == 10_000
    # Bounded by the request rate times the window, not by how long it has run.
    assert max(sizes) <= 2 * WINDOW / 0.5 + 1
    assert sizes[-1] <= max(sizes) and server.guard.stats["busy"] == 0
    assert len(json.dumps(server.disk["replay"])) < 100_000
    assert elapsed < 30, f"{10_000 / elapsed:.0f} requests/s"


def test_concurrent_copies_of_one_request_take_effect_exactly_once():
    server, now = Server(), 5000.0
    request = signed("alex", now)

    async def burst():
        async def one():
            await asyncio.sleep(0)
            refused = await identity.admit(server.guard, server.save, request[1], now, now, "alex", durable=True)
            return refused is None
        return await asyncio.gather(*(one() for _ in range(6)))

    assert sum(asyncio.run(burst())) == 1


def test_a_replay_is_refused_before_and_after_a_restart():
    server, now = Server(), 5000.0
    request = signed("sam", now)
    assert server.request("sam", *request, now)[0] == 200
    assert server.request("sam", *request, now + 1) == (409, "replayed")
    restarted = Server(server.disk, now + 60)
    assert restarted.request("sam", *request, now + 60) == (409, "replayed")
    assert restarted.effects == 0


def test_replays_at_the_edge_of_the_window():
    server, sent = Server(), 5000.0
    request = signed("alex", sent)
    # Accepted at the very last moment its timestamp allows...
    assert server.request("alex", *request, sent + WINDOW)[0] == 200
    # ...and refused at that same moment, and just after, by the journal or the clock.
    assert server.request("alex", *request, sent + WINDOW) == (409, "replayed")
    assert server.request("alex", *request, sent + WINDOW + 0.001)[0] in (401, 409)
    # A phone clock running ahead: remembered until its own timestamp leaves the window.
    ahead = signed("alex", sent + WINDOW)
    assert server.request("alex", *ahead, sent)[0] == 200
    assert server.request("alex", *ahead, sent + 2 * WINDOW) == (409, "replayed")


def test_expired_entries_are_compacted_away():
    server, now = Server(), 5000.0
    for i in range(500):
        server.request("kitchen", *signed("kitchen", now + i * 0.01), now + i * 0.01)
    assert len(server.guard) == 500
    later = now + 3 * WINDOW
    server.request("kitchen", *signed("kitchen", later), later)
    assert len(server.guard) == 1 and len(server.disk["replay"]["seen"]) == 1
    assert server.guard.stats["forgotten"] == 500


def test_at_capacity_it_is_busy_for_a_while_not_replayed_and_not_forever():
    guard = identity.ReplayGuard(WINDOW, limit=100, per_device=60)
    now = 5000.0
    for i in range(60):
        assert guard.check(f"{i:032x}", now, now, "alex") is None
    assert guard.check("f" * 32, now, now, "alex") == "busy"  # alex is flooding
    for i in range(40):
        assert guard.check(f"{1000 + i:032x}", now, now, "sam") is None  # others are not locked out
    assert guard.check("e" * 32, now, now, "kitchen") == "busy"  # now the whole journal is full
    wait = guard.retry_after(now, "kitchen", "busy")
    assert 0 < wait <= WINDOW + 1
    assert guard.check("e" * 32, now + wait, now + wait, "kitchen") is None  # room by the time it said
    assert guard.stats["busy"] == 2 and guard.stats["replayed"] == 0


def test_a_full_disk_refuses_changes_without_taking_effect_and_recovers():
    server, now = Server(), 5000.0
    server.disk_full = True
    request = signed("alex", now)
    assert server.request("alex", *request, now) == (503, "storage_unavailable")
    assert server.effects == 0
    # Reads still work; a change waits until the disk has room, then a fresh signature gets through.
    assert server.request("sam", *signed("sam", now), now, durable=False)[0] == 200
    server.disk_full = False
    assert server.request("alex", *request, now + 1) == (409, "replayed")  # never "unforgotten"
    assert server.request("alex", *signed("alex", now + 1), now + 1)[0] == 200


def test_a_corrupt_journal_refuses_everything_it_might_have_held_then_recovers():
    server, now = Server(), 5000.0
    captured = signed("sam", now)
    assert server.request("sam", *captured, now)[0] == 200
    # Home Assistant sets a corrupt file aside and loads nothing.
    restarted = Server({}, now + 10)
    restarted.guard = identity.ReplayGuard.from_dict(None, WINDOW, now + 10, expected=True)
    assert restarted.request("sam", *captured, now + 10) == (409, "stale")
    assert restarted.request("sam", *signed("sam", now + 10), now + 10) == (409, "stale")
    assert restarted.guard.retry_after(now + 10, "sam", "stale") <= WINDOW + 1
    later = now + 10 + WINDOW + 1
    assert restarted.request("sam", *signed("sam", later), later)[0] == 200
    assert restarted.request("sam", *captured, later)[0] == 401  # by now the clock refuses it too
    # A half-readable file is treated the same way.
    damaged = {"seen": {"ab" * 16: "not a time"}}
    assert identity.ReplayGuard.from_dict(damaged, WINDOW, now).check("cd" * 16, now, now) == "stale"


def test_an_interrupted_write_leaves_the_old_journal_and_the_request_without_effect():
    server, now = Server(), 5000.0
    assert server.request("alex", *signed("alex", now), now)[0] == 200
    before = json.loads(json.dumps(server.disk))
    request = signed("alex", now + 1)

    class PowerCut(BaseException):
        pass

    async def cut():
        raise PowerCut  # Home Assistant writes atomically: the file is either old or new

    try:
        asyncio.run(identity.admit(server.guard, cut, request[1], now + 1, now + 1, "alex", durable=True))
    except PowerCut:
        pass
    assert server.effects == 1
    restarted = Server(before, now + 2)
    assert restarted.request("alex", *request, now + 2)[0] == 200  # it never took effect, so once is right
    assert restarted.request("alex", *request, now + 3) == (409, "replayed")
    assert server.effects + restarted.effects == 2


def test_a_clock_rollback_cannot_bring_a_forgotten_request_back():
    server, now = Server(), 5000.0
    captured = signed("alex", now)
    assert server.request("alex", *captured, now)[0] == 200
    later = now + WINDOW + 100  # forgotten: its timestamp has left the window
    server.request("alex", *signed("alex", later), later)
    assert len(server.guard) == 1
    rolled_back = now + 60  # Home Assistant's clock is set back
    assert server.request("alex", *captured, rolled_back) == (409, "stale")
    assert server.request("alex", *signed("alex", later + 1), rolled_back)[0] == 401  # the phone's own time: clock
    assert server.effects == 2


def test_a_forward_jump_and_back_reopens_nothing():
    server, now = Server(), 5000.0
    captured = signed("sam", now)
    assert server.request("sam", *captured, now)[0] == 200
    jumped = now + 86_400
    assert server.request("sam", *signed("sam", now + 1), jumped)[0] == 401  # phones are refused meanwhile
    server.request("sam", *signed("sam", jumped), jumped)  # a phone that jumped too: forgets everything older
    assert server.request("sam", *captured, now + 5) == (409, "stale")  # back again
    # The floor follows the phones' own timestamps, not the jumped clock: a
    # request signed after the last one forgotten is new, and is accepted.
    assert server.request("sam", *signed("sam", now + 6), now + 6)[0] == 200


def test_three_household_phones_share_the_journal_without_interfering():
    server, now = Server(), 5000.0
    sent = {device: [] for device in KEYS}
    for i in range(3000):
        device = ("kitchen", "alex", "sam")[i % 3]
        now += 0.2
        request = signed(device, now, body=f'{{"type":"ack","n":{i}}}'.encode())
        assert server.request(device, *request, now)[0] == 200
        sent[device].append(request)
    for device, requests in sent.items():
        assert server.request(device, *requests[-1], now) == (409, "replayed")
        other = next(d for d in KEYS if d != device)
        assert server.request(other, *requests[-1], now)[0] == 401  # another phone's request is not theirs
    assert server.effects == 3000
