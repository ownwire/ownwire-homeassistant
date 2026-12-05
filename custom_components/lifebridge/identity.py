"""Which Mobile App registration may speak for which Ownwire iPhone.

Pure logic, no Home Assistant imports, tested on its own.

The problem
-----------
Home Assistant's Mobile App lets anyone with an access token register a
"device" and choose its ``device_id``. It does not refuse a second
registration with a ``device_id`` that is already in use. Ownwire keeps
each iPhone's notification inbox and history under that ``device_id``, so
without this module a second registration that copied another iPhone's
``device_id`` would share its inbox (read, acknowledge, press buttons) and
write into its statistics. Names and IDs the caller chooses are claims, not
credentials.

The rule
--------
Each ``device_id`` is *bound* to exactly one registration (config entry).
Only the bound registration's signed requests and history are accepted for
that ``device_id``; any other registration claiming it is refused with
``identity_conflict``. The binding is made the first time a registration
uses the device_id and is stored, so it survives restarts.

A legitimate iPhone sometimes registers again (it reconnects after a
change of address, say), which creates a new registration with the same
``device_id``. To tell that apart from a copy, the app keeps a random
installation key in its Keychain and sends ``install`` = HMAC(key, label)
in every signed request. The first proof seen is stored (as a SHA-256
digest) with the binding. A new registration that presents the same proof
takes the binding over; one that cannot is refused. A binding made before
any proof was seen (an older app) moves only when its registration has been
removed.

The statistic IDs Home Assistant stores use only the first eight letters
and digits of the ``device_id``. A ``device_id`` that would share another
bound device's statistic IDs is refused for the same reason.

This protects one household member's iPhone from another's. It does not,
and cannot, protect anything from a Home Assistant administrator, who can
read every inbox and statistic directly.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
import hashlib
import hmac
import re
from typing import Any

from .logic import statistic_id

CONFLICT = "identity_conflict"
_PROOF = re.compile(r"^[0-9a-f]{64}$")


def _digest(proof: Any) -> str | None:
    if not isinstance(proof, str) or not _PROOF.match(proof):
        return None
    return hashlib.sha256(proof.encode()).hexdigest()


def _prefix(device_id: str) -> str:
    return statistic_id(device_id, "x")


class Bindings:
    """``device_id`` -> the registration allowed to use it."""

    def __init__(self, devices: dict[str, dict[str, Any]] | None = None) -> None:
        self.devices: dict[str, dict[str, Any]] = {}
        for device_id, row in (devices or {}).items():
            if isinstance(device_id, str) and isinstance(row, dict) and isinstance(row.get("entry"), str):
                claim = row.get("claim")
                self.devices[device_id] = {"entry": row["entry"], "claim": claim if isinstance(claim, str) else None}
                if row.get("receipted") is True:
                    self.devices[device_id]["receipted"] = True

    def to_dict(self) -> dict[str, dict[str, Any]]:
        return {device_id: dict(row) for device_id, row in self.devices.items()}

    def bound_entry(self, device_id: str) -> str | None:
        row = self.devices.get(device_id)
        return row["entry"] if row else None

    def uses_receipts(self, device_id: str) -> bool:
        """True once this iPhone has sent history through the channel.

        From then on history sent the old way (a Mobile App event, which
        carries no timestamp and so could be replayed at any time) is refused.
        """
        return bool(self.devices.get(device_id, {}).get("receipted"))

    def mark_receipted(self, device_id: str) -> bool:
        row = self.devices.get(device_id)
        if row is None or row.get("receipted"):
            return False
        row["receipted"] = True
        return True

    def authorise(
        self,
        device_id: str,
        entry_id: str,
        proof: Any,
        *,
        alive: Callable[[str], bool],
        older_rival: bool,
    ) -> tuple[str | None, bool]:
        """Decide whether ``entry_id`` may act for ``device_id``.

        ``proof`` is the installation proof from the request (or None).
        ``alive(entry_id)`` says whether a registration still exists.
        ``older_rival`` is True when another, older, live registration
        claims the same ``device_id``.

        Returns ``(refusal, changed)``: ``refusal`` is None when allowed,
        otherwise the reason; ``changed`` says the bindings must be saved.
        """
        claim = _digest(proof)
        prefix = _prefix(device_id)
        for other in self.devices:
            if other != device_id and _prefix(other) == prefix:
                return CONFLICT, False

        row = self.devices.get(device_id)
        if row is None:
            if older_rival:
                return CONFLICT, False
            self.devices[device_id] = {"entry": entry_id, "claim": claim}
            return None, True

        if row["entry"] == entry_id:
            if claim is not None and row["claim"] is None:
                row["claim"] = claim
                return None, True
            return None, False

        # Bound to a different registration.
        if row["claim"] is not None:
            if claim is not None and hmac.compare_digest(row["claim"], claim):
                row["entry"] = entry_id  # the same installation registered again (the flag stays)
                return None, True
            return CONFLICT, False
        if not alive(row["entry"]):
            # Bound by an older app that never sent a proof, and that
            # registration is gone: the first to use it again takes it.
            self.devices[device_id] = {"entry": entry_id, "claim": claim}
            return None, True
        return CONFLICT, False


REPLAYED, STALE, BUSY = "replayed", "stale", "busy"


class ReplayGuard:
    """Remembers request signatures so a captured request cannot be sent again.

    The rule that keeps it both safe and bounded
    --------------------------------------------
    A request is only accepted while ``|now - sent| <= window`` (``verify``),
    where ``sent`` is its own signed timestamp. So a signature needs
    remembering until ``sent + window`` and no longer; after that the clock
    check refuses it anyway. Entries are dropped exactly then, never earlier
    and never to make room, so ordinary use cannot fill the memory: it holds
    at most the requests of the last ``2 * window`` seconds.

    Forgetting is made safe by a *floor*: the newest ``sent`` of anything
    forgotten. A request signed at or before the floor is refused as
    ``stale`` because it might be one that was forgotten. While the clock
    runs forwards the floor is always more than ``window`` in the past, so
    it never touches a request the clock check would accept. It only bites
    when the clock goes backwards, which is exactly when an expired entry
    could otherwise come back to life. A forward jump drops entries early
    (their requests are refused by the clock check meanwhile) and raises the
    floor with them, so jumping back again reopens nothing.

    If the saved memory is lost (corrupt file, missing file after use), the
    floor is set to ``now + window``: anything that could have been accepted
    before is refused, and a genuine app, which signs every retry afresh,
    gets through within ``window`` seconds.

    Capacity
    --------
    ``limit`` caps the whole memory and ``per_device`` each phone's share,
    so one phone flooding (it must hold its own key to do so) cannot lock
    the others out. When full, a request is refused as ``busy`` with the
    number of seconds until room is certain; nothing is ever evicted early.
    ``busy`` is temporary and says so; it is not an authentication failure.

    Only the first 32 hex digits (128 bits) of each signature are kept.
    """

    def __init__(self, window: float, limit: int = 20000, per_device: int = 5000) -> None:
        self._window = window
        self._limit = limit
        self._per_device = per_device
        self._seen: dict[str, tuple[float, str]] = {}
        self._counts: dict[str, int] = {}
        self.floor = float("-inf")
        self.stats: dict[str, Any] = {"peak": 0, REPLAYED: 0, STALE: 0, BUSY: 0, "forgotten": 0, "lost": 0}

    @staticmethod
    def _key(signature: str) -> str:
        return signature[:32].lower()

    def prune(self, now: float) -> None:
        cutoff = now - self._window
        expired = [key for key, (sent, _) in self._seen.items() if sent < cutoff]
        for key in expired:
            sent, device = self._seen.pop(key)
            self.floor = max(self.floor, sent)
            self._counts[device] -= 1
            if not self._counts[device]:
                del self._counts[device]
        self.stats["forgotten"] += len(expired)

    def check(self, signature: str, sent: float, now: float, device: str = "") -> str | None:
        """None when admitted (and remembered), otherwise why not.

        ``replayed``: this exact request was seen. ``stale``: signed at or
        before the floor, so it cannot be told apart from a forgotten one.
        ``busy``: no room until older entries expire (see ``retry_after``).
        """
        key = self._key(signature)
        if key in self._seen:
            self.stats[REPLAYED] += 1
            return REPLAYED
        if sent <= self.floor:
            self.stats[STALE] += 1
            return STALE
        self.prune(now)
        if len(self._seen) >= self._limit or self._counts.get(device, 0) >= self._per_device:
            self.stats[BUSY] += 1
            return BUSY
        self._seen[key] = (sent, device)
        self._counts[device] = self._counts.get(device, 0) + 1
        self.stats["peak"] = max(self.stats["peak"], len(self._seen))
        return None

    def first_time(self, signature: str, now: float, sent: float | None = None, device: str = "") -> bool:
        return self.check(signature, now if sent is None else sent, now, device) is None

    def retry_after(self, now: float, device: str = "", reason: str | None = None) -> int:
        """Seconds until a refused genuine app can expect to get through."""
        if reason == STALE:
            return max(1, int(self.floor - now) + 1)
        mine = [sent for sent, d in self._seen.values() if d == device] if self._counts.get(device, 0) >= self._per_device else []
        oldest = min(mine or [sent for sent, _ in self._seen.values()] or [now])
        return max(1, int(oldest + self._window - now) + 1)

    def diagnostics(self, now: float) -> dict[str, Any]:
        """Counts only: no signature, device ID or timestamp of a request."""
        return {
            "entries": len(self._seen), "devices": len(self._counts), "limit": self._limit,
            "per_device": self._per_device, "floor_ahead_s": max(0, round(self.floor - now)) if self.floor > now else 0,
            **self.stats,
        }

    def to_dict(self) -> dict[str, Any]:
        return {"v": 2, "floor": self.floor if self.floor != float("-inf") else None,
                "seen": {key: [sent, device] for key, (sent, device) in self._seen.items()}}

    @classmethod
    def from_dict(cls, data: Any, window: float, now: float, limit: int = 20000, per_device: int = 5000,
                  *, expected: bool = False, ahead: float | None = None) -> "ReplayGuard":
        """Load the saved memory.

        ``expected`` says the memory should exist (the channel has been used).
        Then anything missing or unreadable is treated as lost: the floor is
        raised to ``now + window`` rather than starting with an empty memory
        that would accept every request captured in the last few minutes.
        Version 1 files (0.5.0) are ``{"seen": {sig: stamp}}``.

        ``ahead``: how far in the future a request may be signed, when that is
        less than ``window`` (the history guard: six hours old, five minutes
        ahead). A lost memory then refuses only what was signed before
        ``now + ahead``, which is everything it could have held.
        """
        guard = cls(window, limit, per_device)
        lost_floor = now + (window if ahead is None else ahead)
        seen = data.get("seen") if isinstance(data, dict) else None
        if not isinstance(seen, dict):
            if expected or data is not None:
                guard.floor = lost_floor
                guard.stats["lost"] = 1
            return guard
        damaged = False
        for sig, value in seen.items():
            stamp, device = (value, "") if not isinstance(value, list) else (value[0] if value else None,
                                                                              value[1] if len(value) > 1 else "")
            if (not isinstance(sig, str) or isinstance(stamp, bool) or not isinstance(stamp, (int, float))
                    or not isinstance(device, str)):
                damaged = True
                continue
            key = cls._key(sig)
            guard._seen[key] = (float(stamp), device)
            guard._counts[device] = guard._counts.get(device, 0) + 1
        floor = data.get("floor")
        if isinstance(floor, (int, float)) and not isinstance(floor, bool):
            guard.floor = float(floor)
        if damaged:
            # Some entries could not be read: refuse whatever they might have been.
            guard.floor = max(guard.floor, lost_floor)
            guard.stats["lost"] = 1
        guard.prune(now)
        return guard

    def __len__(self) -> int:
        return len(self._seen)


async def admit(
    guard: ReplayGuard,
    save: Callable[[], Awaitable[None]],
    signature: str,
    sent: float,
    now: float,
    device: str,
    *,
    durable: bool,
) -> tuple[int, dict[str, Any]] | None:
    """Admit one authenticated request, or say why not as ``(status, answer)``.

    ``durable``: the request changes something, so its signature is on disk
    (``save``) before it is allowed to. If that cannot be done (disk full,
    read-only storage) the request is refused with ``storage_unavailable``;
    its signature stays remembered in memory, which only errs towards refusing.
    """
    refused = guard.check(signature, sent, now, device)
    if refused:
        retry = guard.retry_after(now, device, refused)
        return (503 if refused == BUSY else 409), {"error": refused, "retry_after": retry}
    if durable:
        try:
            await save()
        except OSError:
            return 503, {"error": "storage_unavailable", "retry_after": 30}
    return None
