"""Pure logic for the Ownwire channel: signing, the notification inbox, validation.

Nothing here imports Home Assistant, so it is tested on its own.

The channel is how Home Assistant talks *to* the Ownwire app without a
vendor cloud and without the app holding an access token:

* The app and Home Assistant already share the Mobile App webhook ID. Both
  sides derive the channel ID from it with SHA-256, one-way.
* The signing key comes from Mobile App's encryption secret once encryption is
  on (protocol 9, ``channel_key``). The webhook ID is in the URL of every
  request, so on a plain-HTTP address anyone watching the network sees it; the
  secret crosses the network once and is never in a URL. Registrations without
  encryption (Ownwire 1.0.5 and earlier) still derive the key from the webhook ID.
* Every request is signed with HMAC-SHA256 over a timestamp and the body.
* Notifications wait in a per-device inbox until the app collects them, so
  nothing is lost while the phone is asleep or away.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import hmac
import re
from typing import Any
import uuid

CHANNEL_PREFIX = b"lifebridge-channel-v1:"
KEY_PREFIX = b"lifebridge-key-v1:"
KEY_V2_PREFIX = b"lifebridge-key-v2:"
_SECRET = re.compile(r"^[0-9a-f]{64}$")

MAX_SKEW = 300  # seconds a request's timestamp may differ from our clock
# A history group may be this old (protocol 7): the phone hands it to iOS's
# background uploader, which can hold it back, and its signature is fixed when
# queued. History is repeatable and has its own replay memory of this length.
HISTORY_SKEW = 6 * 3600
MAX_TITLE = 120
MAX_MESSAGE = 1000
MAX_ACTIONS = 4
MAX_ACTION_TITLE = 40
MAX_INBOX = 200
DEFAULT_TTL = 24 * 3600
MAX_TTL = 7 * 24 * 3600

QUEUED, DELIVERED, DISPLAYED, ACTIONED, EXPIRED = "queued", "delivered", "displayed", "actioned", "expired"
_ACK_ORDER = {QUEUED: 0, DELIVERED: 1, DISPLAYED: 2, ACTIONED: 3, EXPIRED: 3}
_SLUG = re.compile(r"^[a-z0-9_]{1,40}$")
_ENTITY = re.compile(r"^[a-z0-9_]+\.[a-z0-9_]+$")


class InvalidRequest(ValueError):
    """Raised with a short machine-readable reason. Never contains user content."""


# --- Identity and signing -------------------------------------------------


def channel_id(webhook_id: str) -> str:
    return hashlib.sha256(CHANNEL_PREFIX + webhook_id.encode()).hexdigest()


def signing_key(webhook_id: str) -> bytes:
    return hashlib.sha256(KEY_PREFIX + webhook_id.encode()).digest()


def encryption_secret(registration: Any) -> str | None:
    """Mobile App's encryption secret for this registration, if encryption is on and the secret is well formed."""
    if not hasattr(registration, "get") or registration.get("supports_encryption") is not True:
        return None
    secret = registration.get("secret")
    return secret if isinstance(secret, str) and _SECRET.match(secret) else None


def channel_key(registration: Any) -> bytes:
    """The channel's signing key for a Mobile App registration's data (the one rule, shared with the app)."""
    secret = encryption_secret(registration)
    if secret is not None:
        return hashlib.sha256(KEY_V2_PREFIX + secret.encode()).digest()
    return signing_key(registration["webhook_id"])


_NONCE = re.compile(r"^[0-9a-f]{32,64}$")


def home_proof(key: bytes, nonce: Any) -> str:
    """Prove to the phone that this is its own Home Assistant.

    The phone sends a fresh random nonce; only a server holding the shared
    key can answer. The phone uses this before trusting an unencrypted
    address with its credential on a network it cannot otherwise identify.
    """
    if not isinstance(nonce, str) or not _NONCE.match(nonce):
        raise InvalidRequest("nonce_invalid")
    return hmac.new(key, b"lifebridge-home-v1:" + nonce.encode(), hashlib.sha256).hexdigest()


def sign(key: bytes, timestamp: str, body: bytes) -> str:
    return hmac.new(key, timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()


def verify(key: bytes, timestamp: str | None, body: bytes, signature: str | None, now: float,
           window: float = MAX_SKEW) -> str | None:
    """Return None when the request is authentic, otherwise the reason it is not.

    ``window`` is how old a request may be; it is never more than ``MAX_SKEW``
    ahead. Pass ``HISTORY_SKEW`` and check ``age_allowed`` once the kind is known.
    """
    if not timestamp or not signature:
        return "unsigned"
    try:
        sent = float(timestamp)
    except ValueError:
        return "unsigned"
    if not hmac.compare_digest(sign(key, timestamp, body), signature.lower()):
        return "bad_signature"
    # Checked after the signature so an attacker learns nothing about our clock.
    if not -MAX_SKEW <= now - sent <= window:
        return "clock"
    return None


def age_allowed(kind: Any, sent: float, now: float) -> bool:
    """Whether a request of this kind may have been signed at ``sent``."""
    return -MAX_SKEW <= now - sent <= (HISTORY_SKEW if kind == "history_group" else MAX_SKEW)


# --- Notifications --------------------------------------------------------


@dataclass
class Action:
    id: str
    title: str
    destructive: bool = False
    # Optional service call Home Assistant runs when the action is chosen.
    # It is stored here and never sent to the phone: the phone can only say
    # "run action X of notification Y", not choose what runs.
    service: dict[str, Any] | None = None

    def public(self) -> dict[str, Any]:
        return {"id": self.id, "title": self.title, "destructive": self.destructive}


@dataclass
class Notification:
    id: str
    title: str
    message: str
    created: float
    expires: float
    tag: str | None = None
    urgent: bool = False
    actions: list[Action] = field(default_factory=list)
    status: str = QUEUED
    status_at: float = 0.0
    action_id: str | None = None
    action_outcome: str | None = None

    def public(self) -> dict[str, Any]:
        """What the phone is given."""
        return {
            "id": self.id,
            "title": self.title,
            "message": self.message,
            "created": self.created,
            "expires": self.expires,
            "tag": self.tag,
            "urgent": self.urgent,
            "actions": [action.public() for action in self.actions],
        }

    def to_dict(self) -> dict[str, Any]:
        data = self.public()
        data["actions"] = [{**a.public(), "service": a.service} for a in self.actions]
        data.update(status=self.status, status_at=self.status_at, action_id=self.action_id,
                    action_outcome=self.action_outcome)
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Notification:
        return cls(
            id=data["id"], title=data["title"], message=data["message"], created=data["created"],
            expires=data["expires"], tag=data.get("tag"), urgent=bool(data.get("urgent")),
            actions=[Action(a["id"], a["title"], bool(a.get("destructive")), a.get("service"))
                     for a in data.get("actions", [])],
            status=data.get("status", QUEUED), status_at=data.get("status_at", 0.0),
            action_id=data.get("action_id"), action_outcome=data.get("action_outcome"),
        )


def _text(value: Any, name: str, limit: int, *, required: bool) -> str:
    if value is None and not required:
        return ""
    if not isinstance(value, str) or (required and not value.strip()):
        raise InvalidRequest(f"{name}_missing")
    value = value.strip()
    if len(value) > limit:
        raise InvalidRequest(f"{name}_too_long")
    return value


def parse_service(value: Any) -> dict[str, Any] | None:
    """Validate the optional service call attached to an action."""
    if value is None:
        return None
    if not isinstance(value, dict):
        raise InvalidRequest("service_invalid")
    name = value.get("action") or value.get("service")
    if not isinstance(name, str) or not _ENTITY.match(name):
        raise InvalidRequest("service_invalid")
    data = {} if value.get("data") is None else value["data"]
    target = {} if value.get("target") is None else value["target"]
    if not isinstance(data, dict) or not isinstance(target, dict):
        raise InvalidRequest("service_invalid")
    domain, service = name.split(".", 1)
    return {"domain": domain, "service": service, "data": data, "target": target}


def parse_notify(data: dict[str, Any], now: float) -> Notification:
    """Validate a ``lifebridge.notify`` call and build the notification."""
    message = _text(data.get("message"), "message", MAX_MESSAGE, required=True)
    title = _text(data.get("title"), "title", MAX_TITLE, required=False)
    tag = data.get("tag")
    if tag is not None and (not isinstance(tag, str) or not _SLUG.match(tag)):
        raise InvalidRequest("tag_invalid")
    ttl = data.get("valid_for", DEFAULT_TTL)
    if isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or not 30 <= ttl <= MAX_TTL:
        raise InvalidRequest("valid_for_invalid")

    raw_actions = data.get("actions") or []
    if not isinstance(raw_actions, list) or len(raw_actions) > MAX_ACTIONS:
        raise InvalidRequest("actions_invalid")
    actions: list[Action] = []
    for raw in raw_actions:
        if not isinstance(raw, dict):
            raise InvalidRequest("actions_invalid")
        action_id = raw.get("id")
        if not isinstance(action_id, str) or not _SLUG.match(action_id) or any(a.id == action_id for a in actions):
            raise InvalidRequest("action_id_invalid")
        actions.append(Action(
            id=action_id,
            title=_text(raw.get("title"), "action_title", MAX_ACTION_TITLE, required=True),
            destructive=bool(raw.get("destructive", False)),
            service=parse_service(raw.get("perform")),
        ))
    return Notification(
        id=uuid.uuid4().hex, title=title, message=message, created=now, expires=now + ttl,
        tag=tag, urgent=bool(data.get("urgent", False)), actions=actions, status_at=now,
    )


class Inbox:
    """Notifications for one device, oldest first.

    A notification can leave the inbox without the phone ever receiving it
    in exactly two ways: it expires while still queued, or the inbox is
    full of undelivered notifications and the oldest is pushed out. Neither
    is silent: both are counted in ``lost`` (running totals that only ever
    grow), which the phone is told on every poll so it can say so.
    Replacement by a newer notification with the same tag is not a loss:
    it is what the sender asked for.
    """

    def __init__(self, items: list[Notification] | None = None, lost: dict[str, int] | None = None) -> None:
        self.items: list[Notification] = items or []
        self.lost: dict[str, int] = {"expired": 0, "overflow": 0, **(lost or {})}

    def add(self, notification: Notification) -> list[Notification]:
        """Add a notification. Returns any undelivered ones pushed out to make room."""
        if notification.tag:
            # A newer notification with the same tag replaces one the phone
            # has not yet acted on (for example a door that opened, then closed).
            self.items = [n for n in self.items if n.tag != notification.tag or n.status == ACTIONED]
        self.items.append(notification)
        dropped: list[Notification] = []
        while len(self.items) > MAX_INBOX:
            # Finished business goes first; an undelivered notification is
            # only pushed out when everything in the inbox is undelivered.
            victim = next((n for n in self.items if n.status != QUEUED), self.items[0])
            self.items.remove(victim)
            if victim.status == QUEUED:
                self.lost["overflow"] += 1
                dropped.append(victim)
        return dropped

    def expire(self, now: float) -> list[Notification]:
        """Expire what is past its time. Returns those that expired undelivered."""
        undelivered: list[Notification] = []
        for item in self.items:
            if item.status in (QUEUED, DELIVERED, DISPLAYED) and item.expires <= now:
                if item.status == QUEUED:
                    self.lost["expired"] += 1
                    undelivered.append(item)
                item.status, item.status_at = EXPIRED, now
        return undelivered

    def pending(self, now: float) -> list[Notification]:
        """Notifications the phone has not yet confirmed receiving."""
        self.expire(now)
        return [n for n in self.items if n.status == QUEUED]

    def has_live(self) -> bool:
        """True while anything could still be collected or answered."""
        return any(n.status in (QUEUED, DELIVERED, DISPLAYED) for n in self.items)

    def depth(self) -> int:
        """How many notifications are waiting for the phone."""
        return sum(1 for n in self.items if n.status == QUEUED)

    def find(self, notification_id: str) -> Notification | None:
        return next((n for n in self.items if n.id == notification_id), None)

    def ack(self, ids: list[str], status: str, now: float) -> list[Notification]:
        """Move notifications forward to ``status``. Never moves one backwards."""
        if status not in (DELIVERED, DISPLAYED):
            raise InvalidRequest("status_invalid")
        moved = []
        for notification_id in ids:
            item = self.find(notification_id)
            if item and _ACK_ORDER[status] > _ACK_ORDER[item.status]:
                item.status, item.status_at = status, now
                moved.append(item)
        return moved

    def claim_action(self, notification_id: str, action_id: str, now: float) -> tuple[Notification, Action | None, str]:
        """Decide whether an action may run.

        Returns the notification, the action to run (or None), and one of
        ``run``, ``already`` (this action was already performed: a retry),
        or raises :class:`InvalidRequest`.
        """
        item = self.find(notification_id)
        if item is None:
            raise InvalidRequest("unknown_notification")
        if item.status == ACTIONED:
            if item.action_id == action_id:
                return item, None, "already"
            raise InvalidRequest("already_actioned")
        self.expire(now)
        if item.status == EXPIRED:
            raise InvalidRequest("expired")
        action = next((a for a in item.actions if a.id == action_id), None)
        if action is None:
            raise InvalidRequest("unknown_action")
        # Claimed before the service runs, so a second request arriving in
        # the meantime cannot run it twice.
        item.status, item.status_at, item.action_id, item.action_outcome = ACTIONED, now, action_id, "running"
        return item, action, "run"

    def to_dict(self) -> dict[str, Any]:
        return {"items": [n.to_dict() for n in self.items], "lost": dict(self.lost)}

    @classmethod
    def from_stored(cls, data: Any) -> Inbox:
        """Load from storage. Version 0.2.0 stored a bare list of notifications."""
        if isinstance(data, list):
            return cls([Notification.from_dict(d) for d in data])
        return cls([Notification.from_dict(d) for d in data.get("items", [])], data.get("lost"))


def test_notification(now: float) -> Notification:
    """The notification sent when the person taps "Send Test Notification" in the app."""
    return Notification(
        id=uuid.uuid4().hex, title="Test from Home Assistant",
        message="Notifications are working. Tap Confirm to check that buttons reach Home Assistant.",
        created=now, expires=now + 600, tag="lifebridge_test",
        actions=[Action(id="confirm", title="Confirm")], status_at=now,
    )


def parse_watch(value: Any, limit: int = 24) -> list[str]:
    """Entity IDs the app wants live values for."""
    if value is None:
        return []
    if not isinstance(value, list) or len(value) > limit or not all(isinstance(v, str) and _ENTITY.match(v) for v in value):
        raise InvalidRequest("watch_invalid")
    return list(dict.fromkeys(value))


@dataclass(frozen=True)
class Phone:
    """What a ``device:`` target can be matched against for one connected iPhone."""

    entry_id: str
    device_id: str
    registry_id: str | None
    names: tuple[str, ...]


_QUOTES = str.maketrans({"‘": "'", "’": "'", "ʼ": "'", "“": '"', "”": '"'})


def _comparable(name: str) -> str:
    """A name as people mean it: case, curly quotes (iOS types them) and spacing ignored."""
    return " ".join(name.translate(_QUOTES).casefold().split())


class TargetError(ValueError):
    """A ``device:`` target that names no phone, or more than one."""


def match_phones(wanted: Any, phones: list[Phone]) -> list[Phone]:
    """Resolve the ``device:`` field of ``lifebridge.notify`` to phones.

    No target means every connected iPhone. Otherwise each target must
    name exactly one: a Home Assistant device ID (what the device picker
    gives), Ownwire's device ID, or a name, matched without regard to
    case against the name shown in Home Assistant (including one the
    owner gave it) and the name the phone registered with.

    A name shared by several phones is refused rather than sent to all of
    them. Since iOS 16 every iPhone reports its name as just "iPhone", so
    in a household "iPhone" can mean anyone's phone, and a notification
    meant for one person must not reach everybody.
    """
    if wanted is None or wanted == [] or wanted == "":
        return list(phones)
    targets = [wanted] if isinstance(wanted, str) else list(wanted)
    result: list[Phone] = []
    for target in targets:
        target = str(target).strip()
        exact = [p for p in phones if target in (p.registry_id, p.device_id)]
        if exact:
            match = exact
        else:
            folded = _comparable(target)
            match = [p for p in phones if any(folded == _comparable(n) for n in p.names if n)]
        if not match:
            raise TargetError(f"No Ownwire iPhone called '{target}' is connected")
        if len(match) > 1:
            raise TargetError(
                f"'{target}' matches {len(match)} iPhones. Choose the device from the list, "
                "or give each iPhone its own name in Settings → Devices & Services → Mobile App"
            )
        if match[0] not in result:
            result.append(match[0])
    return result
