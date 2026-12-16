"""The Ownwire channel: notifications to the phone, actions back, live values.

See ``channel_logic`` for the protocol. This module is the Home Assistant
side: it registers one signed webhook per Ownwire phone, keeps each
phone's inbox on disk, and provides the ``lifebridge.notify`` action.

Request types (all signed, all JSON):

``poll``     waits up to ``wait`` seconds for a notification or a change in a
             watched entity, and returns both.
``ack``      the phone confirms it received / showed notifications.
``action``   the phone asks for one of a notification's actions to be run.
``entities`` lists entities the app can offer to watch.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
import json
import logging
import re
import secrets
import time
from typing import Any

from aiohttp import web
import voluptuous as vol

from homeassistant.components import webhook
from homeassistant.config_entries import SIGNAL_CONFIG_ENTRY_CHANGED, ConfigEntry, ConfigEntryChange
from homeassistant.core import Context, HomeAssistant, ServiceCall, State, callback
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError, Unauthorized
from homeassistant.helpers import config_validation as cv, device_registry as dr, issue_registry as ir
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.event import async_track_state_change_event, async_track_time_interval
from homeassistant.helpers.service import async_register_admin_service
from homeassistant.helpers.storage import Store

from .channel_logic import (
    HISTORY_SKEW,
    MAX_SKEW,
    age_allowed,
    DELIVERED,
    DISPLAYED,
    Inbox,
    InvalidRequest,
    Phone,
    TargetError,
    match_phones,
    Notification,
    channel_id,
    channel_key,
    encryption_secret,
    home_proof,
    parse_notify,
    parse_watch,
    signing_key,
    test_notification,
    verify,
)
from .faults import fault
from .identity import CONFLICT, Bindings, ReplayGuard, admit
from .ledger import GROUP_MAX, HistoryLedger, ingest, ingest_group, prepare
from .logic import InvalidPayload
from .const import (
    DOMAIN,
    EVENT_NOTIFICATION_ACTION,
    EVENT_NOTIFICATION_STATUS,
    LIFEBRIDGE_APP_ID,
    SERVICE_NOTIFY,
)

_LOGGER = logging.getLogger(__name__)

# 2: requests carry an installation proof and history batches are signed (see identity.py).
# 4: history batches bound to their digest (409 batch_conflict), 503 busy / storage_unavailable
#    with Retry-After, 409 stale after a clock rollback or a lost replay memory.
PROTOCOL = 9  # 2: signed history and device binding; 3: history with receipts, durable replay memory; 5: sleep and workout history (0.7.0); 6: history in groups (0.8.0); 7: history groups signed up to six hours earlier, up to GROUP_MAX batches (0.9.0); 8: history for wrist temperature, daylight, sound, walking steadiness, AFib burden and State of Mind (0.10.0); 9: Mobile App encryption, channel key from its secret (0.11.0)
MAX_BODY = 4 * 1024 * 1024  # a history group carries up to GROUP_MAX batches; the phone keeps each under 3.5 MB
MAX_WAIT = 25
_STOP_WAIT = 60  # seconds an unload waits for a history request in progress
_DECODE_INLINE = 64 * 1024  # bodies this size or larger are decoded in a worker thread
STORAGE_KEY = f"{DOMAIN}.inbox"
BINDINGS_KEY = f"{DOMAIN}.devices"
REPLAY_KEY = f"{DOMAIN}.replay"
HISTORY_REPLAY_KEY = f"{DOMAIN}.replay_history"
RECEIPTS_KEY = f"{DOMAIN}.receipts"
ENCRYPTING_KEY = f"{DOMAIN}.encrypting"
# Requests that only read. A replay of one changes nothing, so their
# signatures may be written to disk a moment later; every other request's
# signature is on disk before it has any effect.
READ_ONLY = frozenset({"poll", "hello", "entities"})
_BATCH = re.compile(r"^[A-Za-z0-9-]{8,64}$")
# Entity kinds the app may list and watch. Deliberately excludes cameras,
# device trackers and persons' locations.
LISTABLE = frozenset({
    "sensor", "binary_sensor", "light", "switch", "lock", "cover", "climate", "fan",
    "alarm_control_panel", "input_boolean", "input_number", "input_select", "weather", "sun",
})

SERVICE_RELEASE = "release_device"
RELEASE_SCHEMA = vol.Schema({vol.Required("device_id"): cv.string})

NOTIFY_SCHEMA = vol.Schema({
    vol.Required("message"): cv.string,
    vol.Optional("title"): cv.string,
    vol.Optional("device"): vol.Any(cv.string, [cv.string]),
    vol.Optional("tag"): cv.string,
    vol.Optional("urgent"): cv.boolean,
    vol.Optional("valid_for"): vol.Coerce(float),
    vol.Optional("actions"): list,
})


def _state(state: State) -> dict[str, Any]:
    return {
        "entity_id": state.entity_id,
        "state": state.state,
        "name": state.name,
        "unit": state.attributes.get("unit_of_measurement"),
        "device_class": state.attributes.get("device_class"),
        "changed": state.last_changed.timestamp(),
        "updated": state.last_updated.timestamp(),
    }


def _json(payload: dict[str, Any], status: int = 200) -> web.Response:
    return web.json_response({"v": PROTOCOL, "now": time.time(), **payload}, status=status)


def _registration(entry: ConfigEntry) -> str:
    """Which registration a request comes from: its config entry *and* its webhook.

    From Home Assistant 2026.12, an app that registers again with the same
    device ID updates the existing Mobile App entry in place (same entry ID,
    new webhook, possibly another user). Binding a device to the entry alone
    would let any registration that copied the device ID inherit its
    identity; with the webhook in the key, a takeover is a new registration
    and must present the installation's proof (0.10.1).
    """
    return f"{entry.entry_id}/{channel_id(entry.data['webhook_id'])[:16]}"


def _running(hass: HomeAssistant) -> ChannelManager:
    """The loaded entry's channel; the actions exist even while the integration is not loaded."""
    for entry in hass.config_entries.async_loaded_entries(DOMAIN):
        if isinstance(getattr(entry, "runtime_data", None), ChannelManager):
            return entry.runtime_data
    raise ServiceValidationError("Ownwire is not loaded")


@callback
def async_setup_services(hass: HomeAssistant) -> None:
    """``lifebridge.notify`` for automations; ``lifebridge.release_device`` for administrators only."""

    async def notify(call: ServiceCall) -> None:
        await _running(hass)._async_notify(call)

    async def release(call: ServiceCall) -> None:
        await _running(hass)._async_release(call)

    hass.services.async_register(DOMAIN, SERVICE_NOTIFY, notify, schema=NOTIFY_SCHEMA)
    async_register_admin_service(hass, DOMAIN, SERVICE_RELEASE, release, schema=RELEASE_SCHEMA)


class ChannelManager:
    """Owns the inboxes and the per-phone webhooks."""

    def __init__(self, hass: HomeAssistant) -> None:
        self._hass = hass
        self._store: Store[dict[str, Any]] = Store(hass, 1, STORAGE_KEY)
        self._binding_store: Store[dict[str, Any]] = Store(hass, 1, BINDINGS_KEY)
        self.bindings = Bindings()
        self._replay = ReplayGuard(MAX_SKEW)
        self._replay_store: Store[dict[str, Any]] = Store(hass, 1, REPLAY_KEY)
        # History groups may be signed up to six hours before they arrive, so
        # they have their own memory of that length (see HISTORY_SKEW).
        self._history_replay = ReplayGuard(HISTORY_SKEW)
        self._history_replay_store: Store[dict[str, Any]] = Store(hass, 1, HISTORY_REPLAY_KEY)
        self.receipts = HistoryLedger()
        self._receipt_store: Store[dict[str, Any]] = Store(hass, 1, RECEIPTS_KEY)
        # Registrations whose encryption this integration switched on and whose
        # phone has not yet signed with the new key: a lost reply may be asked for again.
        self._encrypting: set[str] = set()
        self._encrypting_store: Store[dict[str, Any]] = Store(hass, 1, ENCRYPTING_KEY)
        self._importing: set[str] = set()
        self._idle = asyncio.Event()  # set while no history request is in progress
        self._idle.set()
        self._issues: set[str] = set()
        # Set by the integration: validates and writes history (see __init__.py).
        self.importer: Any = None
        self._inboxes: dict[str, Inbox] = {}
        # webhook channel id -> mobile_app config entry id
        self._channels: dict[str, str] = {}
        self._wakers: dict[str, set[asyncio.Event]] = {}
        self._unsubscribe: list[Any] = []

    # --- lifecycle ---

    async def async_start(self) -> None:
        stored = await self._store.async_load() or {}
        self._inboxes = {device: Inbox.from_stored(data) for device, data in stored.items()}
        self.bindings = Bindings(await self._binding_store.async_load() or {})
        # Once a phone has used the channel (0.3.0 onwards bind it on first
        # use) its requests may have been accepted, by this version or by one
        # before 0.5 that kept the memory only in RAM. If the saved memory is
        # missing or Home Assistant set it aside as corrupt, nothing it held is
        # trusted to be forgotten (ReplayGuard.from_dict); phones wait at most
        # five minutes. Not on a first install: phones registered before the
        # integration was added have never had a request accepted by it.
        self._replay = ReplayGuard.from_dict(await self._replay_store.async_load(), MAX_SKEW, time.time(),
                                             expected=bool(self.bindings.devices))
        if self._replay.stats["lost"]:
            _LOGGER.warning("Ownwire's replay memory was missing or damaged; requests signed before now are refused "
                            "for the next %d seconds, then phones carry on by themselves", MAX_SKEW)
        # New in 0.9.0, so missing is expected once: nothing could have been accepted against it before.
        stored_history = await self._history_replay_store.async_load()
        self._history_replay = ReplayGuard.from_dict(stored_history, HISTORY_SKEW, time.time(), ahead=MAX_SKEW,
                                                     expected=stored_history is not None)
        if self._history_replay.stats["lost"]:
            _LOGGER.warning("Ownwire's history replay memory was damaged; history signed before now is refused "
                            "for the next %d seconds, then phones carry on by themselves", MAX_SKEW)
        self.receipts = HistoryLedger.from_dict(await self._receipt_store.async_load(), time.time())
        stored_encrypting = await self._encrypting_store.async_load() or {}
        self._encrypting = {item for item in stored_encrypting.get("pending", []) if isinstance(item, str)}
        self._sync_channels()
        # Expiry is otherwise only noticed when a phone asks; sweep so that
        # automations hear about an undelivered notification in good time.
        self._unsubscribe.append(async_track_time_interval(self._hass, self._sweep, timedelta(minutes=1)))
        self._unsubscribe.append(
            async_dispatcher_connect(self._hass, SIGNAL_CONFIG_ENTRY_CHANGED, self._entry_changed)
        )

    async def async_stop(self) -> None:
        for unsubscribe in self._unsubscribe:
            unsubscribe()
        self._unsubscribe.clear()
        for channel in list(self._channels):
            webhook.async_unregister(self._hass, channel)
        self._channels.clear()
        # A history request already under way finishes and saves its receipts first, so
        # a reload's new manager never loads a ledger this one is about to overwrite (0.10.1).
        if self._importing:
            try:
                async with asyncio.timeout(_STOP_WAIT):
                    await self._idle.wait()
            except TimeoutError:
                _LOGGER.warning("Stopped Ownwire while a history import was still running; the iPhone will send it again")
        await self._store.async_save(self._snapshot())
        await self._binding_store.async_save(self.bindings.to_dict())
        await self._replay_store.async_save(self._replay.to_dict())
        await self._history_replay_store.async_save(self._history_replay.to_dict())
        await self._receipt_store.async_save(self.receipts.to_dict())

    # --- identity (see identity.py) ---

    def authorise(self, entry: ConfigEntry, proof: Any, *, unsigned: bool = False) -> str | None:
        """None if this registration may act for its device_id, else the refusal reason."""
        device_id = entry.data["device_id"]
        if unsigned:
            # Unsigned history from an older app is accepted only until that
            # iPhone has proved its installation once; then it must sign.
            row = self.bindings.devices.get(device_id)
            if row is not None and row["claim"] is not None:
                _LOGGER.warning("Ignored an unsigned Ownwire history batch from %s, which signs its history",
                                entry.data.get("device_name"))
                return CONFLICT
        created = getattr(entry, "created_at", None)
        older_rival = any(
            other.entry_id != entry.entry_id
            and other.data.get("device_id") == device_id
            and created is not None
            and getattr(other, "created_at", created) < created
            for other in self._phones()
        )
        registration = _registration(entry)
        row = self.bindings.devices.get(device_id)
        migrated = False
        if row is not None and row["entry"] == entry.entry_id:
            # Bound by 0.10.0 or earlier, to the entry alone: from now on to the entry and its webhook.
            row["entry"] = registration
            migrated = True
        refusal, changed = self.bindings.authorise(
            device_id, registration, proof, alive=self._alive, older_rival=older_rival,
        )
        if changed or migrated:
            self._binding_store.async_delay_save(self.bindings.to_dict, 1)
        issue = f"identity_conflict_{''.join(c for c in device_id if c.isalnum())[:32]}"
        if refusal:
            _LOGGER.warning(
                "Refused an Ownwire request from a second registration claiming the device ID of %s",
                entry.data.get("device_name"),
            )
            # Tell the administrator, who is the one person who can sort it out.
            ir.async_create_issue(
                self._hass, DOMAIN, issue, is_fixable=False, is_persistent=False,
                severity=ir.IssueSeverity.WARNING, translation_key="identity_conflict",
                translation_placeholders={"device": str(entry.data.get("device_name") or "an iPhone"), "device_id": device_id},
            )
            self._issues.add(issue)
        elif issue in self._issues:
            ir.async_delete_issue(self._hass, DOMAIN, issue)
            self._issues.discard(issue)
        return refusal

    def _outdated_issue(self, device_id: str) -> str:
        return f"app_outdated_{''.join(c for c in device_id if c.isalnum())[:32]}"

    def note_outdated_app(self, entry: ConfigEntry) -> None:
        """An iPhone sent history the pre-receipt way: its app is too old to be told what happened to it."""
        issue = self._outdated_issue(entry.data["device_id"])
        if issue in self._issues:
            return
        ir.async_create_issue(
            self._hass, DOMAIN, issue, is_fixable=False, is_persistent=False,
            severity=ir.IssueSeverity.WARNING, translation_key="app_outdated",
            translation_placeholders={"device": str(entry.data.get("device_name") or "an iPhone")},
        )
        self._issues.add(issue)

    async def _async_release(self, call: ServiceCall) -> None:
        """Forget which registration and installation a device ID belongs to.

        For the administrator, when a genuine iPhone is refused because
        another registration claimed its identity first (for example it was
        on an app version that could not yet prove its installation). The
        next registration to use the device ID claims it. Administrators
        only: it is exactly the decision the binding otherwise prevents.
        """
        user = await self._hass.auth.async_get_user(call.context.user_id) if call.context.user_id else None
        if call.context.user_id is not None and (user is None or not user.is_admin):
            raise Unauthorized(context=call.context)
        device_id = call.data["device_id"]
        if self.bindings.devices.pop(device_id, None) is None:
            raise ServiceValidationError(f"No Ownwire iPhone is bound to device ID {device_id}")
        await self._binding_store.async_save(self.bindings.to_dict())
        issue = f"identity_conflict_{''.join(c for c in device_id if c.isalnum())[:32]}"
        ir.async_delete_issue(self._hass, DOMAIN, issue)
        self._issues.discard(issue)
        _LOGGER.warning("An administrator released the Ownwire device ID of %s", device_id)

    def _snapshot(self) -> dict[str, Any]:
        return {device: inbox.to_dict() for device, inbox in self._inboxes.items()}

    def _alive(self, registration: str) -> bool:
        """Whether a bound registration still exists: its entry, with the same webhook (see ``_registration``)."""
        entry_id, _, channel = registration.partition("/")
        entry = self._hass.config_entries.async_get_entry(entry_id)
        if entry is None:
            return False
        hook = entry.data.get("webhook_id")
        return not channel or (isinstance(hook, str) and channel_id(hook)[:16] == channel)

    def _bound_entry_id(self, device_id: str) -> str | None:
        bound = self.bindings.bound_entry(device_id)
        return bound.partition("/")[0] if bound else None

    def _entry_for(self, device_id: str) -> ConfigEntry | None:
        bound = self._bound_entry_id(device_id)
        phones = [e for e in self._phones() if e.data.get("device_id") == device_id]
        return next((e for e in phones if e.entry_id == bound), phones[0] if phones else None)

    def _lost(self, device_id: str, notifications: list[Notification], status: str) -> None:
        """Tell automations (and the log) that notifications never reached the phone."""
        entry = self._entry_for(device_id)
        if entry is None or not notifications:
            return
        for notification in notifications:
            self._status(entry, notification, status)
        _LOGGER.warning(
            "%d Ownwire notification(s) for %s were not delivered (%s)",
            len(notifications), entry.data.get("device_name"), status,
        )

    @callback
    def _sweep(self, _now: Any = None) -> None:
        now = time.time()
        devices = {entry.data.get("device_id") for entry in self._phones()}
        for device_id, inbox in list(self._inboxes.items()):
            if expired := inbox.expire(now):
                self._lost(device_id, expired, "expired_undelivered")
                self._save()
            if device_id not in devices and not inbox.has_live():
                del self._inboxes[device_id]
                self._save()

    def _save(self) -> None:
        self._store.async_delay_save(self._snapshot, 1)

    def _phones(self) -> list[ConfigEntry]:
        return [
            entry for entry in self._hass.config_entries.async_entries("mobile_app")
            if entry.data.get("app_id") == LIFEBRIDGE_APP_ID and entry.data.get("webhook_id")
        ]

    @callback
    def _entry_changed(self, change: ConfigEntryChange, entry: ConfigEntry) -> None:
        if entry.domain == "mobile_app":
            self._sync_channels()

    @callback
    def _sync_channels(self) -> None:
        """Keep exactly one channel webhook per connected Ownwire phone."""
        wanted = {channel_id(entry.data["webhook_id"]): entry.entry_id for entry in self._phones()}
        for channel in set(self._channels) - set(wanted):
            webhook.async_unregister(self._hass, channel)
            del self._channels[channel]
        for channel, entry_id in wanted.items():
            if channel not in self._channels:
                webhook.async_register(
                    self._hass, DOMAIN, "Ownwire channel", channel, self._async_handle,
                    allowed_methods=("POST",),
                )
                self._channels[channel] = entry_id
        # A phone whose registration disappears may be in the middle of
        # registering again (Home Assistant removes the old registration
        # before adding the new one) or recovering from a copy that replaced
        # it. Its waiting notifications are kept until they expire as usual;
        # an inbox with nothing live left is dropped (here or at the next sweep).
        devices = {entry.data.get("device_id") for entry in self._phones()}
        for device in set(self._inboxes) - devices:
            if not self._inboxes[device].has_live():
                del self._inboxes[device]
                self._save()

    # --- the lifebridge.notify action ---

    def _resolve(self, wanted: Any) -> list[ConfigEntry]:
        """The phones a ``device:`` target names (see ``match_phones``)."""
        registry = dr.async_get(self._hass)
        entries = {entry.entry_id: entry for entry in self._phones()}
        phones = []
        for entry in entries.values():
            devices = dr.async_entries_for_config_entry(registry, entry.entry_id)
            device = devices[0] if devices else None
            names = (
                (device.name_by_user or "") if device else "",
                (device.name or "") if device else "",
                str(entry.data.get("device_name", "")),
                entry.title or "",
            )
            phones.append(Phone(entry.entry_id, str(entry.data.get("device_id", "")),
                                device.id if device else None, names))
        try:
            return [entries[p.entry_id] for p in match_phones(wanted, phones)]
        except TargetError as err:
            raise ServiceValidationError(str(err)) from err

    async def _async_notify(self, call: ServiceCall) -> None:
        now = time.time()
        targets = self._resolve(call.data.get("device"))
        if not targets:
            raise ServiceValidationError("No Ownwire iPhone is connected")
        chosen: dict[str, ConfigEntry] = {}
        for entry in targets:
            # The inbox belongs to the device ID, and only the installation
            # bound to it can read it. So a notification for an iPhone whose
            # registration a copy replaced still waits for that iPhone; the
            # copy never sees it. One inbox per device ID, however many
            # registrations claim it.
            device_id = entry.data["device_id"]
            if self._bound_entry_id(device_id) == entry.entry_id or device_id not in chosen:
                chosen[device_id] = entry
        if not chosen:
            raise ServiceValidationError("No Ownwire iPhone is connected")
        for entry in chosen.values():
            try:
                notification = parse_notify(dict(call.data), now)
            except InvalidRequest as err:
                raise ServiceValidationError(f"Notification not accepted: {err}") from err
            device_id = entry.data["device_id"]
            dropped = self._inboxes.setdefault(device_id, Inbox()).add(notification)
            self._lost(device_id, dropped, "dropped_inbox_full")
            self._wake(device_id)
            self._status(entry, notification, "queued")
        # Written at once, not after a delay: a notification accepted from an
        # automation must survive Home Assistant stopping a moment later.
        await self._store.async_save(self._snapshot())

    def _wake(self, device_id: str) -> None:
        for waker in self._wakers.get(device_id, ()):
            waker.set()

    def _status(self, entry: ConfigEntry, notification: Notification, status: str) -> None:
        # Carries no title or message: only what happened to which notification.
        self._hass.bus.async_fire(EVENT_NOTIFICATION_STATUS, {
            "device_id": entry.data["device_id"], "device_name": entry.data.get("device_name"),
            "notification_id": notification.id, "tag": notification.tag, "status": status,
        })

    # --- Mobile App encryption (protocol 9) ---

    async def _save_encrypting(self) -> None:
        await self._encrypting_store.async_save({"pending": sorted(self._encrypting)})

    async def _encrypt(self, entry: ConfigEntry) -> web.Response:
        """Switch on Mobile App encryption for this phone's registration and give the phone its secret.

        What Mobile App's own ``enable_encryption`` command does, through the
        signed channel, so that a lost reply can be asked for again (until the
        phone first signs with the secret's key) instead of leaving a phone whose
        webhook now refuses it. Home Assistant then refuses unencrypted webhook
        calls for this registration, so its webhook ID alone is no longer enough.
        """
        registration = _registration(entry)
        secret = encryption_secret(entry.data)
        if secret is not None and registration in self._encrypting:
            return _json({"secret": secret})
        if entry.data.get("supports_encryption"):
            return _json({"error": "already_encrypted"}, 409)
        secret = secrets.token_hex(32)
        # Remembered before Home Assistant is told, so a reply lost at any point can be repeated.
        self._encrypting.add(registration)
        await self._save_encrypting()
        self._hass.config_entries.async_update_entry(entry, data={
            **entry.data, "supports_encryption": True, "secret": secret, "no_legacy_encryption": True,
        })
        _LOGGER.info("Switched on Mobile App encryption for %s", entry.data.get("device_name"))
        return _json({"secret": secret})

    # --- the signed webhook ---

    async def _async_handle(self, hass: HomeAssistant, channel: str, request: web.Request) -> web.Response:
        entry = hass.config_entries.async_get_entry(self._channels.get(channel, ""))
        if entry is None:
            return _json({"error": "unknown_channel"}, 404)
        if (request.content_length or 0) > MAX_BODY:
            return _json({"error": "too_large"}, 413)
        body = await request.read()
        if len(body) > MAX_BODY:
            return _json({"error": "too_large"}, 413)
        stamp, signature = request.headers.get("X-LifeBridge-Timestamp"), request.headers.get("X-LifeBridge-Signature")
        problem = verify(channel_key(entry.data), stamp, body, signature, time.time(), window=HISTORY_SKEW)
        # Signed with the webhook's key although encryption is on: only a phone repeating an
        # encrypt request whose reply it lost, and only until it first signs with the new key.
        old_key = False
        if problem == "bad_signature" and _registration(entry) in self._encrypting:
            old_key = verify(signing_key(entry.data["webhook_id"]), stamp, body, signature,
                             time.time(), window=HISTORY_SKEW) is None
            if old_key:
                problem = None
        if problem:
            # "clock" tells a genuine app why it is being refused; it is only
            # reported once the signature itself has been checked.
            return _json({"error": problem}, 401)
        try:
            # A history group may be 4 MB: decode it in a worker thread, not on the event loop.
            data = json.loads(body) if len(body) < _DECODE_INLINE else await hass.async_add_executor_job(json.loads, body)
            if not isinstance(data, dict):
                raise InvalidRequest("not_an_object")
            kind = data.get("type")
            if old_key and kind != "encrypt":
                return _json({"error": "bad_signature"}, 401)
            now = time.time()
            if not age_allowed(kind, float(request.headers["X-LifeBridge-Timestamp"]), now):
                return _json({"error": "clock"}, 401)  # signature already checked
            guard, store = ((self._history_replay, self._history_replay_store) if kind == "history_group"
                            else (self._replay, self._replay_store))
            refused = await admit(
                guard, lambda: store.async_save(guard.to_dict()),
                request.headers["X-LifeBridge-Signature"], float(request.headers["X-LifeBridge-Timestamp"]),
                now, channel[:16], durable=kind not in READ_ONLY,
            )
            if refused:
                # replayed: this exact request was seen (final). stale: signed
                # before a clock rollback or a lost replay memory; busy: no room
                # yet; storage_unavailable: cannot be made durable. A freshly
                # signed retry gets through the last three.
                status, answer = refused
                if answer["error"] == "storage_unavailable":
                    _LOGGER.error("Ownwire could not save its replay memory; refusing changes until it can")
                response = _json(answer, status)
                response.headers["Retry-After"] = str(answer["retry_after"])
                return response
            if kind in READ_ONLY:
                # A replay of a read changes nothing, so it may reach disk a moment later.
                self._replay_store.async_delay_save(self._replay.to_dict, 2)
            if kind not in ("hello", "entities") and (refusal := self.authorise(entry, data.get("install"))):
                return _json({"error": refusal}, 403)
            if not old_key and _registration(entry) in self._encrypting and encryption_secret(entry.data):
                # The phone signed with the secret's key, so it has the secret: never hand it out again.
                self._encrypting.discard(_registration(entry))
                await self._save_encrypting()
            if kind == "encrypt":
                return await self._encrypt(entry)
            if kind == "poll":
                return await self._poll(entry, data)
            if kind == "ack":
                return self._ack(entry, data)
            if kind == "action":
                return await self._action(entry, data)
            if kind == "history":
                return await self._history(entry, data)
            if kind == "history_group":
                return await self._history_group(entry, data)
            if kind == "entities":
                return self._entities(data)
            if kind == "hello":
                return _json({"proof": home_proof(channel_key(entry.data), data.get("nonce"))})
            if kind == "test":
                device_id = entry.data["device_id"]
                notification = test_notification(time.time())
                dropped = self._inboxes.setdefault(device_id, Inbox()).add(notification)
                self._lost(device_id, dropped, "dropped_inbox_full")
                self._wake(device_id)
                self._status(entry, notification, "queued")
                self._save()
                return _json({"ok": True, "id": notification.id})
            raise InvalidRequest("unknown_type")
        except (InvalidRequest, json.JSONDecodeError) as err:
            reason = str(err) if isinstance(err, InvalidRequest) else "not_json"
            return _json({"error": reason}, 400)

    async def _history(self, entry: ConfigEntry, data: dict[str, Any]) -> web.Response:
        """Import one history batch and say exactly what happened to it.

        See ``ledger.py``. 200 is a receipt: the rows are committed and were
        read back. 422 means they never will be as sent; 409 ``batch_conflict``
        that this batch ID was used for different content. Anything else
        means "not yet": the phone keeps the batch and sends it again.
        """
        batch = data.get("batch")
        if not isinstance(batch, str) or not _BATCH.match(batch):
            raise InvalidRequest("batch_invalid")
        device_id = entry.data["device_id"]
        payload = data.get("data")
        if not isinstance(payload, dict):
            raise InvalidRequest("data_invalid")
        if self.importer is None:
            return _json({"error": "unavailable", "batch": batch}, 503)
        key = f"{device_id}/{batch}"
        if key in self._importing:
            return _json({"error": "in_progress", "batch": batch}, 409)
        self._importing.add(key)
        self._idle.clear()
        try:
            # Filed under the registration that signed the request, never a device it names.
            status, answer = await ingest(
                self.receipts, lambda: self._receipt_store.async_save(self.receipts.to_dict()), self.importer,
                device_id, batch, payload, time.time(), InvalidPayload, fault,
            )
        except Exception:  # noqa: BLE001 - reported to the phone, which keeps the batch and retries
            _LOGGER.exception("Could not import an Ownwire history batch")
            return _json({"error": "import_failed", "batch": batch}, 500)
        finally:
            self._importing.discard(key)
            if not self._importing:
                self._idle.set()
        if status == 422:
            # The reason is logged and returned; the rows (health data) never are.
            _LOGGER.warning("Refused an Ownwire history batch from %s: %s", entry.data.get("device_name"),
                            answer.get("detail"))
        elif status == 409:
            _LOGGER.warning("Refused an Ownwire history batch from %s: its ID was used for other content",
                            entry.data.get("device_name"))
        elif status == 500:
            # Imported, but the read-back did not match: no receipt; the phone retries.
            _LOGGER.warning("An Ownwire history batch from %s did not read back as sent; not confirmed (%s)",
                            entry.data.get("device_name"), answer.get("error"))
        if status == 200 and (issue := self._outdated_issue(device_id)) in self._issues:
            ir.async_delete_issue(self._hass, DOMAIN, issue)  # updated: its history is confirmed now
            self._issues.discard(issue)
        if status == 200 and not answer.get("repeat") and self.bindings.mark_receipted(device_id):
            await self._binding_store.async_save(self.bindings.to_dict())
        return _json(answer, status)

    async def _history_group(self, entry: ConfigEntry, data: dict[str, Any]) -> web.Response:
        """Several history batches in one request (protocol 6); one answer per batch, as ``_history`` gives.

        One signed request, one replay record and two ledger saves for the
        group, instead of each of those per batch.
        """
        batches = data.get("batches")
        if not isinstance(batches, list) or not 1 <= len(batches) <= GROUP_MAX:
            raise InvalidRequest("batches_invalid")
        items: list[tuple[str, dict[str, Any]]] = []
        for item in batches:
            batch = item.get("batch") if isinstance(item, dict) else None
            payload = item.get("data") if isinstance(item, dict) else None
            if not isinstance(batch, str) or not _BATCH.match(batch):
                raise InvalidRequest("batch_invalid")
            if not isinstance(payload, dict):
                raise InvalidRequest("data_invalid")
            items.append((batch, payload))
        if len({batch for batch, _ in items}) != len(items):
            raise InvalidRequest("batch_repeated")
        device_id = entry.data["device_id"]
        if self.importer is None:
            return _json({"ok": True, "results": [{"status": 503, "error": "unavailable", "batch": b} for b, _ in items]})
        keys = [f"{device_id}/{batch}" for batch, _ in items]
        if any(key in self._importing for key in keys):
            return _json({"ok": True, "results": [{"status": 409, "error": "in_progress", "batch": b} for b, _ in items]})
        self._importing.update(keys)
        self._idle.clear()
        try:
            # Digests and validation of up to GROUP_MAX batches: CPU work, done in a worker thread.
            prepared = await self._hass.async_add_executor_job(
                prepare, items, device_id, self.importer.parse, InvalidPayload)
            # Filed under the registration that signed the request, never a device it names.
            results = await ingest_group(
                self.receipts, lambda: self._receipt_store.async_save(self.receipts.to_dict()), self.importer,
                device_id, items, time.time(), InvalidPayload, prepared,
            )
        finally:
            self._importing.difference_update(keys)
            if not self._importing:
                self._idle.set()
        statuses = [status for status, _ in results]
        if (refused := statuses.count(422)):
            _LOGGER.warning("Refused %d Ownwire history batches from %s for their content",
                            refused, entry.data.get("device_name"))
        if (unverified := sum(1 for _, a in results if a.get("error") == "unverified")):
            _LOGGER.warning("%d Ownwire history batches from %s did not read back as sent; not confirmed",
                            unverified, entry.data.get("device_name"))
        if 200 in statuses:
            if (issue := self._outdated_issue(device_id)) in self._issues:
                ir.async_delete_issue(self._hass, DOMAIN, issue)
                self._issues.discard(issue)
            if any(s == 200 and not a.get("repeat") for s, a in results) and self.bindings.mark_receipted(device_id):
                await self._binding_store.async_save(self.bindings.to_dict())
        return _json({"ok": True, "results": [{"status": status, **answer} for status, answer in results]})

    def diagnostics(self) -> dict[str, Any]:
        """Counts only, for Home Assistant's "Download diagnostics": no health data, IDs or signatures."""
        return {"protocol": PROTOCOL, "replay": self._replay.diagnostics(time.time()),
                "history_replay": self._history_replay.diagnostics(time.time()),
                "history": self.receipts.diagnostics(), "phones": len(self._phones()),
                "inbox_waiting": sum(inbox.depth() for inbox in self._inboxes.values()),
                "inbox_stored": sum(len(inbox.items) for inbox in self._inboxes.values())}

    def _changed(self, watch: list[str], known: dict[str, Any]) -> list[dict[str, Any]]:
        """Watched entities whose value the phone does not have yet."""
        result = []
        for entity_id in watch:
            state = self._hass.states.get(entity_id)
            if state is None:
                if known.get(entity_id) != 0:
                    result.append({"entity_id": entity_id, "state": None, "updated": 0})
                continue
            if known.get(entity_id) != state.last_updated.timestamp():
                result.append(_state(state))
        return result

    async def _poll(self, entry: ConfigEntry, data: dict[str, Any]) -> web.Response:
        device_id = entry.data["device_id"]
        inbox = self._inboxes.setdefault(device_id, Inbox())
        watch = [e for e in parse_watch(data.get("watch")) if e.split(".", 1)[0] in LISTABLE]
        known = data.get("known") if isinstance(data.get("known"), dict) else {}
        wait = data.get("wait", 0)
        if isinstance(wait, bool) or not isinstance(wait, (int, float)):
            raise InvalidRequest("wait_invalid")
        wait = max(0.0, min(float(wait), MAX_WAIT))

        def answer() -> tuple[list[Notification], list[dict[str, Any]]]:
            if expired := inbox.expire(time.time()):
                self._lost(device_id, expired, "expired_undelivered")
                self._save()
            return inbox.pending(time.time()), self._changed(watch, known)

        pending, states = answer()
        if not pending and not states and wait > 0:
            waker = asyncio.Event()
            self._wakers.setdefault(device_id, set()).add(waker)
            @callback
            def wake(_event: Any) -> None:
                # A callback, so Home Assistant runs it on the event loop: asyncio.Event is not
                # thread-safe, and a plain lambda would be run in a worker thread (fixed in 0.10.1).
                waker.set()

            stop = async_track_state_change_event(self._hass, watch, wake) if watch else None
            try:
                async with asyncio.timeout(wait):
                    await waker.wait()
            except TimeoutError:
                pass
            finally:
                self._wakers[device_id].discard(waker)
                if stop:
                    stop()
            pending, states = answer()
        return _json({"notifications": [n.public() for n in pending], "states": states, "lost": dict(inbox.lost)})

    def _ack(self, entry: ConfigEntry, data: dict[str, Any]) -> web.Response:
        ids = data.get("ids")
        if not isinstance(ids, list) or len(ids) > 200 or not all(isinstance(i, str) for i in ids):
            raise InvalidRequest("ids_invalid")
        status = data.get("status")
        if status not in (DELIVERED, DISPLAYED):
            raise InvalidRequest("status_invalid")
        inbox = self._inboxes.setdefault(entry.data["device_id"], Inbox())
        for notification in inbox.ack(ids, status, time.time()):
            self._status(entry, notification, status)
        self._save()
        return _json({"ok": True})

    async def _action(self, entry: ConfigEntry, data: dict[str, Any]) -> web.Response:
        notification_id, action_id = data.get("notification_id"), data.get("action_id")
        if not isinstance(notification_id, str) or not isinstance(action_id, str):
            raise InvalidRequest("action_invalid")
        inbox = self._inboxes.setdefault(entry.data["device_id"], Inbox())
        now = time.time()
        found = inbox.find(notification_id)
        before = (found.status, found.status_at) if found else None
        notification, action, verdict = inbox.claim_action(notification_id, action_id, now)
        if verdict == "already":
            # A retry of a request whose answer was lost: report the stored outcome.
            return _json({"ok": notification.action_outcome == "done", "outcome": notification.action_outcome,
                          "repeat": True, "performed_at": notification.status_at, "states": []})
        # The claim is on disk before the service runs: after a crash in
        # between, the retry is answered "already" instead of running it twice
        # (0.5.0 saved it a second later, after the service had run).
        try:
            await self._store.async_save(self._snapshot())
        except OSError:
            assert before is not None
            (notification.status, notification.status_at), notification.action_id, notification.action_outcome = before, None, None
            return _json({"error": "storage_unavailable", "retry_after": 30}, 503)

        outcome, states = "done", []
        context = Context(user_id=entry.data.get("user_id"))
        if action.service:
            service = action.service
            try:
                # Runs as the person who connected the phone, so Home
                # Assistant's own permission checks apply to them.
                await self._hass.services.async_call(
                    service["domain"], service["service"], dict(service["data"]),
                    blocking=True, context=context, target=dict(service["target"]) or None,
                )
            except (HomeAssistantError, vol.Invalid, ValueError) as err:
                _LOGGER.warning("Ownwire action %s could not be completed: %s", action_id, type(err).__name__)
                outcome = "failed"
            else:
                targets = service["target"].get("entity_id") or service["data"].get("entity_id") or []
                targets = [targets] if isinstance(targets, str) else list(targets)
                await asyncio.sleep(0.3)  # let the entity report its new state
                states = [_state(s) for e in targets[:8] if isinstance(e, str) and (s := self._hass.states.get(e))]
        notification.action_outcome = outcome
        self._save()
        self._hass.bus.async_fire(EVENT_NOTIFICATION_ACTION, {
            "device_id": entry.data["device_id"], "device_name": entry.data.get("device_name"),
            "notification_id": notification.id, "tag": notification.tag,
            "action": action_id, "outcome": outcome,
        }, context=context)
        self._status(entry, notification, "actioned")
        return _json({"ok": outcome == "done", "outcome": outcome, "repeat": False,
                      "performed_at": now, "states": states})

    def _entities(self, data: dict[str, Any]) -> web.Response:
        query = data.get("query")
        query = query.casefold()[:60] if isinstance(query, str) else ""
        found = []
        for state in self._hass.states.async_all():
            if state.domain not in LISTABLE:
                continue
            if query and query not in state.name.casefold() and query not in state.entity_id:
                continue
            found.append(_state(state))
        found.sort(key=lambda s: (s["name"] or "").casefold())
        return _json({"entities": found[:300], "truncated": len(found) > 300})
