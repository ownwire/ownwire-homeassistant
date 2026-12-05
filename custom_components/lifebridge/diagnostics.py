"""Home Assistant's "Download diagnostics" for Ownwire: counts only."""

from __future__ import annotations

from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant

from .const import DOMAIN


async def async_get_config_entry_diagnostics(hass: HomeAssistant, entry: ConfigEntry) -> dict[str, Any]:
    channel = hass.data.get(DOMAIN)
    return channel.diagnostics() if channel is not None else {"running": False}
