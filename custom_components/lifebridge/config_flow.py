"""Config flow for Ownwire. There are no options: adding it turns it on."""

from __future__ import annotations

from typing import Any

from homeassistant.config_entries import ConfigFlow, ConfigFlowResult

from .const import DOMAIN


class LifeBridgeConfigFlow(ConfigFlow, domain=DOMAIN):
    """Handle the one-step Ownwire config flow."""

    VERSION = 1

    async def async_step_user(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Confirm and create the single entry."""
        if user_input is not None:
            return self.async_create_entry(title="Ownwire", data={})
        return self.async_show_form(step_id="user")
