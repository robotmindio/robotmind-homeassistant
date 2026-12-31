"""RobotMind Fiber Home Assistant integration."""

from __future__ import annotations

from urllib.parse import urlsplit

import voluptuous as vol
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, ServiceCall
from homeassistant.helpers import config_validation as cv

from .bridge import Bridge
from .const import (
    CONF_FIBER_URL,
    DATA_BRIDGES,
    DEFAULT_FIBER_URL,
    DOMAIN,
    HOSTNAME_ENTRY_MINOR_VERSION,
    SERVICE_EMIT,
)


def canonical_fiber_url(url: str) -> str:
    """Use the current URL for the former public Fiber API origin."""
    try:
        parts = urlsplit(url)
    except ValueError:
        return url
    if (
        parts.scheme == "https"
        and parts.netloc.lower() in {"fiber-api.robotmind.io", "fiber-api.robotmind.io:443"}
        and parts.path in ("", "/")
        and not parts.query
        and not parts.fragment
    ):
        return DEFAULT_FIBER_URL
    return url


async def async_setup_entry(hass: HomeAssistant, entry) -> bool:
    bridge = Bridge(hass, dict(entry.data))
    bridges = hass.data.setdefault(DATA_BRIDGES, {})
    bridges[entry.entry_id] = bridge
    await bridge.async_start()
    if not hass.services.has_service(DOMAIN, SERVICE_EMIT):
        async def emit(call: ServiceCall) -> None:
            for active in hass.data[DATA_BRIDGES].values():
                await active.emit(call.data["event_type"], dict(call.data.get("data", {})), call.context.id)
        hass.services.async_register(
            DOMAIN,
            SERVICE_EMIT,
            emit,
            schema=vol.Schema({vol.Required("event_type"): cv.string, vol.Optional("data", default={}): dict}),
        )
    return True


async def async_unload_entry(hass: HomeAssistant, entry) -> bool:
    bridge = hass.data[DATA_BRIDGES].pop(entry.entry_id)
    await bridge.async_stop()
    if not hass.data[DATA_BRIDGES]:
        hass.services.async_remove(DOMAIN, SERVICE_EMIT)
    return True


async def async_migrate_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Move stored public URLs while retaining the existing pairing and entry."""
    if entry.version != 1:
        return False
    if entry.minor_version < HOSTNAME_ENTRY_MINOR_VERSION:
        hass.config_entries.async_update_entry(
            entry,
            data={**entry.data, CONF_FIBER_URL: canonical_fiber_url(entry.data[CONF_FIBER_URL])},
            minor_version=HOSTNAME_ENTRY_MINOR_VERSION,
        )
    return True
