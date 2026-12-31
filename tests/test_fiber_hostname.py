"""Exercise the saved-entry upgrade and fresh pairing through Home Assistant."""

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest
from aiohttp import ClientSession, web
from homeassistant.config_entries import ConfigEntryState, SOURCE_USER
from homeassistant.const import EVENT_HOMEASSISTANT_FINAL_WRITE
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.robotmind_fiber import bridge

DOMAIN = "robotmind_fiber"
BRIDGE_PATH = "/integrations/homeassistant/bridge"
PUBLIC_URL = "https://api.recuriant.com"
LEGACY_URL = "https://fiber-api.robotmind.io"
PAIRING = {"connection_id": "saved-connection", "secret": "fixture-secret"}

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures("enable_custom_integrations")]


@pytest.fixture
def hass_config_dir(tmp_path):
    (tmp_path / "custom_components").symlink_to(
        Path(__file__).resolve().parents[1] / "custom_components", target_is_directory=True
    )
    return str(tmp_path)


@pytest.fixture
async def fiber_socket(aiohttp_server, monkeypatch, socket_enabled):
    messages = asyncio.Queue()

    async def handle_socket(request):
        socket = web.WebSocketResponse()
        await socket.prepare(request)
        message = await socket.receive_json()
        await messages.put((socket, message))
        if message["type"] == "pair":
            await socket.send_json({"type": "paired", **PAIRING})
        else:
            await socket.send_json({"type": "authenticated"})
            async for message in socket:
                await messages.put((socket, message.json()))
        return socket

    app = web.Application()
    app.router.add_get(BRIDGE_PATH, handle_socket)
    server = await aiohttp_server(app)
    targets = []
    async with ClientSession() as session:
        def connect(url, *, heartbeat):
            targets.append((url, heartbeat))
            return session.ws_connect(server.make_url(BRIDGE_PATH), heartbeat=heartbeat)

        monkeypatch.setattr(bridge, "async_get_clientsession", lambda _: SimpleNamespace(ws_connect=connect))
        yield targets, messages


@pytest.mark.parametrize(
    ("stored_url", "expected_url"),
    [
        (LEGACY_URL, PUBLIC_URL),
        ("https://FIBER-API.ROBOTMIND.IO:443/", PUBLIC_URL),
        ("https://fiber-api.robotmind.io:8443", "https://fiber-api.robotmind.io:8443"),
        ("http://fiber.test:8123", "http://fiber.test:8123"),
        (PUBLIC_URL, PUBLIC_URL),
    ],
)
async def test_saved_entry_migration(hass, hass_storage, fiber_socket, stored_url, expected_url):
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="My Fiber bridge",
        version=1,
        minor_version=1,
        unique_id=PAIRING["connection_id"],
        data={"fiber_url": stored_url, **PAIRING},
        options={"fixture_option": "original"},
    )
    entry.add_to_hass(hass)
    receipt = {"fired": "fixture_command"}
    bridge_store_key = f"{DOMAIN}.{PAIRING['connection_id']}"
    hass_storage[bridge_store_key] = {"version": 1, "data": {"retained": receipt}}
    replayed_events = []
    hass.bus.async_listen("fixture_command", replayed_events.append)

    assert await hass.config_entries.async_setup(entry.entry_id)
    targets, messages = fiber_socket
    socket, hello = await asyncio.wait_for(messages.get(), timeout=5)
    assert hello == {"type": "auth", **PAIRING}
    assert targets == [(f"{expected_url.replace('http', 'ws', 1)}{BRIDGE_PATH}", 20)]

    await socket.send_json({
        "type": "command", "id": "retained", "command": "fire_event",
        "payload": {"event_type": "fixture_command"},
    })
    _, response = await asyncio.wait_for(messages.get(), timeout=5)
    assert response == {"type": "result", "id": "retained", "result": receipt}

    service_calls = []
    hass.services.async_register("fixture", "targeted", service_calls.append)
    await socket.send_json({
        "type": "command", "id": "new", "command": "call_service",
        "payload": {
            "domain": "fixture", "service": "targeted", "data": {"fixture": True},
            "target": {"entity_id": ["switch.fixture"], "area_id": None, "unknown": "ignored"},
        },
    })
    _, response = await asyncio.wait_for(messages.get(), timeout=5)
    assert response == {"type": "result", "id": "new", "result": {"called": "fixture.targeted"}}
    [call] = service_calls
    assert call.data == {"fixture": True, "entity_id": ["switch.fixture"]}

    await hass.services.async_call(DOMAIN, "emit", {"event_type": "fixture_out"}, blocking=True)
    _, emitted = await asyncio.wait_for(messages.get(), timeout=5)
    assert emitted["event_type"] == "event"
    assert emitted["data"]["event_type"] == "fixture_out"

    assert await hass.config_entries.async_unload(entry.entry_id)
    hass.bus.async_fire(EVENT_HOMEASSISTANT_FINAL_WRITE)
    await hass.async_block_till_done()
    assert not replayed_events
    [stored] = hass_storage["core.config_entries"]["data"]["entries"]
    assert stored["entry_id"] == entry.entry_id
    assert stored["unique_id"] == PAIRING["connection_id"]
    assert stored["title"] == "My Fiber bridge"
    assert (stored["version"], stored["minor_version"]) == (1, 2)
    assert stored["options"] == {"fixture_option": "original"}
    assert stored["data"] == {"fiber_url": expected_url, **PAIRING}

    assert await hass.config_entries.async_setup(entry.entry_id)
    _, reconnected = await asyncio.wait_for(messages.get(), timeout=5)
    assert reconnected == hello
    assert targets == [targets[0], targets[0]]
    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.parametrize("explicit_url", [None, LEGACY_URL])
async def test_fresh_pairing_uses_public_url(hass, fiber_socket, explicit_url):
    form = await hass.config_entries.flow.async_init(DOMAIN, context={"source": SOURCE_USER})
    user_input = form["data_schema"]({"pairing_code": "fixture-code"})
    assert user_input["fiber_url"] == PUBLIC_URL
    if explicit_url is not None:
        user_input["fiber_url"] = explicit_url
    result = await hass.config_entries.flow.async_configure(form["flow_id"], user_input)

    entry = result["result"]
    assert entry.state is ConfigEntryState.LOADED
    assert (entry.version, entry.minor_version) == (1, 2)
    assert entry.unique_id == PAIRING["connection_id"]
    assert entry.data == {"fiber_url": PUBLIC_URL, **PAIRING}
    targets, messages = fiber_socket
    _, pair = await asyncio.wait_for(messages.get(), timeout=5)
    _, auth = await asyncio.wait_for(messages.get(), timeout=5)
    assert pair == {"type": "pair", "code": "fixture-code"}
    assert auth == {"type": "auth", **PAIRING}
    assert targets == [(f"wss://api.recuriant.com{BRIDGE_PATH}", 20)] * 2
    assert await hass.config_entries.async_unload(entry.entry_id)
