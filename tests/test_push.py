"""Tests for live updates."""

from __future__ import annotations

import asyncio
import base64
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from aiohttp import ClientConnectionError, WSMsgType

from custom_components.terra_kaffe import push as push_module
from custom_components.terra_kaffe.api import (
    TerraKaffeAPI,
    TerraKaffeAPIError,
    find_push_url,
)
from custom_components.terra_kaffe.diagnostics import (
    async_get_config_entry_diagnostics,
)
from custom_components.terra_kaffe.push import SUBPROTOCOL, TerraKaffePushListener, token_roles

from .test_integration import DEVICE, TWIN_URL, calls, setup_entry


def make_url(claims):
    payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode()
    token = f"head.{payload.rstrip('=')}.SECRET"
    return f"wss://tk.webpubsub.azure.com/client/hubs/h?access_token={token}"


URL = make_url({"role": ["webpubsub.joinLeaveGroup.dev.1", "webpubsub.other"]})
REAL_RUN = TerraKaffePushListener.run


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ({"url": URL}, URL),
        ({"ok": True, "data": {"items": [1, None, URL]}}, URL),
        (URL, URL),
        ({"url": URL.replace("wss", "ws", 1)}, None),
        ({"url": "wss://evil.example/x.webpubsub.azure.com"}, None),
        ({"url": "wss://webpubsub.azure.com.evil.example/"}, None),
        ({"url": "wss://[bad"}, None),
        ({}, None),
        (None, None),
    ],
)
def test_only_trusted_push_urls(body, expected):
    assert find_push_url(body) == expected


async def test_missing_push_url_is_an_api_error():
    api = TerraKaffeAPI(None)
    with (
        patch.object(api, "_request", AsyncMock(return_value={"url": "nope"})),
        pytest.raises(TerraKaffeAPIError),
    ):
        await api.async_get_push_url(DEVICE)


class FakeSocket:
    """A websocket that delivers the given messages and then closes."""

    close_code = 1000
    protocol = SUBPROTOCOL

    def __init__(self, *types):
        self._types = types
        self.sent = []

    async def send_json(self, body):
        self.sent.append(body)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def __aiter__(self):
        for kind in self._types:
            data = "not json"
            if isinstance(kind, dict):
                kind, data = WSMsgType.TEXT, json.dumps(kind)
            yield SimpleNamespace(type=kind, data=data)


async def run_listener(connect_results, cycles):
    """Run the loop for some reconnect cycles; return listener, calls, delays."""
    results = iter(connect_results)

    def ws_connect(url, **kwargs):
        assert url == URL
        assert kwargs["protocols"] == ("json.webpubsub.azure.v1",)
        result = next(results)
        if isinstance(result, Exception):
            raise result
        return result

    api = SimpleNamespace(async_get_push_url=AsyncMock(return_value=URL))
    on_change = AsyncMock()
    listener = TerraKaffePushListener(
        SimpleNamespace(ws_connect=ws_connect), api, DEVICE, on_change
    )
    delays = []

    async def fake_sleep(delay):
        delays.append(delay)
        if len(delays) == cycles:
            raise asyncio.CancelledError

    with (
        patch.object(push_module.asyncio, "sleep", fake_sleep),
        pytest.raises(asyncio.CancelledError),
    ):
        await REAL_RUN(listener)
    return listener, on_change, delays


async def test_messages_trigger_a_refresh():
    socket = FakeSocket(WSMsgType.TEXT, WSMsgType.PONG, WSMsgType.BINARY)
    listener, on_change, _ = await run_listener([socket], 1)
    assert listener.messages == 2
    assert on_change.await_count == 3  # once on connect, once per data message
    assert listener.connected is False


async def test_joins_granted_groups_and_ignores_housekeeping():
    socket = FakeSocket(
        {"type": "system", "event": "connected"},
        {"type": "ack", "ackId": 1, "success": True},
        {"type": "message", "from": "group", "data": {}},
    )
    listener, on_change, _ = await run_listener([socket], 1)
    assert socket.sent == [{"type": "joinGroup", "group": "dev.1", "ackId": 1}]
    assert listener.messages == 1
    assert on_change.await_count == 2
    assert listener.groups == 1
    assert listener.role_kinds == ["webpubsub.joinLeaveGroup", "webpubsub.other"]


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (make_url({"role": "webpubsub.sendToGroup"}), ["webpubsub.sendToGroup"]),
        (make_url({"role": 5}), []),
        (make_url({}), []),
        (make_url([]), []),
        ("wss://x.webpubsub.azure.com/?access_token=opaque", []),
        ("wss://x.webpubsub.azure.com/", []),
    ],
)
def test_token_roles_tolerates_anything(url, expected):
    assert token_roles(url) == expected


async def test_backoff_and_no_url_in_logs(caplog):
    caplog.set_level("DEBUG")
    _, _, delays = await run_listener([ClientConnectionError(URL)] * 9, 9)
    assert delays == [5, 10, 20, 40, 80, 160, 320, 600, 600]
    assert "Live updates unavailable: ClientConnectionError" in caplog.text
    assert "SECRET" not in caplog.text


async def test_backoff_resets_after_a_healthy_connection():
    with patch.object(push_module, "HEALTHY_AFTER", 0):
        _, _, delays = await run_listener([FakeSocket()] * 3, 3)
    assert delays == [5, 5, 5]


async def test_push_starts_with_the_entry_and_refreshes(hass, aioclient_mock, no_push):
    entry = await setup_entry(hass, aioclient_mock)
    no_push.assert_awaited_once()
    before = len(calls(aioclient_mock, "GET", TWIN_URL))
    await entry.runtime_data.push._on_change()
    await hass.async_block_till_done()
    assert len(calls(aioclient_mock, "GET", TWIN_URL)) == before + 1
    diagnostics = await async_get_config_entry_diagnostics(hass, entry)
    assert diagnostics["live_updates"] == {
        "connected": False,
        "messages": 0,
        "groups": 0,
        "role_kinds": [],
    }
    assert await hass.config_entries.async_unload(entry.entry_id)
