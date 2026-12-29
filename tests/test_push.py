"""Tests for live updates."""

from __future__ import annotations

import asyncio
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
from custom_components.terra_kaffe.push import TerraKaffePushListener

from .test_integration import DEVICE, TWIN_URL, calls, setup_entry

URL = "wss://tk.webpubsub.azure.com/client/hubs/h?access_token=SECRET"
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

    def __init__(self, *types):
        self._types = types

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def __aiter__(self):
        for kind in self._types:
            yield SimpleNamespace(type=kind)


async def run_listener(connect_results, cycles):
    """Run the loop for some reconnect cycles; return listener, calls, delays."""
    results = iter(connect_results)

    def ws_connect(url, **kwargs):
        assert url == URL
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
    assert diagnostics["live_updates"] == {"connected": False, "messages": 0}
    assert await hass.config_entries.async_unload(entry.entry_id)
