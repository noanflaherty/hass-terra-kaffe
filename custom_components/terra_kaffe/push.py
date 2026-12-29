"""Live updates for Terra Kaffe.

The cloud hands out a short-lived Azure Web PubSub URL that announces twin
changes. The message format is undocumented, so a message is only used as a
signal to read the twin again. Regular polling carries on underneath, so a
broken or missing push channel costs speed, not correctness.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable

from aiohttp import ClientError, ClientSession, WSMsgType

from .api import TerraKaffeAPI, TerraKaffeAPIError
from .const import LOGGER

HEARTBEAT = 30  # seconds
RETRY_MIN = 5  # seconds
RETRY_MAX = 600  # seconds
# A connection that lasted this long was healthy: retry quickly after it.
HEALTHY_AFTER = 60  # seconds


class TerraKaffePushListener:
    """Keeps a push connection open and calls ``on_change`` on every message."""

    def __init__(
        self,
        session: ClientSession,
        api: TerraKaffeAPI,
        device_id: str,
        on_change: Callable[[], Awaitable[None]],
    ) -> None:
        """Initialize the listener."""
        self._session = session
        self._api = api
        self._device_id = device_id
        self._on_change = on_change
        self.connected = False
        self.messages = 0

    async def run(self) -> None:
        """Listen until cancelled, reconnecting with backoff."""
        delay = RETRY_MIN
        while True:
            started = time.monotonic()
            try:
                await self._listen_once()
            except (TerraKaffeAPIError, ClientError, TimeoutError) as err:
                # Only the type: the error text can contain the URL, and the
                # URL contains an access token.
                LOGGER.debug("Live updates unavailable: %s", type(err).__name__)
            if time.monotonic() - started >= HEALTHY_AFTER:
                delay = RETRY_MIN
            await asyncio.sleep(delay)
            delay = min(delay * 2, RETRY_MAX)

    async def _listen_once(self) -> None:
        url = await self._api.async_get_push_url(self._device_id)
        async with self._session.ws_connect(url, heartbeat=HEARTBEAT) as ws:
            LOGGER.debug("Live updates connected")
            self.connected = True
            try:
                # Catch up on anything that changed while disconnected.
                await self._on_change()
                async for msg in ws:
                    if msg.type in (WSMsgType.TEXT, WSMsgType.BINARY):
                        self.messages += 1
                        await self._on_change()
            finally:
                self.connected = False
                LOGGER.debug("Live updates disconnected (code %s)", ws.close_code)
