"""Live updates for Terra Kaffe.

The cloud hands out a short-lived Azure Web PubSub URL that announces twin
changes. The message format is undocumented, so a message is only used as a
signal to read the twin again. Regular polling carries on underneath, so a
broken or missing push channel costs speed, not correctness.
"""

from __future__ import annotations

import asyncio
import base64
import json
import time
from collections.abc import Awaitable, Callable

from aiohttp import ClientError, ClientSession, WSMsgType
from yarl import URL

from .api import TerraKaffeAPI, TerraKaffeAPIError
from .const import LOGGER

SUBPROTOCOL = "json.webpubsub.azure.v1"
_JOIN_ROLE = "webpubsub.joinLeaveGroup."
HEARTBEAT = 30  # seconds
RETRY_MIN = 5  # seconds
RETRY_MAX = 600  # seconds
# A connection that lasted this long was healthy: retry quickly after it.
HEALTHY_AFTER = 60  # seconds


def token_roles(url: str) -> list[str]:
    """Return the roles the connection token grants (empty if unreadable)."""
    try:
        payload = URL(url).query["access_token"].split(".")[1]
        claims = json.loads(
            base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
        )
        roles = claims.get("role", [])
    except (KeyError, IndexError, ValueError, AttributeError):
        return []
    if isinstance(roles, str):
        roles = [roles]
    return [r for r in roles if isinstance(r, str)] if isinstance(roles, list) else []


def is_change(kind: WSMsgType, data: str | bytes) -> bool:
    """Whether a frame may announce a change, as opposed to channel housekeeping."""
    if kind is WSMsgType.BINARY:
        return True
    if kind is not WSMsgType.TEXT:
        return False
    try:
        body = json.loads(data)
    except ValueError:
        return True
    return not (isinstance(body, dict) and body.get("type") in ("system", "ack"))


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
        self.groups = 0  # groups the token lets us join
        self.role_kinds: list[str] = []  # without group names, for diagnostics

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
        roles = token_roles(url)
        groups = [r.removeprefix(_JOIN_ROLE) for r in roles if r.startswith(_JOIN_ROLE)]
        self.groups = len(groups)
        self.role_kinds = sorted({".".join(r.split(".")[:2]) for r in roles})
        LOGGER.debug(
            "Live updates: %d roles (%s), %d groups to join",
            len(roles), self.role_kinds, len(groups),
        )
        async with self._session.ws_connect(
            url, heartbeat=HEARTBEAT, protocols=(SUBPROTOCOL,)
        ) as ws:
            LOGGER.debug("Live updates connected (protocol=%s)", ws.protocol)
            self.connected = True
            try:
                for ack_id, group in enumerate(groups, 1):
                    LOGGER.debug("Live updates: joining group %s (ack=%d)", group, ack_id)
                    await ws.send_json(
                        {"type": "joinGroup", "group": group, "ackId": ack_id}
                    )
                # Catch up on anything that changed while disconnected.
                await self._on_change()
                async for msg in ws:
                    LOGGER.debug(
                        "Live updates frame: type=%s data=%s",
                        msg.type,
                        msg.data[:200] if isinstance(msg.data, str) else type(msg.data).__name__,
                    )
                    if is_change(msg.type, msg.data):
                        self.messages += 1
                        await self._on_change()
            finally:
                self.connected = False
                LOGGER.debug("Live updates disconnected (code %s)", ws.close_code)
