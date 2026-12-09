"""Personal WeChat adapter backed by the iLink Bot API."""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import re
import secrets
import tempfile
from collections.abc import Callable, Iterator
from contextlib import suppress
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx

from t3_im_gateway.adapters.base import IMAdapter
from t3_im_gateway.config import WeixinConfig
from t3_im_gateway.models import ChatType, IncomingMessage, Platform, make_channel_key

logger = logging.getLogger(__name__)
_DEFAULT_BASE_URL = "https://ilinkai.weixin.qq.com"
_BASE_INFO = {"channel_version": "t3-im-gateway/0.1.0"}
_APP_HEADERS = {"iLink-App-Id": "bot", "iLink-App-ClientVersion": "256"}
_TABLE_RULE = re.compile(r"\|?\s*:?-{3,}:?\s*(?:\|\s*:?-{3,}:?\s*)*\|?")


class _ILinkError(RuntimeError):
    """An invalid response or a business error from iLink."""


def _json_headers(token: str = "") -> dict[str, str]:
    uin = base64.b64encode(str(secrets.randbits(32)).encode("ascii")).decode("ascii")
    headers = {
        **_APP_HEADERS,
        "AuthorizationType": "ilink_bot_token",
        "X-WECHAT-UIN": uin,
        "Content-Type": "application/json",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def _response_data(response: httpx.Response) -> dict[str, Any]:
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, dict):
        raise _ILinkError("Expected a JSON object from iLink")
    return data


def _atomic_write(path: Path, value: str) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=path.parent, prefix=f".{path.name}.", delete=False
    ) as temp:
        temp_path = Path(temp.name)
        try:
            os.fchmod(temp.fileno(), 0o600)
            temp.write(value)
            temp.close()
            temp_path.replace(path)
        finally:
            temp_path.unlink(missing_ok=True)


def _read_state(path: Path) -> str:
    try:
        value = path.read_text(encoding="utf-8")
        path.chmod(0o600)
        return value
    except FileNotFoundError:
        return ""
    except (OSError, UnicodeError):
        logger.warning("Could not read WeChat state file %s", path.name)
        return ""


def _plain_text(text: str) -> str:
    lines = []
    fence: str | None = None
    for line in text.splitlines():
        marker = re.match(r"^\s*(`{3,}|~{3,})", line)
        if marker and (fence is None or marker[1].startswith(fence)):
            fence = marker[1] if fence is None else None
            continue
        if fence is None:
            line = re.sub(r"^\s{0,3}#{1,6}\s+", "", line)
            line = re.sub(r"!?\[([^\]]+)\]\(([^)]+)\)", r"\1 (\2)", line)
            line = re.sub(r"(\*\*|__|`)(.+?)\1", r"\2", line)
            if "|" in line and _TABLE_RULE.fullmatch(line.strip()):
                continue
            if line.strip().startswith("|"):
                line = " · ".join(cell.strip() for cell in line.strip().strip("|").split("|"))
        lines.append(line)
    return "\n".join(lines).strip("\n")


def _chunks(text: str, limit: int) -> Iterator[str]:
    while len(text) > limit:
        # Prefer complete paragraphs and lines, then words within an oversized line.
        split = text.rfind("\n\n", 0, limit + 2)
        if split <= 0:
            split = text.rfind("\n", 0, limit + 1)
        if split <= 0:
            split = text.rfind(" ", 0, limit + 1)
        if split <= 0:
            split = limit
        chunk, text = text[:split].rstrip(), text[split:].lstrip("\n")
        if text.startswith(" "):
            text = text[1:]
        if chunk:
            yield chunk
    if text.strip():
        yield text


class WeixinAdapter(IMAdapter):
    """Receive and send one-to-one messages through WeChat iLink."""

    platform = Platform.WEIXIN

    def __init__(
        self,
        config: WeixinConfig,
        state_dir: Path | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        super().__init__()
        if config.max_chunk_chars < 1:
            raise ValueError("WeChat max_chunk_chars must be positive")
        self.config = config
        state_dir = Path(state_dir or config.state_dir or "./data/weixin").expanduser()
        self._context_path = state_dir / "context_tokens.json"
        self._cursor_path = state_dir / "get_updates.buf"
        self._transport = transport
        self._client: httpx.AsyncClient | None = None
        self._poll_task: asyncio.Task[None] | None = None
        self._cursor = _read_state(self._cursor_path)
        try:
            saved = json.loads(_read_state(self._context_path) or "{}")
        except ValueError:
            logger.warning("Ignoring invalid WeChat context token file")
            saved = {}
        self._context_tokens = {
            peer: token
            for peer, token in (saved.items() if isinstance(saved, dict) else ())
            if isinstance(token, str) and token.strip()
        }
        self._send_locks: dict[str, asyncio.Lock] = {}
        self._last_send: dict[str, float] = {}

    async def start(self) -> None:
        if self._poll_task is not None:
            return
        if not self.config.token.strip():
            raise ValueError("WeChat iLink bot token is required")
        self._poll_task = asyncio.create_task(self._poll_loop(), name="weixin-poll")

    async def stop(self) -> None:
        if self._poll_task is not None:
            self._poll_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._poll_task
            self._poll_task = None
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _post(
        self, endpoint: str, payload: dict[str, Any], *, timeout: float
    ) -> dict[str, Any]:
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self.config.base_url, transport=self._transport
            )
        response = await self._client.post(
            f"/ilink/bot/{endpoint}",
            json={**payload, "base_info": _BASE_INFO},
            headers=_json_headers(self.config.token.strip()),
            timeout=timeout,
        )
        return _response_data(response)

    async def _poll_loop(self) -> None:
        delay = 1.0
        while True:
            try:
                await self._poll_once()
            except Exception as exc:
                logger.warning("WeChat polling failed (%s), retrying in %gs", type(exc).__name__, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)
            else:
                delay = 1.0
                await asyncio.sleep(0)

    async def _poll_once(self) -> None:
        data = await self._post(
            "getupdates", {"get_updates_buf": self._cursor}, timeout=self.config.poll_timeout_sec
        )
        if data.get("ret", 0) != 0 or data.get("errcode", 0) != 0:
            raise _ILinkError("iLink rejected getupdates")
        messages = data.get("msgs") or data.get("msg_list") or []
        if not isinstance(messages, list):
            raise _ILinkError("Invalid iLink message list")
        for message in messages:
            if isinstance(message, dict):
                await self._receive(message)
        cursor = data.get("get_updates_buf")
        if isinstance(cursor, str) and cursor != self._cursor:
            _atomic_write(self._cursor_path, cursor)
            self._cursor = cursor

    async def _receive(self, message: dict[str, Any]) -> None:
        peer = message.get("from_user_id")
        if (
            not isinstance(peer, str)
            or not peer.strip()
            or peer == self.config.account_id
            or message.get("message_type") in (2, "2")
        ):
            return
        token = message.get("context_token")
        if isinstance(token, str) and token.strip() and token != self._context_tokens.get(peer):
            tokens = {**self._context_tokens, peer: token}
            _atomic_write(self._context_path, json.dumps(tokens, ensure_ascii=False))
            self._context_tokens = tokens

        parts = []
        items = message.get("item_list")
        if isinstance(items, list):
            for item in items:
                text_item = item.get("text_item") if isinstance(item, dict) else None
                text = text_item.get("text") if isinstance(text_item, dict) else None
                if isinstance(text, str) and text.strip():
                    parts.append(text)

        message_id = message.get("msg_id")
        if message_id is None or message_id == "":
            message_id = message.get("message_id")
        if not parts or message_id is None or message_id == "" or self._on_message is None:
            return
        await self._on_message(
            IncomingMessage(
                platform=self.platform,
                chat_type=ChatType.DM,
                chat_id=peer,
                channel_key=make_channel_key(self.platform, ChatType.DM, peer),
                message_id=str(message_id),
                sender_id=peer,
                text="\n".join(parts),
                context_token=self._context_tokens.get(peer),
            )
        )

    async def send_text(
        self, chat_id: str, text: str, reply_to: str | None = None
    ) -> str | None:
        if chat_id not in self._context_tokens:
            logger.warning("WeChat delivery requires a context token for the target peer")
            return None
        if not self.config.token.strip():
            logger.warning("WeChat delivery requires an iLink bot token")
            return None

        message_id = None
        async with self._send_locks.setdefault(chat_id, asyncio.Lock()):
            for chunk in _chunks(_plain_text(text), self.config.max_chunk_chars):
                message_id = await self._send_chunk(chat_id, chunk)
                if message_id is None:
                    return None
        return message_id

    async def _send_chunk(self, chat_id: str, chunk: str) -> str | None:
        client_id = uuid4().hex
        delay = 1.0
        clock = asyncio.get_running_loop()
        for attempt in range(4):
            last_send = self._last_send.get(chat_id)
            if last_send is not None:
                remaining = self.config.send_min_interval_sec - (clock.time() - last_send)
                if remaining > 0:
                    await asyncio.sleep(remaining)
            self._last_send[chat_id] = clock.time()
            try:
                data = await self._post(
                    "sendmessage",
                    {
                        "msg": {
                            "from_user_id": "",
                            "to_user_id": chat_id,
                            "client_id": client_id,
                            "message_type": 2,
                            "message_state": 2,
                            "context_token": self._context_tokens[chat_id],
                            "item_list": [{"type": 1, "text_item": {"text": chunk}}],
                        }
                    },
                    timeout=15,
                )
            except (httpx.HTTPError, ValueError, _ILinkError) as exc:
                logger.warning("WeChat delivery failed (%s)", type(exc).__name__)
                return None
            ret = data.get("ret", 0)
            if ret == 0 and data.get("errcode", 0) == 0:
                message_id = data.get("msg_id") or data.get("message_id")
                return str(message_id) if message_id else client_id
            if ret != -2 or attempt == 3:
                logger.warning(
                    "iLink rejected WeChat delivery (ret=%s errcode=%s errmsg=%s)",
                    ret,
                    data.get("errcode"),
                    data.get("errmsg", ""),
                )
                return None
            await asyncio.sleep(delay)
            delay *= 2
        return None


async def weixin_qr_login(
    base_url: str = _DEFAULT_BASE_URL,
    *,
    on_qrcode: Callable[[str], None] | None = None,
    timeout_sec: float = 180,
    poll_interval_sec: float = 1,
    transport: httpx.AsyncBaseTransport | None = None,
) -> dict[str, str]:
    """Display an iLink self-bind QR and return gateway configuration values."""

    def display_qrcode(content: str) -> None:
        if on_qrcode is not None:
            on_qrcode(content)
        else:
            print(f"Open this QR link and scan it with WeChat:\n{content}", flush=True)

    async def login() -> dict[str, str]:
        async with httpx.AsyncClient(base_url=base_url, transport=transport) as client:
            for _ in range(3):
                qr = _response_data(
                    await client.post(
                        "/ilink/bot/get_bot_qrcode",
                        params={"bot_type": "3"},
                        json={"local_token_list": []},
                        headers=_json_headers(),
                        timeout=10,
                    )
                )
                qr_id, qr_content = qr.get("qrcode"), qr.get("qrcode_img_content")
                if not qr_id or not qr_content:
                    raise _ILinkError("iLink did not return a login QR code")
                display_qrcode(str(qr_content))

                status_url = "/ilink/bot/get_qrcode_status"
                while True:
                    try:
                        data = _response_data(
                            await client.get(
                                status_url,
                                params={"qrcode": qr_id},
                                headers=_APP_HEADERS,
                                timeout=35,
                            )
                        )
                    except httpx.RequestError:
                        await asyncio.sleep(poll_interval_sec)
                        continue
                    status = data.get("status")
                    if status == "confirmed":
                        token, account = data.get("bot_token"), data.get("ilink_bot_id")
                        if not token or not account:
                            raise _ILinkError("iLink confirmed login without bot credentials")
                        return {
                            "token": str(token),
                            "account_id": str(account),
                            "base_url": str(data.get("baseurl") or base_url),
                            "owner_id": str(data.get("ilink_user_id") or ""),
                        }
                    if status == "expired":
                        break
                    if status == "scaned_but_redirect" and data.get("redirect_host"):
                        status_url = f"https://{data['redirect_host']}/ilink/bot/get_qrcode_status"
                    elif status not in ("wait", "scaned"):
                        raise _ILinkError("iLink requires additional login steps or could not bind")
                    await asyncio.sleep(poll_interval_sec)
            raise _ILinkError("WeChat login QR code expired")

    return await asyncio.wait_for(login(), timeout_sec)
