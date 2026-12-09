"""Feishu bot REST and WebSocket adapter using the official Lark SDK."""

from __future__ import annotations

import asyncio
import json
import logging
import mimetypes
import re
import threading
from collections.abc import Callable, Coroutine
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeout
from typing import Any, TypeVar

import lark_oapi as lark
from lark_oapi.api.im.v1 import (
    CreateMessageReactionRequest,
    CreateMessageReactionRequestBody,
    CreateMessageRequest,
    CreateMessageRequestBody,
    Emoji,
    GetChatRequest,
    GetMessageRequest,
    GetMessageResourceRequest,
    P2ImMessageReceiveV1,
    PatchMessageRequest,
    PatchMessageRequestBody,
    ReplyMessageRequest,
    ReplyMessageRequestBody,
)
from lark_oapi.event.callback.model.p2_card_action_trigger import (
    P2CardActionTrigger,
    P2CardActionTriggerResponse,
)
from lark_oapi.ws import client as ws_client

from t3_im_gateway.adapters.base import IMAdapter
from t3_im_gateway.config import FeishuConfig
from t3_im_gateway.models import (
    CardActionAck,
    CardActionEvent,
    ChatType,
    IncomingAttachment,
    IncomingMessage,
    Platform,
    make_channel_key,
)

logger = logging.getLogger(__name__)

_CALLBACK_TIMEOUT = 2.5
_WS_LOOP_LOCK = threading.Lock()
_T = TypeVar("_T")


def _content_dict(content: str | None) -> dict[str, Any]:
    try:
        decoded = json.loads(content or "{}")
    except (TypeError, ValueError):
        return {}
    return decoded if isinstance(decoded, dict) else {}


def _message_content(
    message_type: str | None, content: str | None, mentions: dict[str, str] | None = None
) -> tuple[str, list[tuple[str, str, str]]]:
    """Return text and (attachment type, platform key, filename) entries."""
    body = _content_dict(content)
    if message_type == "text":
        return str(body.get("text") or ""), []
    if message_type == "post":
        # Received posts can contain the locale block directly or wrap it in
        # a locale map (and sometimes a top-level "post" key).
        body = body.get("post", body)
        if not isinstance(body, dict):
            return "", []
        if "content" not in body:
            locales = [value for value in body.values() if isinstance(value, dict)]
            body = next((value for value in locales if "content" in value), {})
        lines = [body["title"]] if isinstance(body.get("title"), str) else []
        images = []
        for row in body.get("content") or []:
            if not isinstance(row, list):
                continue
            parts = []
            for element in row:
                if not isinstance(element, dict):
                    continue
                tag = element.get("tag")
                if tag == "img" and element.get("image_key"):
                    images.append(("image", element["image_key"], "image.png"))
                elif tag == "at":
                    identifier = str(element.get("user_id") or element.get("text") or "")
                    parts.append((mentions or {}).get(identifier, identifier))
                elif tag in {"text", "a", "code_block", "md"}:
                    parts.append(str(element.get("text") or element.get("href") or ""))
            if parts:
                lines.append("".join(parts))
        return "\n".join(lines), images
    if message_type == "image" and body.get("image_key"):
        return "", [("image", body["image_key"], "image.png")]
    if message_type in {"file", "audio"} and body.get("file_key"):
        default_name = "audio.opus" if message_type == "audio" else "attachment"
        return "", [("file", body["file_key"], body.get("file_name") or default_name)]
    return "", []


def _card_response(ack: CardActionAck) -> P2CardActionTriggerResponse:
    response: dict[str, Any] = {
        "toast": {"type": ack.toast_type, "content": ack.toast_content or "已处理"}
    }
    if ack.updated_card is not None:
        response["card"] = {"type": "raw", "data": ack.updated_card}
    return P2CardActionTriggerResponse(response)


def _observe_event(future: Future[Any]) -> None:
    if not future.cancelled() and (error := future.exception()) is not None:
        logger.error("Feishu event handler failed", exc_info=error)


class FeishuAdapter(IMAdapter):
    platform = Platform.FEISHU

    def __init__(self, config: FeishuConfig, *, client: lark.Client | None = None) -> None:
        super().__init__()
        self.config = config
        self._domain = lark.LARK_DOMAIN if config.domain == "lark" else lark.FEISHU_DOMAIN
        self._client = (
            client
            if client is not None
            else (
                lark.Client.builder()
                .app_id(config.app_id)
                .app_secret(config.app_secret)
                .domain(self._domain)
                .timeout(10)
                .build()
            )
        )
        self._loop: asyncio.AbstractEventLoop | None = None
        self._ws_thread: threading.Thread | None = None
        self._ws_loop: asyncio.AbstractEventLoop | None = None
        self._ws_stopping = threading.Event()
        self._lifecycle_lock = asyncio.Lock()
        self._bot_open_id: str | None = None
        self._chat_names: dict[str, str] = {}
        self._chat_types: dict[str, ChatType] = {}
        if config.owner_dm_chat_id:
            self._chat_types[config.owner_dm_chat_id] = ChatType.DM

    async def start(self) -> None:
        async with self._lifecycle_lock:
            if self._ws_thread is not None and self._ws_thread.is_alive():
                return
            self._loop = asyncio.get_running_loop()
            self._bot_open_id = await self._get_bot_open_id()
            self._ws_stopping.clear()
            self._ws_thread = threading.Thread(
                target=self._run_websocket, name="feishu-websocket", daemon=True
            )
            self._ws_thread.start()

    async def stop(self) -> None:
        async with self._lifecycle_lock:
            self._loop = None
            self._ws_stopping.set()
            ws_loop = self._ws_loop
            if ws_loop is not None:
                try:
                    ws_loop.call_soon_threadsafe(self._cancel_websocket_tasks, ws_loop)
                except RuntimeError:
                    # The worker may have exited and closed its loop already.
                    pass
            if self._ws_thread is not None:
                await asyncio.to_thread(self._ws_thread.join, 3)
                if not self._ws_thread.is_alive():
                    self._ws_thread = None
                else:
                    logger.warning("Feishu WebSocket worker is still shutting down")

    def _run_websocket(self) -> None:
        # SDK 1.9 uses one module-global loop for Client.start(), ping, and
        # receive. Its constructor also starts a cache task on the thread's
        # current loop, so both loop references must point to the worker loop.
        if not _WS_LOOP_LOCK.acquire(blocking=False):
            logger.error("Another Feishu WebSocket client is already running")
            return
        loop = asyncio.new_event_loop()
        previous_loop = ws_client.loop
        client = None
        try:
            asyncio.set_event_loop(loop)
            ws_client.loop = loop
            self._ws_loop = loop
            if self._ws_stopping.is_set():
                return
            dispatcher = (
                lark.EventDispatcherHandler.builder("", "")
                .register_p2_im_message_receive_v1(self._receive_message)
                .register_p2_im_message_message_read_v1(lambda _payload: None)
                .register_p2_im_message_reaction_created_v1(lambda _payload: None)
                .register_p2_im_message_reaction_deleted_v1(lambda _payload: None)
                .register_p2_card_action_trigger(self._receive_card_action)
                .build()
            )
            client = lark.ws.Client(
                self.config.app_id,
                self.config.app_secret,
                event_handler=dispatcher,
                domain=self._domain,
                log_level=lark.LogLevel.WARNING,
            )
            client.start()
        except asyncio.CancelledError:
            if not self._ws_stopping.is_set():
                logger.warning("Feishu WebSocket was cancelled")
        except Exception as error:
            if not self._ws_stopping.is_set():
                logger.error("Feishu WebSocket stopped (%s)", type(error).__name__)
        finally:
            self._ws_loop = None
            try:
                loop.run_until_complete(self._close_websocket(client))
            finally:
                loop.close()
                asyncio.set_event_loop(None)
                ws_client.loop = previous_loop
                _WS_LOOP_LOCK.release()

    @staticmethod
    def _cancel_websocket_tasks(loop: asyncio.AbstractEventLoop) -> None:
        for task in asyncio.all_tasks(loop):
            task.cancel()
        loop.stop()

    @staticmethod
    async def _close_websocket(client: lark.ws.Client | None) -> None:
        tasks = asyncio.all_tasks() - {asyncio.current_task()}
        for task in tasks:
            task.cancel()
        # SDK ping can enter a sleep in its finally block after cancellation.
        await asyncio.sleep(0)
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if client is not None:
            try:
                await asyncio.wait_for(client._disconnect(), timeout=2)
            except Exception:
                logger.warning("Feishu WebSocket disconnect did not complete")

    async def _request(self, operation: Callable[..., _T], request: lark.BaseRequest) -> _T | None:
        try:
            response = await asyncio.to_thread(operation, request)
            if response.success():
                return response
            logger.warning("Feishu request failed for %s (code %s)", request.uri, response.code)
        except Exception as error:
            logger.warning("Feishu request failed for %s (%s)", request.uri, type(error).__name__)
        return None

    async def _get_bot_open_id(self) -> str | None:
        request = (
            lark.BaseRequest.builder()
            .http_method(lark.HttpMethod.GET)
            .uri("/open-apis/bot/v3/info")
            .token_types({lark.AccessTokenType.TENANT})
            .build()
        )
        response = await self._request(self._client.request, request)
        if response is not None and response.raw is not None:
            body = _content_dict(response.raw.content)
            bot = body.get("bot")
            if isinstance(bot, dict):
                return bot.get("open_id")
        return None

    def _submit(self, coro: Coroutine[Any, Any, _T]) -> Future[_T] | None:
        loop = self._loop
        if loop is not None and loop.is_running():
            try:
                return asyncio.run_coroutine_threadsafe(coro, loop)
            except RuntimeError:
                pass
        coro.close()
        return None

    def _receive_message(self, payload: P2ImMessageReceiveV1) -> None:
        future = self._submit(self._handle_message(payload))
        if future is not None:
            future.add_done_callback(_observe_event)

    async def _handle_message(self, payload: P2ImMessageReceiveV1) -> None:
        handler = self._on_message
        event = payload.event
        if handler is None or event is None or event.message is None or event.sender is None:
            return
        message = event.message
        sender = event.sender.sender_id
        if not message.chat_id or not message.message_id or sender is None or not sender.open_id:
            return
        if event.sender.sender_type == "app" or sender.open_id == self._bot_open_id:
            return
        chat_type = {"p2p": ChatType.DM, "group": ChatType.GROUP}.get(message.chat_type)
        if chat_type is None:
            return
        self._chat_types[message.chat_id] = chat_type
        if chat_type == ChatType.GROUP and message.mentions and not self._bot_open_id:
            self._bot_open_id = await self._get_bot_open_id()
        mention_bot = False
        mention_labels = {}
        mention_placeholders = {}
        for mention in message.mentions or []:
            open_id = mention.id.open_id if mention.id else None
            is_bot = bool(self._bot_open_id and open_id == self._bot_open_id)
            mention_bot |= is_bot
            if is_bot or mention.name:
                label = "" if is_bot else f"@{mention.name}"
                if mention.key:
                    mention_placeholders[mention.key] = label
                if open_id:
                    mention_labels[open_id] = label
        text, resources = _message_content(message.message_type, message.content, mention_labels)
        for key, label in mention_placeholders.items():
            text = re.sub(rf"{re.escape(key)}(?!\d)", lambda _, value=label: value, text)
        try:
            timestamp = float(message.create_time or 0) / 1000
        except (TypeError, ValueError):
            timestamp = 0.0
        attachments = [
            IncomingAttachment(
                filename=filename,
                mime_type=mimetypes.guess_type(filename)[0] or "application/octet-stream",
                attachment_type=kind,
                platform_key=key,
                message_id=message.message_id,
            )
            for kind, key, filename in resources
        ]
        quoted = await self._get_quoted_text(message.parent_id) if message.parent_id else None
        await handler(
            IncomingMessage(
                platform=self.platform,
                chat_type=chat_type,
                chat_id=message.chat_id,
                channel_key=make_channel_key(self.platform, chat_type, message.chat_id),
                message_id=message.message_id,
                sender_id=sender.open_id,
                text=text.strip(),
                is_mention_bot=mention_bot,
                reply_to_message_id=message.parent_id,
                quoted_text=quoted,
                attachments=attachments,
                raw_timestamp=timestamp,
            )
        )

    async def _get_quoted_text(self, message_id: str) -> str | None:
        request = GetMessageRequest.builder().message_id(message_id).build()
        response = await self._request(self._client.im.v1.message.get, request)
        if response is not None and response.data is not None and response.data.items:
            parent = response.data.items[0]
            if parent.body is not None and not parent.deleted:
                text, _ = _message_content(parent.msg_type, parent.body.content)
                return text or None
        return None

    def _receive_card_action(self, payload: P2CardActionTrigger) -> P2CardActionTriggerResponse:
        future = self._submit(self._handle_card_action(payload))
        if future is None:
            return _card_response(CardActionAck(toast_type="warning", toast_content="服务暂不可用"))
        try:
            return _card_response(future.result(timeout=_CALLBACK_TIMEOUT))
        except FutureTimeout:
            future.add_done_callback(_observe_event)
            return _card_response(CardActionAck(toast_content="正在处理中..."))
        except Exception:
            logger.exception("Feishu card action failed")
            return _card_response(
                CardActionAck(toast_type="error", toast_content="操作失败，请重试")
            )

    async def _handle_card_action(self, payload: P2CardActionTrigger) -> CardActionAck:
        handler = self._on_card_action
        if handler is None or not self.config.enable_cards:
            return CardActionAck(toast_type="warning", toast_content="请发送 /help 查看可用命令")
        event = payload.event
        if event is None or event.context is None or event.operator is None or event.action is None:
            return CardActionAck(toast_type="warning", toast_content="无法识别此卡片操作")
        value = event.action.value or {}
        action = value.get("action")
        chat_id = event.context.open_chat_id
        message_id = event.context.open_message_id
        operator_id = event.operator.open_id
        if (
            not isinstance(action, str)
            or not action
            or not chat_id
            or not message_id
            or not operator_id
        ):
            return CardActionAck(toast_type="warning", toast_content="无法识别此卡片操作")
        if chat_id not in self._chat_types:
            await self.get_chat_name(chat_id)
        chat_type = self._chat_types.get(chat_id)
        if chat_type is None:
            return CardActionAck(
                toast_type="warning", toast_content="无法识别会话，请在当前会话发送 /help 后重试"
            )
        return await handler(
            CardActionEvent(
                platform=self.platform,
                chat_id=chat_id,
                channel_key=make_channel_key(self.platform, chat_type, chat_id),
                open_message_id=message_id,
                operator_id=operator_id,
                action=action,
                value=value,
                token=event.token,
            )
        )

    async def send_text(self, chat_id: str, text: str, reply_to: str | None = None) -> str | None:
        return await self._send(chat_id, "text", {"text": text}, reply_to)

    async def send_card(
        self,
        chat_id: str,
        card: dict[str, Any],
        reply_to: str | None = None,
        fallback_text: str = "",
    ) -> str | None:
        if not self.config.enable_cards:
            return await super().send_card(chat_id, card, reply_to, fallback_text)
        message_id = await self._send(chat_id, "interactive", card, reply_to)
        if message_id is None and fallback_text:
            return await self.send_text(chat_id, fallback_text, reply_to)
        return message_id

    async def _send(
        self, chat_id: str, message_type: str, payload: dict[str, Any], reply_to: str | None
    ) -> str | None:
        content = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        messages = self._client.im.v1.message
        if reply_to:
            body = ReplyMessageRequestBody.builder().msg_type(message_type).content(content).build()
            request = ReplyMessageRequest.builder().message_id(reply_to).request_body(body).build()
            response = await self._request(messages.reply, request)
        else:
            body = (
                CreateMessageRequestBody.builder()
                .receive_id(chat_id)
                .msg_type(message_type)
                .content(content)
                .build()
            )
            request = (
                CreateMessageRequest.builder().receive_id_type("chat_id").request_body(body).build()
            )
            response = await self._request(messages.create, request)
        return response.data.message_id if response is not None and response.data else None

    async def update_card(self, message_id: str, card: dict[str, Any]) -> bool:
        if not self.config.enable_cards:
            return False
        content = json.dumps(card, ensure_ascii=False, separators=(",", ":"))
        body = PatchMessageRequestBody.builder().content(content).build()
        request = PatchMessageRequest.builder().message_id(message_id).request_body(body).build()
        return await self._request(self._client.im.v1.message.patch, request) is not None

    async def add_reaction(self, message_id: str, emoji: str) -> bool:
        reaction = Emoji.builder().emoji_type(emoji).build()
        body = CreateMessageReactionRequestBody.builder().reaction_type(reaction).build()
        request = (
            CreateMessageReactionRequest.builder().message_id(message_id).request_body(body).build()
        )
        return await self._request(self._client.im.v1.message_reaction.create, request) is not None

    async def download_attachment(self, attachment: IncomingAttachment) -> bytes:
        if attachment.data is not None:
            return attachment.data
        if not attachment.message_id or not attachment.platform_key:
            raise ValueError("Feishu attachment requires a message ID and resource key")
        request = (
            GetMessageResourceRequest.builder()
            .message_id(attachment.message_id)
            .file_key(attachment.platform_key)
            .type("image" if attachment.attachment_type == "image" else "file")
            .build()
        )

        def download(request: GetMessageResourceRequest) -> bytes | None:
            response = self._client.im.v1.message_resource.get(request)
            if response.success() and response.file is not None:
                with response.file:
                    return response.file.read()
            return None

        data = await asyncio.to_thread(download, request)
        if data is None:
            raise OSError("Feishu attachment download failed")
        return data

    async def get_chat_name(self, chat_id: str) -> str | None:
        if chat_id in self._chat_names:
            return self._chat_names[chat_id] or None
        request = GetChatRequest.builder().chat_id(chat_id).build()
        response = await self._request(self._client.im.v1.chat.get, request)
        if response is None or response.data is None:
            return None
        data = response.data
        chat_type = {"p2p": ChatType.DM, "group": ChatType.GROUP, "topic": ChatType.GROUP}.get(
            data.chat_mode
        )
        if chat_type is not None:
            self._chat_types.setdefault(chat_id, chat_type)
        self._chat_names[chat_id] = data.name or ""
        return data.name or None
