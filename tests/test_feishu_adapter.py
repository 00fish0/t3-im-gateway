import asyncio
import base64
import io
import json
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import lark_oapi as lark
import pytest
from lark_oapi.api.im.v1 import (
    CreateMessageReactionResponse,
    CreateMessageResponse,
    GetChatResponse,
    GetMessageResourceResponse,
    GetMessageResponse,
    P2ImMessageReceiveV1,
    PatchMessageResponse,
    ReplyMessageResponse,
)
from lark_oapi.event.callback.model.p2_card_action_trigger import (
    P2CardActionTrigger,
    P2CardActionTriggerResponse,
)
from lark_oapi.ws import client as ws_client
from lark_oapi.ws.const import (
    HEADER_MESSAGE_ID,
    HEADER_SEQ,
    HEADER_SUM,
    HEADER_TRACE_ID,
    HEADER_TYPE,
)
from lark_oapi.ws.pb.pbbp2_pb2 import Frame

from t3_im_gateway.adapters import feishu
from t3_im_gateway.adapters.feishu import FeishuAdapter
from t3_im_gateway.adapters.feishu_cards import (
    build_help_card,
    build_model_picker_card,
    build_notify_card,
    build_pending_question_card,
    build_project_picker_card,
    build_reply_card,
    build_status_card,
    build_thread_list_card,
)
from t3_im_gateway.config import FeishuConfig
from t3_im_gateway.models import (
    CardActionAck,
    CardActionEvent,
    ChatType,
    IncomingAttachment,
    PendingQuestion,
    PendingQuestionItem,
    T3Project,
    T3Thread,
)


def _buttons(elements):
    for element in elements:
        if element["tag"] == "button":
            assert len(element["behaviors"]) == 1
            behavior = element["behaviors"][0]
            assert behavior["type"] == "callback"
            yield behavior["value"]
        for column in element.get("columns", []):
            yield from _buttons(column["elements"])


@pytest.mark.parametrize(
    ("card", "payloads"),
    [
        (
            build_status_card(
                title="处理中", project_title="Project", thread_id="thread", thread_title="Task"
            ),
            [{"action": "stop_run", "thread_id": "thread"}],
        ),
        (
            build_reply_card(
                thread_id="thread", thread_title="Task", project_title="Project", reply_text="Done"
            ),
            [
                {"action": "go_inbox"},
                {"action": "done_thread", "thread_id": "thread"},
                {"action": "toggle_sync", "enabled": True},
            ],
        ),
        (
            build_thread_list_card(
                threads=[T3Thread(thread_id="thread", title="Task")],
                current_thread_id=None,
                scope_label="Project",
            ),
            [
                {"action": "use_thread", "thread_id": "thread", "thread_title": "Task"},
                {"action": "watch_thread", "thread_id": "thread"},
            ],
        ),
        (
            build_project_picker_card(
                projects=[T3Project(id="project", title="Project")], current_project_id=None
            ),
            [{"action": "select_project", "project_id": "project", "project_title": "Project"}],
        ),
        (
            build_model_picker_card(thread_id="thread", choices=[("provider", "model", "Model")]),
            [
                {
                    "action": "select_model",
                    "thread_id": "thread",
                    "provider": "provider",
                    "model": "model",
                }
            ],
        ),
        (
            build_pending_question_card(
                question=PendingQuestion(
                    thread_id="thread",
                    request_id="request",
                    questions=[
                        PendingQuestionItem(question="First?", options=["One"]),
                        PendingQuestionItem(question="Second?", options=["Two"]),
                    ],
                )
            ),
            [
                {
                    "action": "answer_pending",
                    "thread_id": "thread",
                    "request_id": "request",
                    "question_index": index,
                    "option": option,
                }
                for index, option in enumerate(["One", "Two"])
            ],
        ),
        (
            build_help_card(is_owner=True, synced=True),
            [{"action": "toggle_sync", "enabled": False}],
        ),
        (
            build_notify_card(title="Notice", body="Done", thread_id="thread"),
            [{"action": "watch_thread", "thread_id": "thread"}],
        ),
    ],
)
def test_card_schema_and_exact_payloads(card, payloads):
    assert card["schema"] == "2.0"
    assert card["config"] == {"wide_screen_mode": True, "update_multi": True}
    assert card["header"]["title"]["tag"] == "plain_text"
    elements = card["body"]["elements"]
    assert list(_buttons(elements)) == payloads
    assert elements[-1]["text_size"] == "notation"
    assert elements[-1]["content"]


@pytest.mark.parametrize("chunk", ["a", "汉字🧪", '"\\\n'])
def test_long_reply_fits_wire_budget_and_closes_fence(chunk):
    card = build_reply_card(
        thread_id="thread",
        thread_title="Task",
        project_title="Project",
        reply_text="```text\n" + chunk * 32000,
    )
    content = card["body"]["elements"][0]["content"]
    assert content.startswith("```text")
    assert content.endswith("```\n\n内容过长，已截断。")
    wire = json.dumps(
        {"content": json.dumps(card, ensure_ascii=False, separators=(",", ":"))},
        ensure_ascii=False,
    )
    assert len(wire.encode()) < 30000


def test_guest_reply_and_help_have_no_owner_actions():
    reply = build_reply_card(
        thread_id="thread",
        thread_title="Task",
        project_title="Project",
        reply_text="Hello",
        is_owner=False,
    )
    for card in (reply, build_help_card(is_owner=False)):
        assert list(_buttons(card["body"]["elements"])) == []
        assert "/done" not in str(card)


@pytest.fixture
def rest_client():
    return SimpleNamespace(
        request=Mock(
            return_value=SimpleNamespace(
                success=lambda: True, raw=SimpleNamespace(content=b'{"bot":{"open_id":"bot"}}')
            )
        ),
        im=SimpleNamespace(
            v1=SimpleNamespace(
                message=SimpleNamespace(
                    create=Mock(
                        return_value=CreateMessageResponse(
                            {"code": 0, "data": {"message_id": "created"}}
                        )
                    ),
                    reply=Mock(
                        return_value=ReplyMessageResponse(
                            {"code": 0, "data": {"message_id": "replied"}}
                        )
                    ),
                    patch=Mock(return_value=PatchMessageResponse({"code": 0})),
                    get=Mock(
                        return_value=GetMessageResponse(
                            {
                                "code": 0,
                                "data": {
                                    "items": [
                                        {
                                            "msg_type": "text",
                                            "body": {"content": '{"text":"quote"}'},
                                        }
                                    ]
                                },
                            }
                        )
                    ),
                ),
                message_reaction=SimpleNamespace(
                    create=Mock(return_value=CreateMessageReactionResponse({"code": 0}))
                ),
                message_resource=SimpleNamespace(
                    get=Mock(return_value=GetMessageResourceResponse({"code": 0}))
                ),
                chat=SimpleNamespace(
                    get=Mock(
                        return_value=GetChatResponse(
                            {"code": 0, "data": {"name": "Example group", "chat_mode": "group"}}
                        )
                    )
                ),
            )
        ),
    )


@pytest.fixture
def adapter(rest_client):
    return FeishuAdapter(FeishuConfig(), client=rest_client)


def _message_event(message_type="text", content=None, chat_type="p2p", **fields):
    return {
        "sender": {"sender_id": {"open_id": "sender"}, "sender_type": "user"},
        "message": {
            "message_id": "received",
            "chat_id": "chat",
            "chat_type": chat_type,
            "message_type": message_type,
            "content": json.dumps(content if content is not None else {"text": "Hello"}),
            "create_time": "1715000000123",
            **fields,
        },
    }


def _card_event():
    return {
        "action": {"tag": "button", "value": {"action": "stop_run", "thread_id": "thread"}},
        "context": {"open_chat_id": "chat", "open_message_id": "card"},
        "operator": {"open_id": "sender"},
        "token": "example",
    }


async def test_group_mention_and_parent_quote(adapter, rest_client):
    handler = AsyncMock()
    adapter.set_handlers(handler)
    adapter._bot_open_id = await adapter._get_bot_open_id()
    bot_request = rest_client.request.call_args.args[0]
    assert bot_request.uri == "/open-apis/bot/v3/info"
    assert bot_request.http_method == lark.HttpMethod.GET
    assert bot_request.token_types == {lark.AccessTokenType.TENANT}
    event = _message_event(
        chat_type="group",
        content={"text": "@_user_1 Review @_user_10"},
        mentions=[
            {"key": "@_user_1", "id": {"open_id": "bot"}},
            {"key": "@_user_10", "id": {"open_id": "teammate"}, "name": "Teammate"},
        ],
        parent_id="parent",
    )
    await adapter._handle_message(P2ImMessageReceiveV1({"event": event}))
    message = handler.await_args.args[0]
    assert message.chat_type == ChatType.GROUP
    assert message.channel_key == "feishu:group:chat"
    assert message.text == "Review @Teammate"
    assert message.is_mention_bot is True
    assert message.sender_id == "sender"
    assert message.raw_timestamp == 1715000000.123
    assert message.reply_to_message_id == "parent"
    assert message.quoted_text == "quote"
    assert rest_client.im.v1.message.get.call_args.args[0].message_id == "parent"


async def test_lookup_failures_preserve_incoming_message(adapter, rest_client):
    handler = AsyncMock()
    adapter.set_handlers(handler)
    rest_client.request.side_effect = OSError("offline")
    rest_client.im.v1.message.get.side_effect = OSError("offline")
    assert await adapter._get_bot_open_id() is None
    event = _message_event(
        chat_type="group",
        content={"text": "@_user_1 Review"},
        mentions=[{"key": "@_user_1", "id": {"open_id": "teammate"}, "name": "Teammate"}],
        parent_id="parent",
    )
    await adapter._handle_message(P2ImMessageReceiveV1({"event": event}))
    message = handler.await_args.args[0]
    assert message.is_mention_bot is False
    assert message.text == "@Teammate Review"
    assert message.quoted_text is None
    assert message.reply_to_message_id == "parent"


@pytest.mark.parametrize(
    ("message_type", "content", "text", "kind", "filename", "key"),
    [
        (
            "post",
            {
                "en_us": {
                    "title": "Subject",
                    "content": [
                        [{"tag": "text", "text": "See "}, {"tag": "a", "text": "example"}],
                        [{"tag": "img", "image_key": "inline-image"}],
                    ],
                }
            },
            "Subject\nSee example",
            "image",
            "image.png",
            "inline-image",
        ),
        ("image", {"image_key": "image"}, "", "image", "image.png", "image"),
        ("file", {"file_key": "file", "file_name": "test.pdf"}, "", "file", "test.pdf", "file"),
        ("audio", {"file_key": "audio"}, "", "file", "audio.opus", "audio"),
    ],
)
async def test_dm_attachments(adapter, message_type, content, text, kind, filename, key):
    handler = AsyncMock()
    adapter.set_handlers(handler)
    event = P2ImMessageReceiveV1({"event": _message_event(message_type, content)})
    await adapter._handle_message(event)
    message = handler.await_args.args[0]
    assert message.channel_key == "feishu:dm:chat"
    assert message.text == text
    assert message.is_mention_bot is False
    (attachment,) = message.attachments
    assert (attachment.attachment_type, attachment.filename, attachment.platform_key) == (
        kind,
        filename,
        key,
    )
    assert attachment.message_id == "received"


async def test_rest_message_requests_and_chat_cache(adapter, rest_client):
    rest = rest_client.im.v1
    loop_thread = threading.get_ident()
    create_result = rest.message.create.return_value

    def create(_request):
        assert threading.get_ident() != loop_thread
        return create_result

    rest.message.create.side_effect = create
    assert await adapter.send_text("chat", "你好") == "created"
    sent = rest.message.create.call_args.args[0]
    assert sent.receive_id_type == "chat_id"
    assert sent.body.receive_id == "chat"
    assert sent.body.msg_type == "text"
    assert json.loads(sent.body.content) == {"text": "你好"}

    card = build_help_card(is_owner=False)
    assert await adapter.send_card("chat", card) == "created"
    assert await adapter.send_card("chat", card, reply_to="parent") == "replied"
    for method in (rest.message.create, rest.message.reply):
        request = method.call_args.args[0]
        assert request.body.msg_type == "interactive"
        assert json.loads(request.body.content) == card
    assert request.message_id == "parent"

    assert await adapter.update_card("card", card) is True
    patched = rest.message.patch.call_args.args[0]
    assert patched.message_id == "card"
    assert json.loads(patched.body.content) == card

    assert await adapter.add_reaction("received", "THUMBSUP") is True
    reacted = rest.message_reaction.create.call_args.args[0]
    assert reacted.message_id == "received"
    assert reacted.body.reaction_type.emoji_type == "THUMBSUP"

    assert await adapter.get_chat_name("chat") == "Example group"
    assert await adapter.get_chat_name("chat") == "Example group"
    assert rest.chat.get.call_count == 1
    assert rest.chat.get.call_args.args[0].chat_id == "chat"


async def test_disabled_cards_send_fallback_as_text(rest_client):
    adapter = FeishuAdapter(FeishuConfig(enable_cards=False), client=rest_client)
    assert await adapter.send_card("chat", {}, fallback_text="Fallback") == "created"
    request = rest_client.im.v1.message.create.call_args.args[0]
    assert request.body.msg_type == "text"
    assert json.loads(request.body.content) == {"text": "Fallback"}
    assert await adapter.update_card("card", {}) is False
    rest_client.im.v1.message.patch.assert_not_called()


@pytest.mark.parametrize("kind", ["image", "file"])
async def test_download_uses_sdk_resource_request(adapter, rest_client, kind):
    rest = rest_client.im.v1
    rest.message_resource.get.return_value.file = io.BytesIO(b"sample")
    attachment = IncomingAttachment(
        filename="attachment", attachment_type=kind, message_id="msg", platform_key="resource"
    )
    assert await adapter.download_attachment(attachment) == b"sample"
    request = rest.message_resource.get.call_args.args[0]
    assert request.type == kind
    assert request.paths == {"message_id": "msg", "file_key": "resource"}
    assert rest.message_resource.get.return_value.file.closed


def _frame(event_type, event):
    frame = Frame(SeqID=0, LogID=0, service=0, method=1)
    for key, value in (
        (HEADER_MESSAGE_ID, "example"),
        (HEADER_TRACE_ID, "trace"),
        (HEADER_TYPE, "event"),
        (HEADER_SUM, "1"),
        (HEADER_SEQ, "0"),
    ):
        header = frame.headers.add()
        header.key = key
        header.value = value
    frame.payload = json.dumps(
        {"schema": "2.0", "header": {"event_type": event_type}, "event": event}
    ).encode()
    return frame


async def test_sdk_websocket_dispatcher_and_lifecycle(adapter, monkeypatch):
    main_loop = asyncio.get_running_loop()
    main_thread = threading.get_ident()
    original_sdk_loop = ws_client.loop
    received = main_loop.create_future()
    acknowledged = main_loop.create_future()
    card = build_help_card(is_owner=False)
    action_handler = AsyncMock(
        return_value=CardActionAck(toast_type="success", toast_content="OK", updated_card=card)
    )

    async def on_message(message):
        assert asyncio.get_running_loop() is main_loop
        received.set_result(message)

    async def connect(client):
        assert threading.current_thread().daemon
        assert threading.get_ident() != main_thread
        assert asyncio.get_running_loop() is ws_client.loop
        assert client._cache._cron.get_loop() is ws_client.loop
        await client._handle_data_frame(_frame("im.message.receive_v1", _message_event()))
        await client._handle_data_frame(_frame("card.action.trigger", _card_event()))

    async def write_message(_client, wire):
        frame = Frame()
        frame.ParseFromString(wire)
        response = json.loads(frame.payload)
        assert response["code"] == 200
        if response.get("data"):
            result = json.loads(base64.b64decode(response["data"]))
            main_loop.call_soon_threadsafe(acknowledged.set_result, result)

    monkeypatch.setattr(lark.ws.Client, "_connect", connect)
    monkeypatch.setattr(lark.ws.Client, "_write_message", write_message)
    adapter.set_handlers(on_message, action_handler)
    await adapter.start()
    try:
        message = await asyncio.wait_for(received, timeout=3)
        response = await asyncio.wait_for(acknowledged, timeout=3)
        assert message.channel_key == "feishu:dm:chat"
        assert adapter._bot_open_id == "bot"
        assert response["toast"] == {"type": "success", "content": "OK"}
        assert response["card"] == {"type": "raw", "data": card}
        action = action_handler.await_args.args[0]
        assert action == CardActionEvent(
            platform="feishu",
            chat_id="chat",
            channel_key="feishu:dm:chat",
            open_message_id="card",
            operator_id="sender",
            action="stop_run",
            value={"action": "stop_run", "thread_id": "thread"},
            token="example",
        )
    finally:
        await adapter.stop()
    assert adapter._ws_thread is None
    assert ws_client.loop is original_sdk_loop


async def test_card_callback_timeout_acknowledges_and_handler_continues(adapter, monkeypatch):
    monkeypatch.setattr(feishu, "_CALLBACK_TIMEOUT", 0.02)
    adapter._loop = asyncio.get_running_loop()
    release = asyncio.Event()
    finished = asyncio.Event()

    async def slow_handler(_action):
        await release.wait()
        finished.set()
        return CardActionAck()

    adapter.set_handlers(AsyncMock(), slow_handler)
    payload = P2CardActionTrigger({"event": _card_event()})
    response = await asyncio.wait_for(
        asyncio.to_thread(adapter._receive_card_action, payload), timeout=1
    )
    assert isinstance(response, P2CardActionTriggerResponse)
    assert response.toast.type == "info"
    assert response.toast.content == "正在处理中..."
    assert response.card is None
    release.set()
    await asyncio.wait_for(finished.wait(), timeout=1)


async def test_malformed_card_action_still_gets_toast(adapter):
    adapter._loop = asyncio.get_running_loop()
    handler = AsyncMock()
    adapter.set_handlers(AsyncMock(), handler)
    response = await asyncio.to_thread(adapter._receive_card_action, P2CardActionTrigger())
    assert isinstance(response, P2CardActionTriggerResponse)
    assert response.toast.type == "warning"
    handler.assert_not_awaited()


async def test_card_action_resolves_chat_type_after_restart(adapter, rest_client):
    adapter._loop = asyncio.get_running_loop()
    chat_lookup = rest_client.im.v1.chat.get
    chat_lookup.return_value = GetChatResponse({"code": 0, "data": {"chat_mode": "p2p"}})
    handler = AsyncMock(return_value=CardActionAck(toast_type="success"))
    adapter.set_handlers(AsyncMock(), handler)
    event = P2CardActionTrigger({"event": _card_event()})
    for _ in range(2):
        response = await asyncio.to_thread(adapter._receive_card_action, event)
        assert response.toast.type == "success"
        assert handler.await_args.args[0].channel_key == "feishu:dm:chat"
    chat_lookup.assert_called_once()


async def test_card_action_with_unknown_chat_type_returns_toast(adapter, rest_client):
    adapter._loop = asyncio.get_running_loop()
    rest_client.im.v1.chat.get.return_value = GetChatResponse({"code": 1})
    handler = AsyncMock()
    adapter.set_handlers(AsyncMock(), handler)
    event = P2CardActionTrigger({"event": _card_event()})
    response = await asyncio.to_thread(adapter._receive_card_action, event)
    assert response.toast.type == "warning"
    handler.assert_not_awaited()
