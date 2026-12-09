import asyncio
import base64
import json
import stat
from unittest.mock import AsyncMock

import httpx
import pytest

from t3_im_gateway.adapters.weixin import WeixinAdapter, weixin_qr_login
from t3_im_gateway.config import WeixinConfig
from t3_im_gateway.models import ChatType, Platform

_BASE_INFO = {"channel_version": "t3-im-gateway/0.1.0"}


def assert_bot_headers(request):
    assert request.headers["Authorization"] == "Bearer example-token"
    assert request.headers["AuthorizationType"] == "ilink_bot_token"
    assert request.headers["Content-Type"] == "application/json"
    uin = base64.b64decode(request.headers["X-WECHAT-UIN"], validate=True)
    assert uin.isdigit()
    assert 0 <= int(uin) < 2**32


@pytest.mark.parametrize("message_key", ["msgs", "msg_list"])
async def test_poll_normalizes_messages_and_persists_peer_context(tmp_path, message_key):
    context_file = tmp_path / "context_tokens.json"
    cursor_file = tmp_path / "get_updates.buf"
    context_file.write_text('{"other-peer":"other-context"}', encoding="utf-8")
    cursor_file.write_text("old-cursor", encoding="utf-8")

    def transport(request):
        assert_bot_headers(request)
        assert request.method == "POST"
        assert request.url.path == "/ilink/bot/getupdates"
        assert json.loads(request.content) == {
            "get_updates_buf": "old-cursor",
            "base_info": _BASE_INFO,
        }
        return httpx.Response(200, json={
            "ret": 0,
            "get_updates_buf": "new-cursor",
            message_key: [
                None,
                {"from_user_id": "example-account", "message_type": 1, "context_token": "bot"},
                {"from_user_id": "bot-peer", "message_type": 2, "context_token": "bot"},
                {
                    "from_user_id": "example-peer",
                    "message_id": 42,
                    "context_token": "example-context",
                    "item_list": [
                        {"text_item": {"text": "你好"}},
                        {"image_item": {}},
                        {"text_item": {"text": "Second line"}},
                    ],
                },
            ],
        })

    adapter = WeixinAdapter(
        WeixinConfig(token="example-token", account_id="example-account"),
        state_dir=tmp_path,
        transport=httpx.MockTransport(transport),
    )

    async def receive(message):
        # A reply can be sent using the context before the inbound handler returns.
        assert json.loads(context_file.read_text())["example-peer"] == "example-context"

    handler = AsyncMock(side_effect=receive)
    adapter.set_handlers(handler)
    try:
        await adapter._poll_once()
    finally:
        await adapter.stop()

    handler.assert_awaited_once()
    message = handler.await_args.args[0]
    assert message.platform == Platform.WEIXIN
    assert message.chat_type == ChatType.DM
    assert message.chat_id == message.sender_id == "example-peer"
    assert message.channel_key == "weixin:dm:example-peer"
    assert message.message_id == "42"
    assert message.text == "你好\nSecond line"
    assert message.context_token == "example-context"
    assert json.loads(context_file.read_text()) == {
        "example-peer": "example-context",
        "other-peer": "other-context",
    }
    assert cursor_file.read_text() == "new-cursor"
    assert stat.S_IMODE(context_file.stat().st_mode) == 0o600
    assert stat.S_IMODE(cursor_file.stat().st_mode) == 0o600


async def test_poll_recovers_from_network_and_server_errors(tmp_path, monkeypatch):
    seen = []
    delays = []

    def transport(request):
        seen.append(request.url.path)
        if len(seen) == 1:
            raise httpx.ConnectError("simulated disconnect", request=request)
        if len(seen) == 2:
            return httpx.Response(503)
        return httpx.Response(200, json={"get_updates_buf": "recovered"})

    async def sleep(delay):
        delays.append(delay)
        if delay == 0:
            raise asyncio.CancelledError

    monkeypatch.setattr("t3_im_gateway.adapters.weixin.asyncio.sleep", sleep)
    adapter = WeixinAdapter(
        WeixinConfig(token="example-token"),
        state_dir=tmp_path,
        transport=httpx.MockTransport(transport),
    )
    try:
        with pytest.raises(asyncio.CancelledError):
            await adapter._poll_loop()
    finally:
        await adapter.stop()
    assert seen == ["/ilink/bot/getupdates"] * 3
    assert delays == [1, 2, 0]
    assert (tmp_path / "get_updates.buf").read_text() == "recovered"


async def test_outbound_chunks_plain_text_and_uses_each_peers_context(tmp_path):
    (tmp_path / "context_tokens.json").write_text(
        '{"example-peer":"example-context","other-peer":"other-context"}'
    )
    requests = []

    def transport(request):
        assert_bot_headers(request)
        assert request.method == "POST"
        assert request.url.path == "/ilink/bot/sendmessage"
        payload = json.loads(request.content)
        assert payload["base_info"] == _BASE_INFO
        requests.append((asyncio.get_running_loop().time(), payload["msg"]))
        return httpx.Response(200, json={})

    adapter = WeixinAdapter(
        WeixinConfig(token="example-token", max_chunk_chars=18, send_min_interval_sec=0.02),
        state_dir=tmp_path,
        transport=httpx.MockTransport(transport),
    )
    try:
        assert await adapter.send_text("unknown-peer", "Do not redirect") is None
        assert not requests
        message_id = await adapter.send_text(
            "example-peer",
            "# Title\n\n| A | B |\n| --- | --- |\n| x | y |\n\n```py\nprint('ok')\n```",
        )
        await adapter.send_text("other-peer", "Other message")
    finally:
        await adapter.stop()

    assert len(requests) == 3
    first_time, first = requests[0]
    second_time, second = requests[1]
    assert second_time - first_time >= 0.019
    assert [message["item_list"][0]["text_item"]["text"] for _, message in requests] == [
        "Title\n\nA · B\nx · y",
        "print('ok')",
        "Other message",
    ]
    assert first == {
        "from_user_id": "",
        "to_user_id": "example-peer",
        "client_id": first["client_id"],
        "message_type": 2,
        "message_state": 2,
        "context_token": "example-context",
        "item_list": [{"type": 1, "text_item": {"text": "Title\n\nA · B\nx · y"}}],
    }
    assert message_id == second["client_id"] != first["client_id"]
    assert requests[2][1]["context_token"] == "other-context"


async def test_retries_burst_throttle_with_same_client_id(tmp_path, monkeypatch):
    (tmp_path / "context_tokens.json").write_text('{"example-peer":"example-context"}')
    messages = []

    def transport(request):
        messages.append(json.loads(request.content)["msg"])
        return httpx.Response(200, json={"ret": -2} if len(messages) < 3 else {"msg_id": "sent"})

    sleep = AsyncMock()
    monkeypatch.setattr("t3_im_gateway.adapters.weixin.asyncio.sleep", sleep)
    adapter = WeixinAdapter(
        WeixinConfig(token="example-token", send_min_interval_sec=0),
        state_dir=tmp_path,
        transport=httpx.MockTransport(transport),
    )
    try:
        assert await adapter.send_text("example-peer", "hello") == "sent"
    finally:
        await adapter.stop()
    assert messages == [messages[0]] * 3
    assert [call.args for call in sleep.await_args_list] == [(1,), (2,)]


async def test_qr_login_refreshes_expired_code_and_returns_config():
    codes = []

    def transport(request):
        if request.url.path.endswith("/get_bot_qrcode"):
            assert request.method == "POST"
            assert request.url.params["bot_type"] == "3"
            assert json.loads(request.content) == {"local_token_list": []}
            assert "Authorization" not in request.headers
            number = len(codes) + 1
            return httpx.Response(200, json={
                "qrcode": f"qr-{number}", "qrcode_img_content": f"https://example.test/qr-{number}"
            })
        assert request.method == "GET"
        assert request.url.path == "/ilink/bot/get_qrcode_status"
        if request.url.params["qrcode"] == "qr-1":
            return httpx.Response(200, json={"status": "expired"})
        assert request.url.params["qrcode"] == "qr-2"
        return httpx.Response(200, json={
            "status": "confirmed",
            "bot_token": "example-token",
            "ilink_bot_id": "example-account",
            "ilink_user_id": "example-owner",
            "baseurl": "https://example.test",
        })

    result = await weixin_qr_login(
        on_qrcode=codes.append, poll_interval_sec=0, transport=httpx.MockTransport(transport)
    )
    assert codes == ["https://example.test/qr-1", "https://example.test/qr-2"]
    assert result == {
        "token": "example-token",
        "account_id": "example-account",
        "owner_id": "example-owner",
        "base_url": "https://example.test",
    }
