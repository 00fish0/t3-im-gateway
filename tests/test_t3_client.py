import json
from unittest.mock import AsyncMock

import httpx
import pytest

from t3_im_gateway.config import T3Config
from t3_im_gateway.models import IncomingAttachment
from t3_im_gateway.t3_client import T3Client, T3ClientError


def rpc(payload, result, *, headers=None, sse=False):
    envelope = {"jsonrpc": "2.0", "id": payload["id"], "result": result}
    if sse:
        return httpx.Response(
            200, headers={**(headers or {}), "Content-Type": "text/event-stream"},
            text=': heartbeat\n\ndata: {"jsonrpc":"2.0","method":"notifications/progress"}\n\n'
                 f"event: message\ndata: {json.dumps(envelope)}\n\n",
        )
    return httpx.Response(200, json=envelope, headers=headers)


def initialize(payload, session="fixture-session", *, sse=False):
    return rpc(payload, {"protocolVersion": "2025-03-26"}, headers={"Mcp-Session-Id": session}, sse=sse)


async def test_initialize_session_headers_and_json_sse_tool_results():
    seen = []

    def handler(request):
        payload = json.loads(request.content)
        seen.append(payload["method"])
        assert request.headers["Authorization"] == "Bearer fixture-token"
        assert request.headers["Accept"] == "application/json, text/event-stream"
        if payload["method"] == "initialize":
            assert "Mcp-Session-Id" not in request.headers
            return initialize(payload, sse=True)
        assert request.headers["Mcp-Session-Id"] == "fixture-session"
        assert request.headers["MCP-Protocol-Version"] == "2025-03-26"
        if payload["method"] == "notifications/initialized":
            assert "id" not in payload
            return httpx.Response(202)
        name = payload["params"]["name"]
        if name == "t3_project_list":
            assert payload["params"]["arguments"] == {"limit": 50}
            return rpc(payload, {"structuredContent": {"projects": [{"id": "project", "title": "Inbox"}]}})
        assert name == "t3_thread_send"
        assert payload["params"]["arguments"] == {
            "threadId": "thread", "message": "Hello", "freshContext": True, "mode": "auto",
        }
        return rpc(payload, {"content": [{"text": '{"runId":"run"}'}]}, sse=True)

    async with T3Client(T3Config(token="fixture-token"), httpx.MockTransport(handler)) as client:
        assert (await client.list_projects())[0].title == "Inbox"
        result = await client.send_message(thread_id="thread", message="Hello", fresh_context=True)
        assert result == {"runId": "run"}
    assert seen == ["initialize", "notifications/initialized", "tools/call", "tools/call"]


@pytest.mark.parametrize("expiry", ["http", "rpc"])
async def test_session_expiry_reinitializes_once(expiry):
    session_count = 0
    calls = 0

    def handler(request):
        nonlocal session_count, calls
        payload = json.loads(request.content)
        method = payload["method"]
        if method == "initialize":
            session_count += 1
            return initialize(payload, f"fixture-session-{session_count}")
        if method == "notifications/initialized":
            return httpx.Response(202)
        calls += 1
        assert request.headers["Mcp-Session-Id"] == f"fixture-session-{session_count}"
        if calls == 1:
            if expiry == "http":
                return httpx.Response(404)
            return httpx.Response(200, json={
                "jsonrpc": "2.0", "id": payload["id"], "error": {"code": -32000, "message": "Invalid session"},
            })
        return rpc(payload, {"structuredContent": {"ok": True}})

    async with T3Client(T3Config(), httpx.MockTransport(handler)) as client:
        assert await client.call_tool("example", {}) == {"ok": True}
    assert calls == session_count == 2


@pytest.mark.parametrize("error_kind", ["rpc", "tool", "expired_twice"])
async def test_clear_errors_and_retry_limit(error_kind):
    calls = 0

    def handler(request):
        nonlocal calls
        payload = json.loads(request.content)
        if payload["method"] == "initialize":
            return initialize(payload)
        if payload["method"] == "notifications/initialized":
            return httpx.Response(202)
        calls += 1
        if error_kind == "rpc":
            return httpx.Response(200, json={
                "jsonrpc": "2.0", "id": payload["id"], "error": {"code": -32602, "message": "Bad parameters"},
            })
        if error_kind == "tool":
            return rpc(payload, {"isError": True, "content": [{"text": "Tool refused request"}]})
        return httpx.Response(404)

    async with T3Client(T3Config(), httpx.MockTransport(handler)) as client:
        with pytest.raises(T3ClientError, match="Bad parameters|Tool refused request|session expired"):
            await client.call_tool("example", {})
    assert calls == (2 if error_kind == "expired_twice" else 1)


@pytest.mark.parametrize("absolute", [False, True])
async def test_upload_posts_raw_bytes_then_sends_attachment_metadata(absolute):
    observed = []
    mime_type = "application/octet-stream"

    def handler(request):
        assert request.headers["Authorization"] == "Bearer fixture-token"
        if request.url.path == "/uploads/asset":
            observed.append("upload")
            assert request.content == b"\x00fixture\xff"
            assert request.headers["Content-Type"] == mime_type
            return httpx.Response(201)
        payload = json.loads(request.content)
        if payload["method"] == "initialize":
            return initialize(payload)
        if payload["method"] == "notifications/initialized":
            return httpx.Response(202)
        name = payload["params"]["name"]
        observed.append(name)
        arguments = payload["params"]["arguments"]
        metadata = {"name": "example.bin", "mimeType": mime_type, "sizeBytes": 9, "type": "file"}
        if name == "t3_attachment_prepare_upload":
            assert arguments == {"upload": metadata}
            url = {"uploadUrl": "http://localhost/uploads/asset"} if absolute else {"relativeUrl": "/uploads/asset"}
            return rpc(payload, {"structuredContent": {"attachmentId": "asset", **url}})
        assert arguments == {
            "threadId": "thread", "message": "See attached", "attachments": [{"id": "asset", **metadata}],
        }
        return rpc(payload, {"structuredContent": {"runId": "run"}})

    async with T3Client(T3Config(token="fixture-token"), httpx.MockTransport(handler)) as client:
        assert await client.upload_and_send_attachments(
            thread_id="thread", attachments=[IncomingAttachment(filename="example.bin", data=b"\x00fixture\xff")],
            message="See attached", client_request_id="fixture-request",
        ) == {"runId": "run"}
    assert observed == ["t3_attachment_prepare_upload", "upload", "t3_thread_send_attachments"]


async def test_pending_and_assistant_reply_wrappers(monkeypatch):
    async with T3Client(T3Config()) as client:
        tool = AsyncMock(side_effect=[
            {"requestIds": ["pending"]},
            {"request": {"params": {"questions": [
                {"id": "choice", "question": "Choose one", "options": [{"label": "Yes"}, {"label": "No"}]},
            ]}}},
            {"thread": {"threadId": "thread", "title": "Example"}, "items": [
                {"createdBy": "agent", "type": "assistant_message", "text": "Newer run", "runId": "other"},
                {"createdBy": "agent", "type": "tool_call", "text": "Tool", "runId": "run"},
                {"createdBy": "agent", "type": "assistant_message", "text": "Answer", "runId": "run"},
            ]},
        ])
        monkeypatch.setattr(client, "call_tool", tool)
        assert await client.list_pending_requests("thread") == ["pending"]
        question = await client.read_pending_request("thread", "pending")
        assert question.questions[0].key == "choice"
        assert question.questions[0].options == ["Yes", "No"]
        thread, reply = await client.get_latest_assistant_reply("thread", "run")
        assert thread.title == "Example"
        assert reply == "Answer"


async def test_cli_launch_and_send_for_auto_mode(monkeypatch):
    calls = []

    class FakeProc:
        def __init__(self, payload: bytes, returncode: int = 0):
            self._payload = payload
            self.returncode = returncode

        async def communicate(self, stdin_bytes=None):
            calls.append(stdin_bytes)
            return self._payload, b""

        def kill(self):
            pass

    commands = []

    async def fake_exec(*cmd, **_kwargs):
        commands.append(cmd)
        if "start" in cmd:
            return FakeProc(b'{"threadId":"mcp:cli-1","projectId":"proj-1","runId":"run-1"}')
        return FakeProc(b'{"threadId":"mcp:cli-1","runId":"run-2","status":"queued"}')

    monkeypatch.setattr("asyncio.create_subprocess_exec", fake_exec)
    cfg = T3Config(cli_path="/usr/local/bin/t3", cli_base_dir="/tmp/t3-home")
    async with T3Client(cfg) as client:
        launched = await client.launch_thread(
            title="Inbox",
            project_id="proj-1",
            message="Hello auto",
            runtime_mode="auto",
            provider="provider-a",
            model="example-model",
        )
        assert launched["threadId"] == "mcp:cli-1"
        assert launched["status"] == "running"
        assert commands[0] == (
            "/usr/local/bin/t3", "thread", "start", "--base-dir", "/tmp/t3-home",
            "--title", "Inbox", "--provider", "provider-a", "--model", "example-model",
            "--json", "proj-1", "-",
        )
        assert calls[0] == b"Hello auto"

        sent = await client.send_message(thread_id="mcp:cli-1", message="Follow up")
        assert sent["runId"] == "run-2"
        assert commands[1] == (
            "/usr/local/bin/t3", "thread", "send", "--base-dir", "/tmp/t3-home",
            "--json", "mcp:cli-1", "-",
        )
        assert calls[1] == b"Follow up"
