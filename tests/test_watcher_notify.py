import asyncio
import json
import socket
import stat
import tempfile
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from t3_im_gateway.adapters.base import IMAdapter
from t3_im_gateway.config import GatewayConfig
from t3_im_gateway.models import (
    ChatType,
    NotifyRequest,
    PendingQuestion,
    PendingQuestionItem,
    Platform,
    RouteBinding,
    T3Thread,
    TrackedRun,
)
from t3_im_gateway.notify import NotifyServer, cli_main, send_notify
from t3_im_gateway.state import StateStore
from t3_im_gateway.watcher import T3Watcher


@pytest.fixture
def state(tmp_path):
    store = StateStore(tmp_path / "state.db")
    try:
        yield store
    finally:
        store.close()


def tracked_run(platform, **overrides):
    fields = {
        "platform": platform,
        "channel_key": f"{platform.value}:dm:example-chat",
        "chat_id": "example-chat",
        "thread_id": "example-thread",
        "thread_title": "Example",
        "run_id": "example-run",
        "reply_to_message_id": "example-inbound",
    }
    return TrackedRun(**(fields | overrides))


def adapter_mock():
    adapter = Mock(spec=IMAdapter)
    adapter.send_card.return_value = "example-card"
    adapter.send_text.return_value = "example-text"
    return adapter


def pending_client(requests):
    client = Mock()
    client.read_thread = AsyncMock(return_value={
        "thread": {"status": "waiting", "pendingRequestCount": len(requests)}
    })
    client.list_pending_requests = AsyncMock(return_value=requests)

    async def question(thread_id, request_id):
        return PendingQuestion(
            thread_id=thread_id,
            request_id=request_id,
            questions=[PendingQuestionItem(question="Which job?", options=["First", "Second"])],
        )

    client.read_pending_request = AsyncMock(side_effect=question)
    return client


async def test_watcher_weixin_pending_is_numbered_and_sent_once(state):
    run = state.add_tracked_run(tracked_run(Platform.WEIXIN))
    adapter = adapter_mock()
    client = pending_client(["request-one"])
    watcher = T3Watcher(GatewayConfig(), client, state, {Platform.WEIXIN: adapter})
    await asyncio.gather(watcher.poll_once(), watcher.poll_once())

    client.read_thread.assert_awaited_with(run.thread_id, limit=10)
    client.read_pending_request.assert_awaited_once_with(run.thread_id, "request-one")
    adapter.send_text.assert_awaited_once()
    chat_id, text = adapter.send_text.await_args.args
    assert chat_id == run.chat_id
    assert "Which job?\n1. First\n2. Second" in text
    assert state.get_latest_pending_run(run.channel_key).pending_request_id == "request-one"

    client.list_pending_requests.return_value = ["request-two"]
    await watcher.poll_once()
    assert adapter.send_text.await_count == 2
    assert state.get_latest_pending_run(run.channel_key).pending_request_id == "request-two"


async def test_watcher_feishu_pending_card_contains_request_actions(state):
    run = state.add_tracked_run(tracked_run(Platform.FEISHU))
    adapter = adapter_mock()
    watcher = T3Watcher(
        GatewayConfig(), pending_client(["request-one"]), state, {Platform.FEISHU: adapter}
    )
    await watcher.poll_once()

    adapter.send_card.assert_awaited_once()
    chat_id, card = adapter.send_card.await_args.args
    assert chat_id == run.chat_id
    assert card["schema"] == "2.0"
    assert '"action": "answer_pending"' in json.dumps(card)
    assert '"request_id": "request-one"' in json.dumps(card)
    adapter.send_text.assert_not_awaited()


@pytest.mark.parametrize("update_succeeds", [True, False])
async def test_watcher_terminal_uses_tracked_run_and_feishu_binding(state, update_succeeds):
    run = state.add_tracked_run(tracked_run(Platform.FEISHU, status_message_id="old-status-card"))
    state.upsert_binding(RouteBinding(
        channel_key=run.channel_key,
        chat_type=ChatType.DM,
        chat_id=run.chat_id,
        platform=run.platform,
        role_scope="owner",
        inbox_thread_id=run.thread_id,
    ))
    client = Mock()
    client.read_thread = AsyncMock(return_value={
        "thread": {"status": "running", "activeRunId": "newer-run"},
        "recentRuns": [{"runId": "example-run", "status": "completed"}],
    })
    client.get_latest_assistant_reply = AsyncMock(return_value=(
        T3Thread(thread_id=run.thread_id, title="Example", link="https://example.test/thread"),
        "The tracked run finished.",
    ))
    adapter = adapter_mock()
    adapter.update_card.return_value = update_succeeds
    watcher = T3Watcher(GatewayConfig(), client, state, {Platform.FEISHU: adapter})

    with_change = Mock(wraps=state.update_tracked_run)
    state.update_tracked_run = with_change
    await watcher.poll_once()
    await watcher.poll_once()

    client.get_latest_assistant_reply.assert_awaited_once_with(run.thread_id, run_id=run.run_id)
    adapter.update_card.assert_awaited_once()
    message_id, card = adapter.update_card.await_args.args
    assert message_id == "old-status-card"
    card_json = json.dumps(card)
    assert "The tracked run finished." in card_json
    assert '"action": "toggle_sync"' in card_json
    assert "go_inbox" not in card_json and "done_thread" not in card_json
    if update_succeeds:
        adapter.send_card.assert_not_awaited()
    else:
        adapter.send_card.assert_awaited_once()
        assert adapter.send_card.await_args.args == (run.chat_id, card)
    with_change.assert_called_once()
    saved = with_change.call_args.args[0]
    assert saved.last_status == "completed"
    assert saved.notified_terminal
    assert saved.status_message_id == ("old-status-card" if update_succeeds else "example-card")
    assert state.list_active_tracked_runs() == []


async def test_watcher_continues_after_thread_read_error(state):
    state.add_tracked_run(tracked_run(Platform.WEIXIN, thread_id="unavailable-thread"))
    run = state.add_tracked_run(tracked_run(Platform.WEIXIN))
    client = Mock()
    client.read_thread = AsyncMock(side_effect=[
        OSError("T3 temporarily unavailable"), {"status": "rolled_back"}
    ])
    client.get_latest_assistant_reply = AsyncMock(
        return_value=(T3Thread(thread_id=run.thread_id, title="Example"), "Rolled back safely.")
    )
    adapter = adapter_mock()
    watcher = T3Watcher(GatewayConfig(), client, state, {Platform.WEIXIN: adapter})
    await watcher.poll_once()

    adapter.send_text.assert_awaited_once_with(
        run.chat_id, "Example — rolled_back\n\nRolled back safely.", reply_to="example-inbound"
    )
    assert [entry.thread_id for entry in state.list_active_tracked_runs()] == ["unavailable-thread"]


async def test_watcher_auto_watches_spawned_thread_from_owner_inbox_and_delivers_result(state):
    inbox_run = state.add_tracked_run(tracked_run(
        Platform.FEISHU, thread_id="inbox-thread", thread_title="飞书收件箱",
        run_id="inbox-run-1", status_message_id="inbox-status-card",
    ))
    state.upsert_binding(RouteBinding(
        channel_key=inbox_run.channel_key,
        chat_type=ChatType.DM,
        chat_id=inbox_run.chat_id,
        platform=Platform.FEISHU,
        role_scope="owner",
        active_thread_id="inbox-thread",
        inbox_thread_id="inbox-thread",
    ))
    client = Mock()
    client.read_thread = AsyncMock(side_effect=[
        {"thread": {"status": "completed", "latestRunId": "inbox-run-1"}},
        {"thread": {"status": "completed", "title": "Deep Bugfix", "latestRunId": "work-run-1"}},
    ])
    client.get_latest_assistant_reply = AsyncMock(side_effect=[
        (T3Thread(thread_id="inbox-thread", title="飞书收件箱"), "已新开线程处理该工程任务。"),
        (
            T3Thread(
                thread_id="work-thread-1",
                title="Deep Bugfix",
                project_title="Work",
                link="[Deep Bugfix](t3-thread://v2/env/work-thread-1)",
            ),
            "根因已定位并修复完成。",
        ),
    ])
    client.get_launched_threads = AsyncMock(return_value=[
        T3Thread(
            thread_id="work-thread-1",
            title="Deep Bugfix",
            project_id="proj-work",
            project_title="Work",
            active_run_id="work-run-1",
            status="running",
        )
    ])
    adapter = adapter_mock()
    adapter.update_card.return_value = True
    watcher = T3Watcher(GatewayConfig(), client, state, {Platform.FEISHU: adapter})

    # First poll: Inbox finishes and auto-registers the spawned thread for tracking.
    await watcher.poll_once()
    client.get_launched_threads.assert_awaited_once_with("inbox-thread", run_id="inbox-run-1")
    active = state.list_active_tracked_runs()
    assert len(active) == 1
    assert active[0].thread_id == "work-thread-1"
    assert active[0].origin == "auto_watch"
    inbox_card_json = json.dumps(adapter.update_card.await_args.args[1], ensure_ascii=False)
    assert '"action": "use_thread"' in inbox_card_json
    assert '"thread_id": "work-thread-1"' in inbox_card_json

    # Second poll: Spawned thread finishes and delivers its result card while focus stayed in Inbox.
    await watcher.poll_once()
    assert state.list_active_tracked_runs() == []
    adapter.send_card.assert_awaited_once()
    spawned_card_json = json.dumps(adapter.send_card.await_args.args[1], ensure_ascii=False)
    assert "根因已定位并修复完成" in spawned_card_json
    assert "切换继续聊" in spawned_card_json
    assert '"action": "done_thread"' in spawned_card_json


async def test_watcher_does_not_auto_watch_from_group_or_guest_inbox(state):
    group_run = state.add_tracked_run(tracked_run(
        Platform.FEISHU, channel_key="feishu:group:g1", chat_id="g1",
        thread_id="group-inbox", run_id="g-run-1",
    ))
    state.upsert_binding(RouteBinding(
        channel_key=group_run.channel_key,
        chat_type=ChatType.GROUP,
        chat_id="g1",
        platform=Platform.FEISHU,
        role_scope="group",
        active_thread_id="group-inbox",
        inbox_thread_id="group-inbox",
    ))
    client = Mock()
    client.read_thread = AsyncMock(return_value={"thread": {"status": "completed"}})
    client.get_latest_assistant_reply = AsyncMock(return_value=(
        T3Thread(thread_id="group-inbox", title="群聊"), "已处理",
    ))
    client.get_launched_threads = AsyncMock(return_value=[
        T3Thread(thread_id="private-work", title="Secret", active_run_id="r1")
    ])
    adapter = adapter_mock()
    watcher = T3Watcher(GatewayConfig(), client, state, {Platform.FEISHU: adapter})
    await watcher.poll_once()
    client.get_launched_threads.assert_not_awaited()
    assert state.list_active_tracked_runs() == []


@pytest.fixture
def short_sock(tmp_path):
    if len(str(tmp_path / "n.sock")) < 100:
        yield tmp_path / "n.sock"
        return
    base = Path(__file__).resolve().parent.parent / ".pytest_cache"
    base.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=base, prefix="s-") as d:
        yield Path(d) / "n.sock"


async def test_notify_supports_json_lines_and_http_with_owner_only_destinations(short_sock, state):
    socket_path = short_sock
    # Simulate a previous gateway exiting without unlinking the socket.
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stale:
        stale.bind(str(socket_path))
    state.set_meta("owner_feishu_dm_chat_id", "learned-feishu-owner")
    state.set_meta("owner_weixin_dm_chat_id", "learned-weixin-owner")
    config = GatewayConfig(
        notify={"socket_path": str(socket_path)},
        feishu={"owner_dm_chat_id": "configured-feishu-owner"},
        weixin={"owner_ids": []},
    )
    feishu, weixin = adapter_mock(), adapter_mock()
    server = NotifyServer(config, state, {Platform.FEISHU: feishu, Platform.WEIXIN: weixin})
    request = NotifyRequest(channel="all", title="Build passed", body="Details", level="success")

    await server.start()
    try:
        assert stat.S_IMODE(socket_path.stat().st_mode) == 0o600
        result = await send_notify(socket_path, request)
        assert result["ok"]
        assert result["results"] == {
            "feishu": {"ok": True, "message_id": "example-card"},
            "weixin": {"ok": True, "message_id": "example-text"},
        }
        assert feishu.send_card.await_args.args[0] == "configured-feishu-owner"
        assert feishu.send_card.await_args.args[1]["header"]["template"] == "green"
        weixin.send_text.assert_awaited_once_with("learned-weixin-owner", "Build passed\n\nDetails")

        reader, writer = await asyncio.open_unix_connection(socket_path)
        try:
            # Extra route-like fields in valid JSON can never override the owner target.
            body = json.dumps({
                "channel": "feishu", "title": "Build passed", "body": "已完成", "chat_id": "guest"
            }, ensure_ascii=False).encode()
            writer.write(
                b"POST /notify HTTP/1.1\r\nHost: localhost\r\n"
                + f"Content-Length: {len(body)}\r\n\r\n".encode()
                + body
            )
            await writer.drain()
            response = await reader.read()
        finally:
            writer.close()
            await writer.wait_closed()
        head, payload = response.split(b"\r\n\r\n", 1)
        assert head.startswith(b"HTTP/1.1 200 OK")
        assert f"Content-Length: {len(payload)}".encode() in head
        assert json.loads(payload)["ok"]
        assert feishu.send_card.await_args.args[0] == "configured-feishu-owner"
        assert feishu.send_card.await_count == 2
        assert weixin.send_text.await_count == 1
    finally:
        await server.stop()
    assert not socket_path.exists()


async def test_notify_rejects_unknown_channel_and_missing_owner_without_fanout(short_sock, state):
    config = GatewayConfig(
        notify={"socket_path": str(short_sock)},
        weixin={"owner_ids": ["", "secondary-owner"], "guest_ids": ["guest"]},
    )
    state.set_meta("owner_feishu_dm_chat_id", "learned-feishu-owner")
    feishu, weixin = adapter_mock(), adapter_mock()
    server = NotifyServer(config, state, {Platform.FEISHU: feishu, Platform.WEIXIN: weixin})
    await server.start()
    try:
        for channel in ("guest", "weixin"):
            result = await send_notify(
                server.socket_path, NotifyRequest(channel=channel, title="Hello", body="Details")
            )
            assert not result["ok"]
    finally:
        await server.stop()
    feishu.send_card.assert_not_called()
    feishu.send_text.assert_not_called()
    weixin.send_text.assert_not_called()


def test_notify_cli_serializes_request_and_reports_failure(tmp_path, monkeypatch, capsys):
    async def send(path, request):
        assert path == tmp_path / "notify.sock"
        assert request == NotifyRequest(
            channel="weixin",
            title="Build",
            body="Details",
            thread_id="thread",
            thread_link="https://example.test/thread",
            level="warning",
        )
        return {"ok": False, "error": "Delivery failed"}

    monkeypatch.setattr("t3_im_gateway.notify.send_notify", send)
    assert cli_main([
        "--socket", str(tmp_path / "notify.sock"),
        "--channel", "weixin",
        "--title", "Build",
        "--body", "Details",
        "--thread-id", "thread",
        "--thread-link", "https://example.test/thread",
        "--level", "warning",
    ]) == 1
    assert json.loads(capsys.readouterr().out)["error"] == "Delivery failed"
