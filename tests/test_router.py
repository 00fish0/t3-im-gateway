import sys
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, create_autospec

import pytest

from t3_im_gateway.adapters.base import IMAdapter
from t3_im_gateway.config import GatewayConfig
from t3_im_gateway.models import (
    BindMode,
    CardActionEvent,
    ChatType,
    IncomingAttachment,
    IncomingMessage,
    PendingQuestion,
    PendingQuestionItem,
    Platform,
    T3Project,
    T3Thread,
    make_channel_key,
)
from t3_im_gateway.policy import PolicyEngine
from t3_im_gateway.router import MessageRouter
from t3_im_gateway.state import StateStore
from t3_im_gateway.t3_client import T3Client


@pytest.fixture
def engine(tmp_path):
    config = GatewayConfig(
        feishu={"owner_ids": ["owner"], "guest_ids": ["guest"], "enable_cards": False},
        weixin={"owner_ids": ["owner"], "guest_ids": ["guest"]},
        t3={"inbox_project": "Inbox", "guest_project": "Visitors", "default_work_project": "Work"},
    )
    store = StateStore(tmp_path / "gateway.db")
    client = create_autospec(T3Client, instance=True)
    client.list_projects.return_value = [
        T3Project(id=name.lower(), title=name) for name in ("Inbox", "Visitors", "Work")
    ]
    client.launch_thread.side_effect = [
        {"threadId": f"thread-{index}", "runId": f"launch-{index}"} for index in range(1, 10)
    ]
    client.send_message.side_effect = [
        {"runId": f"run-{index}", "status": "running"} for index in range(1, 15)
    ]
    client.upload_and_send_attachments.return_value = {"runId": "attachment-run"}
    client.read_thread.return_value = {"thread": {
        "threadId": "work-thread", "title": "Example task", "latestRunId": "example-run",
        "projectId": "work", "status": "running",
    }}
    client.list_threads.return_value = [
        T3Thread(thread_id="work-thread", title="Example task", project_id="work", latest_run_id="example-run"),
    ]
    client.get_capabilities.return_value = [("provider", "example-model", "Model Example")]
    client.read_pending_request.return_value = PendingQuestion(
        request_id="pending", thread_id="thread-1",
        questions=[PendingQuestionItem(question="Choose one", options=["Alpha", "Beta"], key="choice")],
    )
    adapters = {platform: create_autospec(IMAdapter, instance=True) for platform in Platform}
    for adapter in adapters.values():
        adapter.send_card.return_value = "status-card"
        adapter.send_text.return_value = "text-message"
        adapter.get_chat_name.return_value = "Demo group"
        adapter.download_attachment.return_value = b"sample data"
    yield SimpleNamespace(
        config=config, router=MessageRouter(config, client, store, PolicyEngine(config), adapters),
        state=store, t3=client, feishu=adapters[Platform.FEISHU], weixin=adapters[Platform.WEIXIN],
    )
    store.close()


def message(number, text="", *, sender="owner", platform=Platform.FEISHU, group=False, chat="chat", **kwargs):
    chat_type = ChatType.GROUP if group else ChatType.DM
    return IncomingMessage(
        platform=platform, chat_type=chat_type, chat_id=chat,
        channel_key=make_channel_key(platform, chat_type, chat),
        message_id=f"message-{number}", sender_id=sender, text=text, **kwargs,
    )


def card(action, *, sender="owner", chat="chat", group=False, **value):
    msg = message("card", sender=sender, chat=chat, group=group)
    return CardActionEvent(
        action=action, platform=msg.platform, chat_id=chat, channel_key=msg.channel_key,
        open_message_id="status-card", operator_id=sender, value={"action": action, **value},
    )


async def test_owner_reuses_dm_inbox_dedupes_and_resets_idle_context(engine):
    msg = message(1, "First")
    await engine.router.handle_message(msg)
    await engine.router.handle_message(msg)
    binding = engine.state.get_binding(msg.channel_key)
    assert binding.inbox_thread_id == binding.active_thread_id == "thread-1"
    assert binding.bind_mode == BindMode.INDEPENDENT
    assert engine.state.get_meta("owner_feishu_dm_chat_id") == msg.chat_id
    assert engine.t3.launch_thread.await_args.kwargs["title"] == "飞书收件箱"
    assert engine.t3.send_message.await_count == 1
    assert not engine.t3.send_message.await_args.kwargs["fresh_context"]

    engine.state.set_meta("last_message:thread-1", str(time.time() - 3 * 3600))
    await engine.router.handle_message(message(2, "After idle"))
    await engine.router.handle_message(message(3, "/CLEAR"))
    assert engine.t3.launch_thread.await_count == 1
    assert [call.kwargs["fresh_context"] for call in engine.t3.send_message.await_args_list] == [False, True, True]
    assert [run.run_id for run in engine.state.list_active_tracked_runs()] == ["run-1", "run-2", "run-3"]


async def test_sync_is_opt_in_for_each_owner_dm_and_guests_are_isolated(engine):
    await engine.router.handle_message(message(1, "Feishu prompt"))
    await engine.router.handle_message(message(2, "Weixin prompt", platform=Platform.WEIXIN))
    assert engine.t3.launch_thread.await_args.kwargs["title"] == "微信随手问"
    assert engine.state.get_meta("owner_weixin_dm_chat_id") == "chat"
    assert engine.t3.send_message.await_args.kwargs["thread_id"] == "thread-2"

    await engine.router.handle_message(message(3, "/sync on"))
    await engine.router.handle_message(message(4, "/sync on", platform=Platform.WEIXIN))
    await engine.router.handle_message(message(5, "Shared prompt", platform=Platform.WEIXIN))
    assert engine.state.get_shared_slot().thread_id == "thread-1"
    assert engine.t3.send_message.await_args.kwargs["thread_id"] == "thread-1"

    await engine.router.handle_message(message(6, "Guest prompt", sender="guest"))
    assert engine.t3.launch_thread.await_args.kwargs["project_id"] == "visitors"
    assert engine.t3.send_message.await_args.kwargs["thread_id"] == "thread-3"
    await engine.router.handle_message(message(7, "/use work-thread", sender="guest"))
    await engine.router.handle_message(message(8, "/sync on", sender="guest"))
    assert engine.state.get_shared_slot().thread_id == "thread-1"
    engine.t3.read_thread.assert_not_awaited()

    await engine.router.handle_message(message(9, "/sync off", platform=Platform.WEIXIN))
    await engine.router.handle_message(message(10, "Independent", platform=Platform.WEIXIN))
    assert engine.t3.send_message.await_args.kwargs["thread_id"] == "thread-2"


async def test_group_requires_mention_and_reuses_single_inbox(engine):
    engine.config.feishu.allowed_group_ids = ["chat"]
    await engine.router.handle_message(message(1, "Ignored", group=True))
    await engine.router.handle_message(message(2, "Ignored", sender="stranger", group=True, is_mention_bot=True))
    await engine.router.handle_message(message(3, "Ignored", chat="other", group=True, is_mention_bot=True))
    engine.t3.launch_thread.assert_not_awaited()

    await engine.router.handle_message(message(4, "/use work-thread", group=True, is_mention_bot=True))
    await engine.router.handle_message(message(
        5, "Guest", sender="guest", group=True, is_mention_bot=True, sender_name="Guest user",
        quoted_text="Earlier",
    ))
    engine.state.set_meta("last_message:thread-1", str(time.time() - 3 * 3600))
    await engine.router.handle_message(message(6, "Owner", group=True, is_mention_bot=True))
    assert engine.t3.launch_thread.await_count == 1
    assert engine.t3.launch_thread.await_args.kwargs["title"] == "群聊 · Demo group"
    assert engine.t3.launch_thread.await_args.kwargs["project_id"] == "inbox"
    first, second = engine.t3.send_message.await_args_list
    assert first.kwargs["thread_id"] == second.kwargs["thread_id"] == "thread-1"
    assert "Guest user" in first.kwargs["message"] and "> Earlier" in first.kwargs["message"]
    assert second.kwargs["fresh_context"]
    assert engine.state.get_meta("owner_feishu_dm_chat_id") is None


async def test_pending_text_and_card_clear_tracked_request(engine):
    msg = message(1, "Start")
    await engine.router.handle_message(msg)
    run = engine.state.list_active_tracked_runs()[0]
    run.pending_request_id = "pending"
    engine.state.update_tracked_run(run)

    await engine.router.handle_message(message(2, "2"))
    engine.t3.respond_pending_request.assert_awaited_once_with(
        "thread-1", "pending", {"choice": {"answers": ["Beta"]}},
    )
    assert engine.state.get_latest_pending_run(msg.channel_key) is None
    assert engine.t3.send_message.await_count == 1

    engine.state.update_tracked_run(run)
    value = {"thread_id": "thread-1", "request_id": "pending", "question_index": 0, "option": "Alpha"}
    assert (await engine.router.handle_card_action(card("answer_pending", sender="guest", **value))).toast_type == "error"
    assert (await engine.router.handle_card_action(card("answer_pending", **value))).toast_type == "success"
    engine.t3.respond_pending_request.assert_awaited_with(
        "thread-1", "pending", {"choice": {"answers": ["Alpha"]}},
    )
    assert engine.state.get_latest_pending_run(msg.channel_key) is None


async def test_pending_questions_accumulate_answers_until_complete(engine):
    msg = message(1, "Start")
    await engine.router.handle_message(msg)
    run = engine.state.list_active_tracked_runs()[0]
    run.pending_request_id = "pending"
    engine.state.update_tracked_run(run)
    engine.t3.read_pending_request.return_value.questions.append(
        PendingQuestionItem(question="Add a note", key="note")
    )

    await engine.router.handle_message(message(2, "beta"))
    engine.t3.respond_pending_request.assert_not_awaited()
    assert "Add a note" in engine.feishu.send_text.await_args.args[1]
    await engine.router.handle_message(message(3, "Free text"))
    engine.t3.respond_pending_request.assert_awaited_once_with(
        "thread-1", "pending", {"choice": {"answers": ["Beta"]}, "note": {"answers": ["Free text"]}},
    )
    assert engine.state.get_latest_pending_run(msg.channel_key) is None


async def test_stop_without_current_thread_does_not_open_an_inbox(engine):
    await engine.router.handle_message(message(1, "/stop"))
    engine.t3.launch_thread.assert_not_awaited()
    engine.t3.interrupt_thread.assert_not_awaited()
    engine.feishu.send_text.assert_awaited_once()


async def test_download_attachment_and_record_status_card(engine, monkeypatch):
    engine.config.feishu.enable_cards = True

    def build_status_card(*, title, project_title, thread_id, thread_title,
                          status="running", detail="", synced=False, model=None, show_stop=True):
        assert (thread_id, project_title, thread_title) == ("thread-1", "Inbox", "飞书收件箱")
        assert show_stop
        return {"schema": "2.0"}

    monkeypatch.setitem(
        sys.modules, "t3_im_gateway.adapters.feishu_cards", SimpleNamespace(build_status_card=build_status_card)
    )
    attachment = IncomingAttachment(filename="example.txt", platform_key="example-key")
    await engine.router.handle_message(message(1, "Check this", attachments=[attachment]))
    engine.feishu.download_attachment.assert_awaited_once_with(attachment)
    kwargs = engine.t3.upload_and_send_attachments.await_args.kwargs
    assert kwargs["attachments"][0].data == b"sample data"
    assert kwargs["message"] == "Check this"
    assert engine.state.list_active_tracked_runs()[0].status_message_id == "status-card"


async def test_command_navigation_and_watch(engine):
    for index, text in enumerate([
        "/help", "/proj", "/proj Work", "/list", "/list all", "/use 1", "/watch 1",
        "/model", "/model example-model", "/stop", "/done", "/new New task", "/inbox",
    ], 1):
        await engine.router.handle_message(message(index, text))
    assert engine.t3.list_threads.await_args.kwargs["all_projects"]
    engine.t3.configure_thread.assert_awaited_once_with("work-thread", provider="provider", model="example-model")
    engine.t3.interrupt_thread.assert_awaited_once_with("work-thread")
    engine.t3.settle_thread.assert_awaited_once_with("work-thread")
    assert engine.t3.launch_thread.await_args.kwargs["message"] == "New task"
    assert engine.t3.launch_thread.await_args.kwargs["project_id"] == "work"
    assert [run.origin for run in engine.state.list_active_tracked_runs()] == ["watch", "im"]
    binding = engine.state.get_binding(message(1).channel_key)
    assert binding.active_thread_id == binding.inbox_thread_id


@pytest.mark.parametrize(("action", "value"), [
    ("use_thread", {"thread_id": "work-thread", "thread_title": "Example task"}),
    ("stop_run", {"thread_id": "work-thread"}),
    ("go_inbox", {}),
    ("done_thread", {"thread_id": "work-thread"}),
    ("toggle_sync", {"enabled": True}),
    ("select_project", {"project_id": "work", "project_title": "Work"}),
    ("select_model", {"thread_id": "work-thread", "provider": "provider", "model": "example-model"}),
    ("watch_thread", {"thread_id": "work-thread"}),
])
async def test_management_cards_authorize_operator(engine, action, value):
    assert (await engine.router.handle_card_action(card(action, sender="stranger", **value))).toast_type == "error"
    assert (await engine.router.handle_card_action(card(action, sender="guest", **value))).toast_type == "error"
    assert not engine.t3.mock_calls
    assert (await engine.router.handle_card_action(card(action, **value))).toast_type == "success"


async def test_card_module_unavailable_uses_text_fallback(engine, monkeypatch):
    engine.config.feishu.enable_cards = True
    monkeypatch.setitem(sys.modules, "t3_im_gateway.adapters.feishu_cards", None)
    engine.feishu.send_text = AsyncMock(return_value="text")
    await engine.router.handle_message(message(1, "/help"))
    assert "/help" in engine.feishu.send_text.await_args.args[1]
    engine.feishu.send_card.assert_not_awaited()


async def test_cli_mode_combines_inbox_launch_rotates_on_clear_and_saves_attachments(engine, tmp_path):
    from t3_im_gateway.t3_client import T3ClientError

    engine.config.data_dir = str(tmp_path)
    engine.config.t3.cli_path = "/usr/local/bin/t3"
    engine.config.t3.cli_base_dir = "/tmp/t3-home"

    # First DM prompt launches inbox directly with the first message (no separate idle launch).
    await engine.router.handle_message(message(1, "Hello in auto mode"))
    assert engine.t3.launch_thread.await_count == 1
    assert engine.t3.launch_thread.await_args.kwargs["message"] == "Hello in auto mode"
    assert engine.t3.launch_thread.await_args.kwargs["provider"] == "provider"
    assert engine.t3.launch_thread.await_args.kwargs["model"] == "example-model"
    assert engine.t3.send_message.await_count == 0
    binding = engine.state.get_binding(message(1).channel_key)
    assert binding.inbox_thread_id == "thread-1"

    # /clear on an auto inbox falls back to rotating inbox thread when MCP rejects freshContext.
    engine.t3.send_message.side_effect = [
        T3ClientError('t3_thread_send: {"code":"runtime_mode_escalation_denied"}'),
        {"runId": "run-attach", "status": "queued"},
    ]
    await engine.router.handle_message(message(2, "/clear"))
    assert engine.t3.launch_thread.await_count == 2
    assert engine.state.get_binding(message(1).channel_key).inbox_thread_id == "thread-2"

    # Attachments on auto threads fall back to local files + send_message when MCP rejects upload.
    engine.t3.upload_and_send_attachments.side_effect = T3ClientError(
        't3_thread_send_attachments: {"code":"runtime_mode_escalation_denied"}'
    )
    attachment = IncomingAttachment(
        attachment_type="image", filename="diagram.png", mime_type="image/png", remote_key="img-1",
    )
    await engine.router.handle_message(message(3, "Look at this", attachments=[attachment]))
    sent_text = engine.t3.send_message.await_args.kwargs["message"]
    assert "Look at this" in sent_text
    assert "diagram.png" in sent_text
    saved_files = list((tmp_path / "attachments").iterdir())
    assert len(saved_files) == 1
    assert saved_files[0].read_bytes() == b"sample data"


async def test_inbox_fast_options_are_separate_from_work_project_options(engine):
    engine.config.t3.inbox_provider = "provider-fast"
    engine.config.t3.inbox_model = "fast-model"
    engine.config.t3.inbox_model_options = {"serviceTier": "priority", "reasoningEffort": "low"}
    engine.t3.list_projects.return_value = [
        T3Project(id="inbox", title="Inbox"),
        T3Project(
            id="work",
            title="Work",
            default_provider="provider-heavy",
            default_model="deep-model",
            default_options={"thought_level": "xhigh"},
        ),
    ]

    await engine.router.handle_message(message(1, "Quick question"))
    inbox_call = engine.t3.launch_thread.await_args_list[0].kwargs
    assert inbox_call["provider"] == "provider-fast"
    assert inbox_call["model"] == "fast-model"
    assert inbox_call["options"] == {"serviceTier": "priority", "reasoningEffort": "low"}

    await engine.router.handle_message(message(2, "/proj Work"))
    await engine.router.handle_message(message(3, "/new Investigate latency regression"))
    work_call = engine.t3.launch_thread.await_args_list[1].kwargs
    assert work_call["provider"] == "provider-heavy"
    assert work_call["model"] == "deep-model"
    assert work_call["options"] == {"thought_level": "xhigh"}
