"""End-to-end integration tests wiring all real t3-im-gateway modules together."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any

import httpx

from t3_im_gateway.adapters.base import IMAdapter
from t3_im_gateway.adapters.feishu_cards import build_reply_card
from t3_im_gateway.config import GatewayConfig
from t3_im_gateway.main import cli_main
from t3_im_gateway.models import (
    CardActionEvent,
    ChatType,
    IncomingMessage,
    NotifyRequest,
    Platform,
    make_channel_key,
)
from t3_im_gateway.notify import NotifyServer, send_notify
from t3_im_gateway.policy import PolicyEngine
from t3_im_gateway.router import MessageRouter
from t3_im_gateway.state import StateStore
from t3_im_gateway.t3_client import T3Client
from t3_im_gateway.watcher import T3Watcher


class RecordingAdapter(IMAdapter):
    def __init__(self, platform: Platform) -> None:
        super().__init__()
        self.platform = platform
        self.sent_texts: list[tuple[str, str, str | None]] = []
        self.sent_cards: list[tuple[str, dict[str, Any], str | None]] = []
        self.updated_cards: list[tuple[str, dict[str, Any]]] = []
        self.reactions: list[tuple[str, str]] = []
        self._counter = 0

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def send_text(
        self, chat_id: str, text: str, reply_to: str | None = None
    ) -> str | None:
        self._counter += 1
        self.sent_texts.append((chat_id, text, reply_to))
        return f"{self.platform.value}-txt-{self._counter}"

    async def send_card(
        self,
        chat_id: str,
        card: dict[str, Any],
        reply_to: str | None = None,
        fallback_text: str = "",
    ) -> str | None:
        self._counter += 1
        self.sent_cards.append((chat_id, card, reply_to))
        return f"{self.platform.value}-card-{self._counter}"

    async def update_card(self, message_id: str, card: dict[str, Any]) -> bool:
        self.updated_cards.append((message_id, card))
        return True

    async def add_reaction(self, message_id: str, emoji: str) -> bool:
        self.reactions.append((message_id, emoji))
        return True


def _mcp_rpc(req_id: int, tool_result: dict[str, Any]) -> httpx.Response:
    envelope = {
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {"content": [{"type": "text", "text": json.dumps(tool_result)}]},
    }
    return httpx.Response(200, json=envelope)


async def test_full_feishu_and_weixin_end_to_end_lifecycle(tmp_path: Path) -> None:
    """Exercise router + real Card 2.0 + T3Client + StateStore + Watcher + NotifyServer."""
    t3_state: dict[str, Any] = {
        "thread_status": "waiting",
        "pending_ids": ["req-1"],
        "answered": None,
        "settled": [],
        "launch_count": 0,
    }

    def mcp_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        method = body["method"]
        if method == "initialize":
            return httpx.Response(
                200,
                headers={"Mcp-Session-Id": "sess-e2e"},
                json={"jsonrpc": "2.0", "id": body["id"], "result": {"protocolVersion": "2025-06-18"}},
            )
        if method == "notifications/initialized":
            return httpx.Response(202)

        name = body["params"]["name"]
        args = body["params"]["arguments"]
        req_id = body["id"]

        if name == "t3_project_list":
            return _mcp_rpc(
                req_id,
                {
                    "projects": [
                        {"id": "proj-inbox", "title": "Inbox", "workspaceRoot": "/tmp/inbox"},
                        {"id": "proj-work", "title": "Work", "workspaceRoot": "/tmp/work"},
                    ]
                },
            )
        if name == "t3_thread_launch":
            t3_state["launch_count"] += 1
            tid = f"thread-{t3_state['launch_count']}"
            return _mcp_rpc(
                req_id,
                {
                    "threadId": tid,
                    "runId": f"run-launch-{t3_state['launch_count']}",
                    "link": f"[{args['title']}](t3-thread://v2/env/{tid})",
                    "status": "running" if args.get("message") else "idle",
                },
            )
        if name == "t3_thread_send":
            return _mcp_rpc(req_id, {"runId": "run-1", "status": "running"})
        if name == "t3_thread_read":
            tid = args["threadId"]
            return _mcp_rpc(
                req_id,
                {
                    "thread": {
                        "threadId": tid,
                        "projectId": "proj-inbox",
                        "title": "飞书收件箱",
                        "link": f"[飞书收件箱](t3-thread://v2/env/{tid})",
                        "status": t3_state["thread_status"],
                        "activeRunId": "run-1" if t3_state["thread_status"] != "completed" else None,
                        "latestRunId": "run-1",
                        "pendingRequestCount": len(t3_state["pending_ids"]),
                        "model": "example-model-a",
                    },
                    "recentRuns": [{"runId": "run-1", "status": t3_state["thread_status"]}],
                    # Real T3 returns items in ascending position order (newest last).
                    "items": [
                        {"position": 0, "runId": "run-0", "type": "user_message", "text": "Old"},
                        {"position": 1, "runId": "run-1", "type": "assistant_message", "text": "Working on it..."},
                        {"position": 2, "runId": "run-1", "type": "assistant_message", "text": "Final verified answer!"},
                    ],
                },
            )
        if name == "t3_pending_request":
            action = args["action"]
            if action == "list":
                return _mcp_rpc(req_id, {"requestIds": list(t3_state["pending_ids"])})
            if action == "read":
                return _mcp_rpc(
                    req_id,
                    {
                        "request": {
                            "params": {
                                "questions": [
                                    {
                                        "id": "plan",
                                        "question": "Which option?",
                                        "options": [{"label": "Option A"}, {"label": "Option B"}],
                                    }
                                ]
                            }
                        }
                    },
                )
            if action == "respond":
                t3_state["answered"] = args["answers"]
                t3_state["pending_ids"].clear()
                t3_state["thread_status"] = "completed"
                return _mcp_rpc(req_id, {"ok": True})
        if name == "t3_thread_organize":
            t3_state["settled"].append(args["threadId"])
            return _mcp_rpc(req_id, {"ok": True})
        if name == "orchestrator_capabilities":
            return _mcp_rpc(
                req_id,
                {"providers": [{"providerInstanceId": "provider-a", "models": [{"id": "example-model-a", "label": "Example Model A"}]}]},
            )
        raise AssertionError(f"Unexpected tool call: {name} {args}")

    sock_base = (
        tmp_path
        if len(str(tmp_path / "n.sock")) < 100
        else Path(__file__).resolve().parent.parent / ".pytest_cache"
    )
    sock_base.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=sock_base, prefix="s-") as sock_dir:
        sock_path = Path(sock_dir) / "n.sock"
        config = GatewayConfig(
            data_dir=str(tmp_path),
            t3={
                "mcp_url": "http://127.0.0.1:3773/mcp",
                "token": "e2e-token",
                "inbox_project": "Inbox",
                "default_work_project": "Work",
            },
            feishu={"owner_ids": ["ou_owner"], "enable_cards": True, "reaction_emoji": "THUMBSUP"},
            weixin={"enabled": True, "owner_ids": ["wx_owner"]},
            notify={"enabled": True, "socket_path": str(sock_path)},
        )

        state = StateStore(tmp_path / "gateway.db")
        state.init_db()
        feishu = RecordingAdapter(Platform.FEISHU)
        weixin = RecordingAdapter(Platform.WEIXIN)
        adapters = {Platform.FEISHU: feishu, Platform.WEIXIN: weixin}

        async with T3Client(config.t3, transport=httpx.MockTransport(mcp_handler)) as t3_client:
            policy = PolicyEngine(config)
            router = MessageRouter(config, t3_client, state, policy, adapters)
            watcher = T3Watcher(config, t3_client, state, adapters)
            notify_server = NotifyServer(config, state, adapters)
            await notify_server.start()
            try:
                # 1. Owner sends Feishu DM -> reaction + status card with Stop button
                dm_msg = IncomingMessage(
                    platform=Platform.FEISHU,
                    chat_type=ChatType.DM,
                    chat_id="oc_owner_dm",
                    channel_key=make_channel_key(Platform.FEISHU, ChatType.DM, "oc_owner_dm"),
                    message_id="om_1",
                    sender_id="ou_owner",
                    text="Check benchmark status",
                )
                await router.handle_message(dm_msg)
                assert feishu.reactions == [("om_1", "THUMBSUP")]
                assert len(feishu.sent_cards) == 1
                status_card_id = "feishu-card-1"
                assert feishu.sent_cards[0][1]["schema"] == "2.0"

                # 2. Watcher detects pending question -> sends interactive choice card
                await watcher.poll_once()
                assert len(feishu.sent_cards) == 2
                question_card = feishu.sent_cards[1][1]
                assert question_card["header"]["template"] == "orange"

                # 3. Owner clicks button on interactive card -> answers pending request
                ack = await router.handle_card_action(
                    CardActionEvent(
                        platform=Platform.FEISHU,
                        chat_id="oc_owner_dm",
                        channel_key=dm_msg.channel_key,
                        open_message_id="feishu-card-2",
                        operator_id="ou_owner",
                        action="answer_pending",
                        value={
                            "action": "answer_pending",
                            "thread_id": "thread-1",
                            "request_id": "req-1",
                            "question_index": 0,
                            "option": "Option B",
                        },
                    )
                )
                assert ack.toast_type == "success"
                assert t3_state["answered"] == {"plan": {"answers": ["Option B"]}}

                # 4. Watcher detects completed -> updates original status card with newest reply (position 2!)
                await watcher.poll_once()
                assert len(feishu.updated_cards) == 1
                updated_msg_id, reply_card = feishu.updated_cards[0]
                assert updated_msg_id == status_card_id
                card_dump = json.dumps(reply_card, ensure_ascii=False)
                assert "Final verified answer!" in card_dump
                assert "Working on it..." not in card_dump
                # Ensure custom t3-thread:// link is NOT wrapped in broken nested markdown
                assert "([飞书收件箱]" not in card_dump
                assert "`t3-thread://v2/env/thread-1`" in card_dump

                # 5. NotifyServer delivers owner-only notification to auto-discovered Feishu DM
                resp = await send_notify(
                    sock_path,
                    NotifyRequest(
                        channel="feishu",
                        level="success",
                        title="Daily Review Ready",
                        body="Summary completed.",
                        thread_id="thread-1",
                        thread_link="[飞书收件箱](t3-thread://v2/env/thread-1)",
                    ),
                )
                assert resp["ok"] is True
                assert len(feishu.sent_cards) == 3
                assert feishu.sent_cards[2][0] == "oc_owner_dm"
            finally:
                await notify_server.stop()
                state.close()


def test_reply_card_formats_http_and_t3_links_cleanly() -> None:
    http_card = build_reply_card(
        thread_id="t1",
        thread_title="Demo",
        project_title="Work",
        reply_text="Done",
        thread_link="https://example.com/t/1",
    )
    assert "[打开 T3 线程](https://example.com/t/1)" in json.dumps(http_card, ensure_ascii=False)

    t3_card = build_reply_card(
        thread_id="t1",
        thread_title="Demo",
        project_title="Work",
        reply_text="Done",
        thread_link="[Demo](t3-thread://v2/env/t1)",
    )
    dumped = json.dumps(t3_card, ensure_ascii=False)
    assert "`t3-thread://v2/env/t1`" in dumped
    assert "[打开 T3 线程]([" not in dumped


def test_cli_validate_config_on_example_file() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    example_cfg = repo_root / "config.example.yaml"
    assert cli_main(["validate-config", "--config", str(example_cfg)]) == 0
