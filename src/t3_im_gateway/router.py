"""Route authorized IM messages and card actions to T3 threads."""

from __future__ import annotations

import asyncio
import importlib
import json
import logging
import os
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from t3_im_gateway.adapters.base import IMAdapter
from t3_im_gateway.config import GatewayConfig
from t3_im_gateway.models import (
    BindMode,
    CardActionAck,
    CardActionEvent,
    ChatType,
    IncomingAttachment,
    IncomingMessage,
    PendingQuestion,
    Platform,
    RoleName,
    RouteBinding,
    T3Project,
    T3Thread,
    TrackedRun,
    make_channel_key,
)
from t3_im_gateway.policy import PolicyEngine
from t3_im_gateway.state import StateStore
from t3_im_gateway.t3_client import T3Client, T3ClientError

_LOG = logging.getLogger(__name__)
_HELP = "/help · /clear"
_OWNER_HELP = (
    f"{_HELP} · /new [task] · /list [all] · /use <num|id> · /inbox · /done · "
    "/sync [on|off] · /proj [name] · /model [name] · /stop · /watch <num|id>"
)
_CLEAR = "请确认已开启新的上下文。"
_GUEST_COMMANDS = {"/help", "/clear"}
_COMMAND_FLAGS = {
    "/proj": "can_switch_project",
    "/model": "can_switch_model",
    "/sync": "can_sync",
    "/watch": "can_watch",
    "/new": "can_use_work_project",
    "/list": "can_use_work_project",
    "/use": "can_use_work_project",
}
_CARD_COMMANDS = {
    "use_thread": "/use",
    "stop_run": "/stop",
    "go_inbox": "/inbox",
    "done_thread": "/done",
    "toggle_sync": "/sync",
    "select_project": "/proj",
    "select_model": "/model",
    "watch_thread": "/watch",
}


class _RouteError(ValueError):
    pass


@dataclass
class _Route:
    msg: IncomingMessage
    role: RoleName
    binding: RouteBinding
    adapter: IMAdapter

    @property
    def group(self) -> bool:
        return self.msg.chat_type == ChatType.GROUP

    @property
    def synced(self) -> bool:
        return (
            self.role == RoleName.OWNER
            and not self.group
            and self.binding.bind_mode == BindMode.SHARED
        )


class MessageRouter:
    def __init__(
        self,
        config: GatewayConfig,
        t3_client: T3Client,
        state: StateStore,
        policy: PolicyEngine,
        adapters: dict[Platform, IMAdapter],
    ):
        self.config = config
        self.t3_client = t3_client
        self.state = state
        self.policy = policy
        self.adapters = adapters
        self._owner_dm_lock = asyncio.Lock()
        self._locks: dict[str, asyncio.Lock] = {}
        self._project_lock = asyncio.Lock()

    def _lock(self, msg: IncomingMessage, role: RoleName) -> asyncio.Lock:
        if role == RoleName.OWNER and msg.chat_type == ChatType.DM:
            return self._owner_dm_lock
        return self._locks.setdefault(msg.channel_key, asyncio.Lock())

    def _route(self, msg: IncomingMessage, role: RoleName) -> _Route:
        group = msg.chat_type == ChatType.GROUP
        scope = "group" if group else role.value
        key = msg.channel_key
        if not group and role == RoleName.GUEST:
            # Use an identity-scoped binding even when two identities report the same DM ID.
            key = f"{key}:guest:{msg.sender_id}"
        binding = self.state.get_binding(key)
        if binding is None or binding.role_scope != scope:
            binding = RouteBinding(
                channel_key=key, platform=msg.platform, chat_type=msg.chat_type,
                chat_id=msg.chat_id, role_scope=scope,
            )
        return _Route(msg, role, binding, self.adapters[msg.platform])

    def _allowed(self, route: _Route, command: str) -> bool:
        if route.role == RoleName.GUEST and command not in _GUEST_COMMANDS:
            return False
        if flag := _COMMAND_FLAGS.get(command):
            if not getattr(self.policy.get_role_policy(route.role), flag):
                return False
        return self.policy.can_run_command(route.role, command)

    async def handle_message(self, msg: IncomingMessage) -> None:
        role = self.policy.resolve_role(msg.platform, msg.sender_id)
        if role is None or msg.platform not in self.adapters:
            return
        if msg.chat_type == ChatType.GROUP and (
            not msg.is_mention_bot or not self.policy.is_group_allowed(msg.platform, msg.chat_id, role)
        ):
            return
        async with self._lock(msg, role):
            if not self.state.record_message_seen(msg.platform.value, msg.message_id):
                return
            route = self._route(msg, role)
            if role == RoleName.OWNER and not route.group:
                self.state.set_meta(f"owner_{msg.platform.value}_dm_chat_id", msg.chat_id)
            if msg.platform == Platform.FEISHU and self.config.feishu.reaction_emoji:
                try:
                    await route.adapter.add_reaction(msg.message_id, self.config.feishu.reaction_emoji)
                except Exception:
                    _LOG.debug("Failed to add acknowledgment reaction", exc_info=True)

            try:
                text = msg.text.strip()
                if text.startswith("/"):
                    # Split tabs and newlines in commands as well as spaces.
                    parts = text.split(maxsplit=1)
                    await self._command(route, parts[0].lower(), parts[1].strip() if len(parts) > 1 else "")
                elif text or msg.attachments:
                    if text and not msg.attachments and await self._answer_text(route, text):
                        return
                    await self._send_prompt(route, self._format(route, text))
            except _RouteError as exc:
                await self._say(route, str(exc))
            except T3ClientError as exc:
                _LOG.warning("T3 message routing failed", exc_info=True)
                if "runtime_mode_escalation_denied" in str(exc):
                    await self._say(
                        route,
                        "T3 外部 MCP 暂不支持对 auto 模式线程执行此操作，请在 T3 网页端操作。",
                    )
                else:
                    await self._say(route, "T3 操作失败，请稍后重试。")

    def _format(self, route: _Route, text: str) -> str:
        return self.policy.format_prompt_for_role(
            route.role, text,
            sender_name=route.msg.sender_name or route.msg.sender_id,
            is_group=route.group,
            quoted_text=route.msg.quoted_text,
        )

    async def _say(self, route: _Route, text: str) -> None:
        await route.adapter.send_text(route.msg.chat_id, text, reply_to=route.msg.message_id)

    async def _card(
        self, route: _Route, builder: str, fallback: str, **kwargs: Any,
    ) -> str | None:
        if route.msg.platform == Platform.FEISHU and self.config.feishu.enable_cards:
            try:
                cards = importlib.import_module("t3_im_gateway.adapters.feishu_cards")
            except ImportError:
                pass
            else:
                return await route.adapter.send_card(
                    route.msg.chat_id, getattr(cards, builder)(**kwargs),
                    reply_to=route.msg.message_id, fallback_text=fallback,
                )
        await self._say(route, fallback)
        return None

    async def _project(self, name: str, *, create: bool = False) -> T3Project:
        async with self._project_lock:
            projects = await self.t3_client.list_projects()
            for project in projects:
                if project.id == name or project.title.casefold() == name.casefold():
                    return project
            if create:
                try:
                    return await self.t3_client.create_project(name)
                except T3ClientError as exc:
                    if "capability_denied" in str(exc):
                        raise _RouteError(
                            f"未找到 T3 项目「{name}」，且当前 MCP Token 无自动建项目权限；"
                            f"请先在 T3 Code 中手动创建项目「{name}」后重试。"
                        ) from exc
                    raise
        raise _RouteError(f"找不到项目：{name}")

    def _inbox_name(self, route: _Route) -> str:
        if not route.group and route.role == RoleName.GUEST:
            return self.config.t3.guest_project or self.config.t3.inbox_project
        return self.config.t3.inbox_project

    async def _work_project(self, route: _Route) -> T3Project:
        if route.binding.default_project_id:
            try:
                return await self._project(route.binding.default_project_id)
            except _RouteError:
                return T3Project(
                    id=route.binding.default_project_id,
                    title=route.binding.default_project_title or route.binding.default_project_id,
                )
        name = self.config.t3.default_work_project
        return await self._project(name, create=name == self.config.t3.inbox_project)

    def _remember_thread(self, thread: T3Thread) -> T3Thread:
        self.state.set_meta(f"thread:{thread.thread_id}", thread.model_dump_json())
        return thread

    def _known_thread(self, thread_id: str, title: str = "") -> T3Thread:
        saved = self.state.get_meta(f"thread:{thread_id}")
        return T3Thread.model_validate_json(saved) if saved else T3Thread(thread_id=thread_id, title=title)

    def _uses_cli(self) -> bool:
        return bool(self.config.t3.cli_path)

    def _save_local_attachments(self, attachments: list[IncomingAttachment]) -> str:
        attach_dir = self.config.resolved_data_dir() / "attachments"
        attach_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(attach_dir, 0o700)
        lines = ["[用户发送的附件已保存到本地，可直接读取]"]
        for attachment in attachments:
            if attachment.data is None:
                continue
            safe_name = re.sub(r"[^A-Za-z0-9._-]+", "_", Path(attachment.filename).name).strip("._") or "attachment"
            dest = attach_dir / f"{uuid4().hex[:12]}_{safe_name[:80]}"
            dest.write_bytes(attachment.data)
            os.chmod(dest, 0o600)
            lines.append(f"- {attachment.filename} ({attachment.mime_type}): {dest}")
        return "\n".join(lines)

    async def _inbox_title(self, route: _Route) -> str:
        if route.group:
            chat_name = await route.adapter.get_chat_name(route.msg.chat_id)
            return f"群聊 · {chat_name or route.msg.chat_id}"
        if route.role == RoleName.GUEST:
            return "访客收件箱"
        return "飞书收件箱" if route.msg.platform == Platform.FEISHU else "微信随手问"

    async def _create_inbox(
        self, route: _Route, *, message: str | None = None, rebind_if_current: bool = False,
    ) -> tuple[T3Thread, dict[str, Any]]:
        binding = route.binding
        previous_id = binding.inbox_thread_id
        project = await self._project(self._inbox_name(route), create=True)
        title = await self._inbox_title(route)
        thread, result = await self._launch(route, project, title, message, inbox=True)
        binding.inbox_thread_id = thread.thread_id
        if not route.synced and (
            not binding.active_thread_id
            or (rebind_if_current and binding.active_thread_id == previous_id)
        ):
            binding.active_thread_id, binding.active_thread_title = thread.thread_id, thread.title
        elif route.synced and rebind_if_current:
            slot = self.state.get_shared_slot()
            if not slot.thread_id or slot.thread_id == previous_id:
                slot.thread_id, slot.thread_title = thread.thread_id, thread.title
                slot.project_id, slot.project_title = thread.project_id, thread.project_title
                self.state.update_shared_slot(slot)
        self.state.set_meta(f"inbox:{thread.thread_id}", "1")
        self.state.upsert_binding(binding)
        return thread, result

    async def _inbox(self, route: _Route) -> T3Thread:
        binding = route.binding
        if binding.inbox_thread_id:
            return self._known_thread(binding.inbox_thread_id)
        thread, _ = await self._create_inbox(route)
        return thread

    async def _go_inbox(self, route: _Route) -> str:
        if self._uses_cli() and not route.binding.inbox_thread_id:
            if route.synced:
                slot = self.state.get_shared_slot()
                slot.thread_id, slot.thread_title = None, None
                self.state.update_shared_slot(slot)
            else:
                route.binding.active_thread_id = None
                route.binding.active_thread_title = None
                self.state.upsert_binding(route.binding)
            return "已返回收件箱（发送下一条消息时将自动启动收件箱线程）。"
        thread = await self._inbox(route)
        self._bind(route, thread)
        return f"已返回收件箱：{thread.title}"

    async def _resolve_model_selection(
        self, project: T3Project, *, inbox: bool,
    ) -> tuple[str | None, str | None, dict[str, Any]]:
        settings = self.config.t3
        if inbox and settings.inbox_model:
            provider = settings.inbox_provider or settings.default_provider or project.default_provider
            model = settings.inbox_model
            options = dict(settings.inbox_model_options or settings.default_model_options)
        elif settings.default_model:
            provider = settings.default_provider
            model = settings.default_model
            options = dict(
                (settings.inbox_model_options if inbox and settings.inbox_model_options else None)
                or settings.default_model_options
            )
        elif project.default_model:
            provider = (
                (settings.inbox_provider if inbox and settings.inbox_provider else None)
                or settings.default_provider
                or project.default_provider
            )
            model = project.default_model
            override_opts = settings.inbox_model_options if inbox else settings.default_model_options
            options = {**project.default_options, **override_opts}
        else:
            provider = (settings.inbox_provider if inbox else None) or settings.default_provider
            model = None
            try:
                choices = await self.t3_client.get_capabilities()
            except T3ClientError:
                choices = []
            if choices:
                matched = next(
                    ((p, m) for p, m, _ in choices if provider and p == provider),
                    (choices[0][0], choices[0][1]),
                )
                provider, model = matched
            options = dict(
                (settings.inbox_model_options if inbox and settings.inbox_model_options else None)
                or settings.default_model_options
            )
        return provider, model, options

    async def _launch(
        self, route: _Route, project: T3Project, title: str, message: str | None = None,
        *, inbox: bool = False,
    ) -> tuple[T3Thread, dict[str, Any]]:
        settings = self.config.t3
        runtime_mode = (
            settings.default_runtime_mode if route.role == RoleName.OWNER and not (route.group and inbox)
            else self.policy.get_role_policy(RoleName.GUEST if route.group else route.role).runtime_mode
        )
        provider, model, options = await self._resolve_model_selection(project, inbox=inbox)
        launch_kwargs: dict[str, Any] = {
            "title": title,
            "project_id": project.id,
            "message": message,
            "runtime_mode": runtime_mode,
            "provider": provider,
            "model": model,
            "client_request_id": (
                f"im:inbox:{route.binding.channel_key}" if inbox
                else f"im:new:{route.msg.platform.value}:{route.msg.message_id}"
            ),
        }
        if options:
            launch_kwargs["options"] = options
        result = await self.t3_client.launch_thread(**launch_kwargs)
        if not (thread_id := result.get("threadId") or result.get("thread_id")):
            raise T3ClientError("T3 launch did not return a thread ID")
        return self._remember_thread(T3Thread(
            thread_id=thread_id, title=title, project_id=project.id, project_title=project.title,
            link=result.get("link") or "",
            model=(result.get("modelSelection") or {}).get("model") or model,
        )), result

    async def _target(self, route: _Route, *, prompt: bool = False) -> T3Thread:
        if (prompt and route.group) or route.role == RoleName.GUEST:
            return await self._inbox(route)
        if thread := self._current_thread(route):
            return thread
        thread = await self._inbox(route)
        self._bind(route, thread)
        return thread

    def _current_thread(self, route: _Route) -> T3Thread | None:
        if route.synced:
            slot = self.state.get_shared_slot()
            if slot.thread_id:
                thread = self._known_thread(slot.thread_id, slot.thread_title or "")
                return thread.model_copy(update={
                    "project_id": thread.project_id or slot.project_id,
                    "project_title": thread.project_title or slot.project_title or "",
                })
        elif route.binding.active_thread_id:
            return self._known_thread(route.binding.active_thread_id, route.binding.active_thread_title or "")
        return None

    def _bind(self, route: _Route, thread: T3Thread) -> None:
        if route.synced:
            slot = self.state.get_shared_slot()
            slot.thread_id, slot.thread_title = thread.thread_id, thread.title
            slot.project_id, slot.project_title = thread.project_id, thread.project_title
            self.state.update_shared_slot(slot)
        else:
            route.binding.active_thread_id = thread.thread_id
            route.binding.active_thread_title = thread.title
        self.state.upsert_binding(route.binding)

    async def _send_prompt(self, route: _Route, text: str, *, clear: bool = False) -> None:
        needs_new_inbox = (
            ((route.group or route.role == RoleName.GUEST) and not route.binding.inbox_thread_id)
            or (
                not route.group
                and route.role != RoleName.GUEST
                and self._current_thread(route) is None
                and not route.binding.inbox_thread_id
            )
        )
        if needs_new_inbox and self._uses_cli():
            prompt_text = text
            if route.msg.attachments:
                attachments = await self._download_attachments(route)
                note = self._save_local_attachments(attachments)
                prompt_text = f"{text}\n\n{note}".strip()
            thread, result = await self._create_inbox(route, message=prompt_text)
            if not (route.group or route.role == RoleName.GUEST):
                self._bind(route, thread)
            self._mark_sent(route, thread.thread_id)
            await self._track(route, thread, result)
            return

        thread = await self._target(route, prompt=True)
        thread_id = thread.thread_id
        settings = self.config.t3
        idle_mins = settings.group_idle_reset_mins if route.group else settings.inbox_idle_reset_mins
        reusable = (
            thread_id == route.binding.inbox_thread_id
            or (route.synced and self.state.get_meta(f"inbox:{thread_id}") == "1")
        )
        timestamp = self.state.get_meta(f"last_message:{thread_id}")
        last = float(timestamp) if timestamp else (
            route.binding.last_message_at if thread_id == route.binding.inbox_thread_id else None
        )
        fresh = clear or bool(reusable and idle_mins > 0 and last and time.time() - last >= idle_mins * 60)
        request_id = f"im:send:{route.msg.platform.value}:{route.msg.message_id}"
        if route.msg.attachments:
            attachments = await self._download_attachments(route)
            try:
                if fresh:
                    reset = await self.t3_client.send_message(
                        thread_id=thread_id, message=self._format(route, _CLEAR), fresh_context=True,
                        client_request_id=f"{request_id}:reset",
                    )
                    self._mark_sent(route, thread_id)
                    await self._track(route, thread, reset)
                result = await self.t3_client.upload_and_send_attachments(
                    thread_id=thread_id, attachments=attachments, message=text, client_request_id=request_id,
                )
            except T3ClientError as exc:
                if "runtime_mode_escalation_denied" not in str(exc) or not self._uses_cli():
                    raise
                note = self._save_local_attachments(attachments)
                prompt_text = f"{text}\n\n{note}".strip()
                if fresh and reusable:
                    thread, result = await self._create_inbox(route, message=prompt_text, rebind_if_current=True)
                    thread_id = thread.thread_id
                else:
                    result = await self.t3_client.send_message(
                        thread_id=thread_id, message=prompt_text, fresh_context=False, client_request_id=request_id,
                    )
        else:
            try:
                result = await self.t3_client.send_message(
                    thread_id=thread_id, message=text, fresh_context=fresh, client_request_id=request_id,
                )
            except T3ClientError as exc:
                if not fresh or "runtime_mode_escalation_denied" not in str(exc) or not self._uses_cli():
                    raise
                if not reusable:
                    raise _RouteError(
                        "当前线程为 auto 模式，T3 外部 MCP 暂不支持就地 /clear；请用 /new 开启新线程，或 /inbox 返回收件箱。"
                    ) from exc
                thread, result = await self._create_inbox(route, message=text, rebind_if_current=True)
                thread_id = thread.thread_id
        self._mark_sent(route, thread_id)
        await self._track(route, thread, result)

    async def _download_attachments(self, route: _Route) -> list[IncomingAttachment]:
        attachments = []
        for attachment in route.msg.attachments:
            data = attachment.data
            if data is None:
                data = await route.adapter.download_attachment(attachment)
            attachments.append(attachment.model_copy(update={"data": data}))
        return attachments

    def _mark_sent(self, route: _Route, thread_id: str) -> None:
        now = time.time()
        if thread_id == route.binding.inbox_thread_id:
            route.binding.last_message_at = now
            self.state.upsert_binding(route.binding)
        self.state.set_meta(f"last_message:{thread_id}", str(now))

    async def _track(
        self, route: _Route, thread: T3Thread, result: dict[str, Any], *, origin: str = "im",
    ) -> None:
        run_id = result.get("runId") or result.get("run_id")
        if run_id and any(
            prior.channel_key == route.binding.channel_key and prior.thread_id == thread.thread_id
            and prior.run_id == run_id for prior in self.state.list_active_tracked_runs()
        ):
            return
        status = result.get("status") or "running"
        run = TrackedRun(
            run_id=run_id, thread_id=thread.thread_id, thread_title=thread.title,
            project_title=thread.project_title, channel_key=route.binding.channel_key,
            platform=route.msg.platform, chat_id=route.msg.chat_id, origin=origin,
            reply_to_message_id=route.msg.message_id, last_status=status,
        )
        try:
            title = "已关注" if origin == "watch" else "T3 已接收"
            run.status_message_id = await self._card(
                route, "build_status_card", f"{title} · {thread.title or thread.thread_id}",
                title=title, project_title=thread.project_title, thread_id=thread.thread_id,
                thread_title=thread.title, status=status, synced=route.synced, model=thread.model,
                show_stop=route.role == RoleName.OWNER and self._allowed(route, "/stop"),
            )
        finally:
            self.state.add_tracked_run(run)

    async def _lookup(self, route: _Route, value: str) -> T3Thread:
        if value.isdecimal():
            entries = json.loads(self.state.get_meta(f"list:{route.binding.channel_key}") or "[]")
            idx = int(value) - 1
            if idx < 0 or idx >= len(entries):
                raise _RouteError("请先运行 /list，然后选择有效编号。")
            return T3Thread.model_validate(entries[idx])
        if not value:
            raise _RouteError("请提供线程编号或 ID。")
        result = await self.t3_client.read_thread(value, limit=1)
        info = result.get("thread", result)
        return T3Thread(
            thread_id=info.get("threadId") or value,
            project_id=info.get("projectId"),
            project_title=info.get("projectTitle") or "",
            title=info.get("title") or value,
            status=info.get("status") or "idle",
            active_run_id=info.get("activeRunId"),
            latest_run_id=info.get("latestRunId"),
            model=info.get("model"),
        )

    async def _list(self, route: _Route, argument: str) -> None:
        all_projects = argument.lower() == "all"
        if argument and not all_projects:
            raise _RouteError("用法：/list [all]")
        if all_projects and not self.policy.get_role_policy(route.role).can_view_all_threads:
            raise _RouteError("没有权限查看所有项目。")
        project = None if all_projects else await self._work_project(route)
        threads = await self.t3_client.list_threads(
            project_id=project.id if project else None, all_projects=all_projects, settled=False,
        )
        if project:
            for thread in threads:
                if not thread.project_title:
                    thread.project_title = project.title
        else:
            project_titles = {p.id: p.title for p in await self.t3_client.list_projects()}
            for thread in threads:
                if not thread.project_title and thread.project_id:
                    thread.project_title = project_titles.get(thread.project_id, "")
        self.state.set_meta(
            f"list:{route.binding.channel_key}",
            json.dumps([thread.model_dump(mode="json") for thread in threads], ensure_ascii=False),
        )
        current = self.state.get_shared_slot().thread_id if route.synced else route.binding.active_thread_id
        scope = project.title if project else "全部项目"
        lines = [f"{index}. {thread.title or thread.thread_id}" for index, thread in enumerate(threads, 1)]
        await self._card(
            route, "build_thread_list_card", "\n".join([scope, *(lines or ["暂无线程"])]),
            threads=threads, current_thread_id=current, scope_label=scope, synced=route.synced,
        )

    def _select_project(self, route: _Route, project_id: str, title: str) -> str:
        route.binding.default_project_id = project_id
        route.binding.default_project_title = title
        self.state.upsert_binding(route.binding)
        return f"默认项目：{title}"

    async def _set_sync(self, route: _Route, enabled: bool) -> str:
        if route.group:
            raise _RouteError("请在私聊中设置跨渠道同步。")
        if enabled and not route.synced:
            slot = self.state.get_shared_slot()
            if not slot.thread_id:
                thread = self._current_thread(route) if self._uses_cli() else await self._target(route)
                if thread is not None:
                    slot.thread_id, slot.thread_title = thread.thread_id, thread.title
                    slot.project_id, slot.project_title = thread.project_id, thread.project_title
                    self.state.update_shared_slot(slot)
        route.binding.bind_mode = BindMode.SHARED if enabled else BindMode.INDEPENDENT
        self.state.upsert_binding(route.binding)
        return "跨渠道同步已开启。" if enabled else "跨渠道同步已关闭。"

    async def _use(self, route: _Route, thread: T3Thread) -> str:
        self._bind(route, self._remember_thread(thread))
        return f"已选择线程：{thread.title or thread.thread_id}"

    async def _done(self, route: _Route, thread: T3Thread) -> str:
        if thread.thread_id == route.binding.inbox_thread_id or self.state.get_meta(f"inbox:{thread.thread_id}"):
            raise _RouteError("收件箱为可复用线程，无法归档。")
        await self.t3_client.settle_thread(thread.thread_id)
        if route.synced:
            current = self.state.get_shared_slot().thread_id
        else:
            current = route.binding.active_thread_id
        if current == thread.thread_id:
            await self._go_inbox(route)
        return "线程已标记完成。"

    async def _watch(self, route: _Route, thread: T3Thread) -> None:
        await self._track(route, thread, {
            "runId": thread.active_run_id or thread.latest_run_id, "status": thread.status,
        }, origin="watch")

    async def _command(self, route: _Route, command: str, argument: str) -> None:
        if not self._allowed(route, command):
            raise _RouteError("没有权限执行此命令。")
        binding = route.binding
        if command == "/help":
            owner = route.role == RoleName.OWNER
            slot = self.state.get_shared_slot() if route.synced else None
            await self._card(
                route, "build_help_card", _OWNER_HELP if owner else _HELP, is_owner=owner,
                current_project=(slot.project_title if slot else binding.default_project_title) or "",
                current_thread=(slot.thread_title if slot else binding.active_thread_title) or "",
                synced=route.synced,
            )
        elif command == "/clear":
            await self._send_prompt(route, self._format(route, _CLEAR), clear=True)
        elif command == "/list":
            await self._list(route, argument)
        elif command == "/use":
            await self._say(route, await self._use(route, await self._lookup(route, argument)))
        elif command == "/watch":
            await self._watch(route, await self._lookup(route, argument))
        elif command == "/new":
            project = await self._work_project(route)
            if self._uses_cli():
                base_text = self._format(route, argument or "新任务线程已创建，请先简短回复「已就绪」，等待我的具体指令。")
                if route.msg.attachments:
                    attachments = await self._download_attachments(route)
                    note = self._save_local_attachments(attachments)
                    task = f"{base_text}\n\n{note}".strip()
                else:
                    task = base_text
                thread, result = await self._launch(route, project, argument[:80] or "新任务", task)
                self._bind(route, thread)
                await self._track(route, thread, result)
            else:
                task = self._format(route, argument) if argument and not route.msg.attachments else None
                thread, result = await self._launch(route, project, argument[:80] or "新任务", task)
                self._bind(route, thread)
                if route.msg.attachments:
                    attachments = await self._download_attachments(route)
                    result = await self.t3_client.upload_and_send_attachments(
                        thread_id=thread.thread_id, attachments=attachments,
                        message=self._format(route, argument),
                    )
                if task or route.msg.attachments or result.get("runId") or result.get("run_id"):
                    await self._track(route, thread, result)
                else:
                    await self._say(route, f"已创建线程：{thread.title}")
        elif command == "/inbox":
            await self._say(route, await self._go_inbox(route))
        elif command in {"/done", "/stop"}:
            thread = self._current_thread(route)
            if thread is None:
                raise _RouteError("当前没有选中的线程。")
            if command == "/done":
                await self._say(route, await self._done(route, thread))
            else:
                await self.t3_client.interrupt_thread(thread.thread_id)
                await self._say(route, "已发送停止请求。")
        elif command == "/sync":
            value = argument.lower()
            if not value:
                text = f"跨渠道同步：{'on' if route.synced else 'off'}。用法：/sync on|off"
            elif value in {"on", "off"}:
                text = await self._set_sync(route, value == "on")
            else:
                raise _RouteError("用法：/sync on|off")
            await self._say(route, text)
        elif command == "/proj":
            await self._project_command(route, argument)
        elif command == "/model":
            await self._model_command(route, argument)
        else:
            raise _RouteError("未知命令。发送 /help 查看可用命令。")

    async def _project_command(self, route: _Route, name: str) -> None:
        if name:
            project = await self._project(name)
            await self._say(route, self._select_project(route, project.id, project.title))
            return
        projects = await self.t3_client.list_projects()
        fallback = "项目：\n" + "\n".join(f"/proj {project.title}" for project in projects)
        await self._card(
            route, "build_project_picker_card", fallback, projects=projects,
            current_project_id=route.binding.default_project_id,
        )

    async def _model_command(self, route: _Route, name: str) -> None:
        if self._uses_cli() and self._current_thread(route) is None and not route.binding.inbox_thread_id:
            raise _RouteError("当前尚无活跃线程，请先发送一条消息或用 /use 选择线程后再切换模型。")
        thread = await self._target(route)
        choices = await self.t3_client.get_capabilities()
        if not name:
            fallback = "模型：\n" + "\n".join(f"/model {provider}:{model} · {label}" for provider, model, label in choices)
            await self._card(
                route, "build_model_picker_card", fallback, choices=choices,
                thread_id=thread.thread_id, current_model=thread.model,
            )
            return
        matches = [
            (provider, model) for provider, model, label in choices
            if name.casefold() in {model.casefold(), label.casefold(), f"{provider}:{model}".casefold()}
        ]
        if len(matches) != 1:
            raise _RouteError("找不到唯一匹配的模型。请运行 /model 查看选项。")
        provider, model = matches[0]
        await self._say(route, await self._select_model(thread.thread_id, provider, model))

    async def _select_model(self, thread_id: str, provider: str, model: str) -> str:
        await self.t3_client.configure_thread(thread_id, provider=provider, model=model)
        thread = self._known_thread(thread_id)
        thread.model = model
        self._remember_thread(thread)
        return f"已选模型：{model}"

    def _accessible_run(self, route: _Route, run: TrackedRun) -> bool:
        if run.channel_key != route.binding.channel_key:
            return False
        if route.role == RoleName.GUEST:
            return run.thread_id == route.binding.inbox_thread_id
        return True

    async def _answer_text(self, route: _Route, text: str) -> bool:
        run = self.state.get_latest_pending_run(route.binding.channel_key)
        if run is None:
            return False
        if not self._accessible_run(route, run):
            run = next((
                entry for entry in reversed(self.state.list_active_tracked_runs())
                if entry.pending_request_id and self._accessible_run(route, entry)
            ), None)
            if run is None:
                return False
        assert run.pending_request_id is not None
        question = await self.t3_client.read_pending_request(run.thread_id, run.pending_request_id)
        if not question.questions:
            return False
        partial = self._partial_answers(question)
        index = next(
            (index for index, item in enumerate(question.questions) if (item.key or str(index)) not in partial),
            0,
        )
        await self._say(route, await self._respond(run, question, index, text))
        return True

    def _partial_answers(self, question: PendingQuestion) -> dict[str, Any]:
        return json.loads(self.state.get_meta(f"answer:{question.thread_id}:{question.request_id}") or "{}")

    async def _respond(self, run: TrackedRun, question: PendingQuestion, index: int, value: str) -> str:
        if not 0 <= index < len(question.questions) or not value.strip():
            raise _RouteError("无效的问题编号或答案。")
        item = question.questions[index]
        values = [part.strip() for part in value.split(",")] if item.is_multi_select else [value]
        answers = []
        for answer in values:
            if answer.isdecimal() and item.options:
                position = int(answer) - 1
                if not 0 <= position < len(item.options):
                    raise _RouteError("请回复有效的选项编号。")
                answer = item.options[position]
            else:
                answer = next((label for label in item.options if label.casefold() == answer.casefold()), answer)
            answers.append(answer)
        partial = self._partial_answers(question)
        partial[item.key or str(index)] = {"answers": answers}
        answer_key = f"answer:{question.thread_id}:{question.request_id}"
        for next_index, other in enumerate(question.questions):
            if (other.key or str(next_index)) not in partial:
                self.state.set_meta(answer_key, json.dumps(partial, ensure_ascii=False))
                options = "\n".join(f"{i}. {label}" for i, label in enumerate(other.options, 1))
                return "\n".join(part for part in ("已记录。请回答下一题。", other.question, options) if part)
        await self.t3_client.respond_pending_request(run.thread_id, question.request_id, partial)
        self.state.set_meta(answer_key, "{}")
        for current in self.state.list_active_tracked_runs():
            if current.thread_id == run.thread_id and current.pending_request_id == question.request_id:
                current.pending_request_id = None
                self.state.update_tracked_run(current)
        return "已提交回答。"

    async def handle_card_action(self, event: CardActionEvent) -> CardActionAck:
        role = self.policy.resolve_role(event.platform, event.operator_id)
        if role is None or event.platform not in self.adapters:
            return CardActionAck(toast_type="error", toast_content="没有权限操作此卡片。")
        chat_type = ChatType.GROUP if event.channel_key.startswith(f"{event.platform.value}:group:") else ChatType.DM
        if event.channel_key != make_channel_key(event.platform, chat_type, event.chat_id):
            return CardActionAck(toast_type="error", toast_content="无效的卡片渠道。")
        if chat_type == ChatType.GROUP and not self.policy.is_group_allowed(event.platform, event.chat_id, role):
            return CardActionAck(toast_type="error", toast_content="没有权限操作此卡片。")
        msg = IncomingMessage(
            platform=event.platform, chat_type=chat_type, chat_id=event.chat_id,
            channel_key=event.channel_key, message_id=event.open_message_id, sender_id=event.operator_id,
        )
        async with self._lock(msg, role):
            route = self._route(msg, role)
            try:
                if event.action == "answer_pending":
                    text = await self._answer_card(route, event.value)
                else:
                    command = _CARD_COMMANDS.get(event.action)
                    if command is None or not self._allowed(route, command):
                        raise _RouteError("没有权限操作此卡片。")
                    text = await self._card_command(route, event.action, event.value)
            except _RouteError as exc:
                return CardActionAck(toast_type="error", toast_content=str(exc))
            except T3ClientError as exc:
                _LOG.warning("T3 card action failed", exc_info=True)
                if "runtime_mode_escalation_denied" in str(exc):
                    return CardActionAck(
                        toast_type="warning",
                        toast_content="T3 外部 MCP 暂不支持对 auto 线程执行此操作，请在 T3 网页端操作。",
                    )
                return CardActionAck(toast_type="error", toast_content="T3 操作失败，请稍后重试。")
        return CardActionAck(toast_type="success", toast_content=text)

    async def _answer_card(self, route: _Route, value: dict[str, Any]) -> str:
        thread_id = _card_text(value, "thread_id")
        request_id = _card_text(value, "request_id")
        index = value.get("question_index")
        if type(index) is not int:
            raise _RouteError("无效的问题编号。")
        run = next((
            run for run in self.state.list_active_tracked_runs()
            if self._accessible_run(route, run) and run.thread_id == thread_id
            and run.pending_request_id == request_id
        ), None)
        if run is None:
            raise _RouteError("该问题已过期或不属于此会话。")
        question = await self.t3_client.read_pending_request(thread_id, request_id)
        return await self._respond(run, question, index, _card_text(value, "option"))

    async def _card_command(self, route: _Route, action: str, value: dict[str, Any]) -> str:
        if action == "go_inbox":
            return await self._go_inbox(route)
        if action == "toggle_sync":
            enabled = value.get("enabled")
            if type(enabled) is not bool:
                raise _RouteError("无效的同步设置。")
            return await self._set_sync(route, enabled)
        if action == "select_project":
            return self._select_project(route, _card_text(value, "project_id"), _card_text(value, "project_title"))
        thread_id = _card_text(value, "thread_id")
        if action == "stop_run":
            await self.t3_client.interrupt_thread(thread_id)
            return "已发送停止请求。"
        if action == "done_thread":
            return await self._done(route, self._known_thread(thread_id))
        if action == "select_model":
            return await self._select_model(thread_id, _card_text(value, "provider"), _card_text(value, "model"))
        thread = await self._lookup(route, thread_id)
        if action == "watch_thread":
            await self._watch(route, thread)
            return "已关注线程。"
        if not thread.title or thread.title == thread_id:
            thread.title = _card_text(value, "thread_title")
        return await self._use(route, thread)


def _card_text(value: dict[str, Any], key: str) -> str:
    text = value.get(key)
    if not isinstance(text, str) or not text.strip():
        raise _RouteError(f"卡片缺少有效字段：{key}")
    return text
