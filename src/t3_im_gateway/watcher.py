"""Deliver pending questions and terminal run updates to the originating IM chat."""

from __future__ import annotations

import asyncio
import inspect
import logging
from contextlib import suppress
from typing import Any

from t3_im_gateway.adapters.base import IMAdapter
from t3_im_gateway.config import GatewayConfig
from t3_im_gateway.models import (
    TERMINAL_RUN_STATUSES,
    BindMode,
    PendingQuestion,
    Platform,
    T3Thread,
    TrackedRun,
)

logger = logging.getLogger(__name__)


def _run_status(data: dict[str, Any], thread: dict[str, Any], run: TrackedRun) -> str:
    recent_runs = data.get("recentRuns", data.get("recent_runs", []))
    if run.run_id:
        for recent in recent_runs or []:
            if recent.get("runId", recent.get("run_id")) == run.run_id:
                return recent.get("status") or run.last_status
        thread_run_id = (
            thread.get("activeRunId")
            or thread.get("active_run_id")
            or thread.get("latestRunId")
            or thread.get("latest_run_id")
        )
        if thread_run_id and thread_run_id != run.run_id:
            return run.last_status
    return thread.get("status") or data.get("status") or run.last_status


def _question_text(question: PendingQuestion, thread_title: str) -> str:
    sections = [f"T3 needs your input — {thread_title}" if thread_title else "T3 needs your input"]
    for item in question.questions:
        options = [f"{i}. {option}" for i, option in enumerate(item.options, start=1)]
        sections.append("\n".join([item.question, *options]))
    if len(question.questions) == 1:
        item = question.questions[0]
        if item.options and not item.is_multi_select:
            sections.append("Reply with an option number.")
    return "\n\n".join(sections)


class T3Watcher:
    """Poll T3 runs tracked by the gateway and notify their originating routes."""

    def __init__(
        self,
        config: GatewayConfig,
        t3_client: Any,
        state: Any,
        adapters: dict[Platform, IMAdapter],
    ) -> None:
        self.config = config
        self.t3_client = t3_client
        self.state = state
        self.adapters = adapters
        self._task: asyncio.Task[None] | None = None
        self._poll_lock = asyncio.Lock()

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._loop(), name="t3-watcher")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _loop(self) -> None:
        while True:
            try:
                await self.poll_once()
            except Exception as exc:
                logger.warning("Could not poll tracked T3 runs: %s", exc)
            await asyncio.sleep(self.config.t3.watcher_poll_interval_sec)

    async def poll_once(self) -> None:
        async with self._poll_lock:
            for run in self.state.list_active_tracked_runs():
                adapter = self.adapters.get(run.platform)
                if adapter is None or run.notified_terminal:
                    continue
                try:
                    await self._poll_run(run, adapter)
                except Exception as exc:
                    logger.warning("Could not process tracked T3 run for %s: %s", run.thread_id, exc)

    async def _poll_run(self, run: TrackedRun, adapter: IMAdapter) -> None:
        data = await self.t3_client.read_thread(run.thread_id, limit=10)
        thread = data.get("thread") or data
        status = _run_status(data, thread, run)
        if status in TERMINAL_RUN_STATUSES:
            await self._notify_terminal(run, adapter, status)
            return

        pending_count = thread.get(
            "pendingRequestCount",
            thread.get("pending_request_count", data.get("pending_request_count", 0)),
        )
        active_run_id = thread.get("activeRunId") or thread.get("active_run_id")
        if not run.run_id or not active_run_id or run.run_id == active_run_id:
            if pending_count and pending_count > 0:
                live_title = thread.get("title") or run.thread_title
                if live_title != run.thread_title:
                    run = run.model_copy(update={"thread_title": live_title})
                await self._notify_pending(run, adapter, status)
            elif run.pending_request_id:
                self.state.update_tracked_run(
                    run.model_copy(update={"pending_request_id": None, "last_status": status})
                )

    async def _notify_pending(self, run: TrackedRun, adapter: IMAdapter, status: str) -> None:
        request_ids = await self.t3_client.list_pending_requests(run.thread_id)
        # Numbered answers address a single request on this route. Keep it selected
        # until T3 removes it from the pending list.
        if not request_ids or run.pending_request_id in request_ids:
            return
        request_id = request_ids[0]
        question = await self.t3_client.read_pending_request(run.thread_id, request_id)
        fallback = _question_text(question, run.thread_title)
        message_id = await self._deliver_question(run, adapter, question, fallback)
        if message_id is not None:
            self.state.update_tracked_run(
                run.model_copy(update={"pending_request_id": request_id, "last_status": status})
            )

    async def _deliver_question(
        self, run: TrackedRun, adapter: IMAdapter, question: PendingQuestion, fallback: str
    ) -> str | None:
        if run.platform == Platform.FEISHU and self.config.feishu.enable_cards:
            try:
                from t3_im_gateway.adapters.feishu_cards import build_pending_question_card

                card = build_pending_question_card(
                    question=question, thread_title=run.thread_title, project_title=run.project_title
                )
                return await adapter.send_card(
                    run.chat_id, card, reply_to=run.reply_to_message_id, fallback_text=fallback
                )
            except Exception as exc:
                logger.warning("Could not send Feishu question card: %s", exc)
        return await adapter.send_text(run.chat_id, fallback, reply_to=run.reply_to_message_id)

    async def _discover_spawned_threads(self, run: TrackedRun) -> list[T3Thread]:
        finder = getattr(self.t3_client, "get_launched_threads", None)
        if not callable(finder):
            return []
        try:
            maybe = finder(run.thread_id, run_id=run.run_id)
            if not inspect.isawaitable(maybe):
                return []
            launched = await maybe
        except Exception as exc:
            logger.warning("Could not inspect launched threads for %s: %s", run.thread_id, exc)
            return []
        if not isinstance(launched, list):
            return []
        active_pairs = {
            (entry.channel_key, entry.thread_id)
            for entry in self.state.list_active_tracked_runs()
        }
        tracked: list[T3Thread] = []
        for spawned in launched:
            if not isinstance(spawned, T3Thread) or not spawned.thread_id or spawned.thread_id == run.thread_id:
                continue
            tracked.append(spawned)
            self.state.set_meta(f"thread:{spawned.thread_id}", spawned.model_dump_json())
            if (run.channel_key, spawned.thread_id) in active_pairs:
                continue
            active_pairs.add((run.channel_key, spawned.thread_id))
            self.state.add_tracked_run(
                TrackedRun(
                    run_id=spawned.active_run_id or spawned.latest_run_id,
                    thread_id=spawned.thread_id,
                    thread_title=spawned.title,
                    project_title=spawned.project_title,
                    channel_key=run.channel_key,
                    platform=run.platform,
                    chat_id=run.chat_id,
                    reply_to_message_id=run.reply_to_message_id,
                    origin="auto_watch",
                    last_status=spawned.status or "running",
                )
            )
        return tracked

    def _is_inbox_thread(self, binding: Any, thread_id: str) -> bool:
        if binding and binding.inbox_thread_id == thread_id:
            return True
        return self.state.get_meta(f"inbox:{thread_id}") == "1"

    def _is_current_thread(self, binding: Any, thread_id: str) -> bool:
        if binding is None:
            return True
        if binding.bind_mode == BindMode.SHARED:
            slot = self.state.get_shared_slot()
            return slot.thread_id == thread_id
        return binding.active_thread_id == thread_id

    async def _notify_terminal(self, run: TrackedRun, adapter: IMAdapter, status: str) -> None:
        thread, reply = await self.t3_client.get_latest_assistant_reply(
            run.thread_id, run_id=run.run_id
        )
        binding = self.state.get_binding(run.channel_key)
        is_owner = bool(binding and binding.role_scope == "owner")
        is_inbox = self._is_inbox_thread(binding, run.thread_id)
        is_current = self._is_current_thread(binding, run.thread_id)
        spawned: list[T3Thread] = []
        if (
            self.config.t3.auto_watch_spawned_threads
            and status == "completed"
            and run.origin == "im"
            and is_owner
            and is_inbox
        ):
            spawned = await self._discover_spawned_threads(run)
        title = thread.title or run.thread_title or run.thread_id
        spawn_note = "已自动跟踪新线程，有提问或完成后会自动推送。" if spawned else ""
        fallback = "\n\n".join(
            part for part in (f"{title} — {status}", reply, spawn_note, thread.link) if part
        )
        message_id = await self._deliver_terminal(
            run,
            adapter,
            thread,
            status,
            title,
            reply,
            fallback,
            binding=binding,
            is_owner=is_owner,
            is_inbox=is_inbox,
            is_current=is_current,
            spawned=spawned,
        )
        if message_id is not None:
            self.state.update_tracked_run(
                run.model_copy(
                    update={
                        "status_message_id": message_id,
                        "pending_request_id": None,
                        "notified_terminal": True,
                        "last_status": status,
                    }
                )
            )

    async def _deliver_terminal(
        self,
        run: TrackedRun,
        adapter: IMAdapter,
        thread: T3Thread,
        status: str,
        title: str,
        reply: str,
        fallback: str,
        *,
        binding: Any = None,
        is_owner: bool = False,
        is_inbox: bool = False,
        is_current: bool = True,
        spawned: list[T3Thread] | None = None,
    ) -> str | None:
        if run.platform == Platform.FEISHU and self.config.feishu.enable_cards:
            try:
                from t3_im_gateway.adapters.feishu_cards import build_reply_card

                card = build_reply_card(
                    thread_id=run.thread_id,
                    thread_title=title,
                    project_title=thread.project_title or run.project_title,
                    reply_text=reply,
                    thread_link=thread.link,
                    status=status,
                    is_inbox=is_inbox,
                    is_owner=is_owner,
                    synced=bool(binding and binding.bind_mode == BindMode.SHARED),
                    model=thread.model,
                    is_current=is_current,
                    spawned_threads=spawned or None,
                )
                return await self._deliver_reply_card(run, adapter, card, fallback)
            except Exception as exc:
                logger.warning("Could not send Feishu reply card: %s", exc)
        return await adapter.send_text(run.chat_id, fallback, reply_to=run.reply_to_message_id)

    async def _deliver_reply_card(
        self, run: TrackedRun, adapter: IMAdapter, card: dict[str, Any], fallback: str
    ) -> str | None:
        if run.status_message_id:
            try:
                if await adapter.update_card(run.status_message_id, card):
                    return run.status_message_id
            except Exception as exc:
                logger.warning("Could not update Feishu reply card: %s", exc)
        return await adapter.send_card(
            run.chat_id, card, reply_to=run.reply_to_message_id, fallback_text=fallback
        )
