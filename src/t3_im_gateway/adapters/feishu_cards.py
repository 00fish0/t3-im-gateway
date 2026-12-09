"""Feishu Card JSON 2.0 builders and gateway callback payloads."""

from __future__ import annotations

import json
import re
from typing import Any

from t3_im_gateway.models import PendingQuestion, T3Project, T3Thread

_STATUS = {
    "idle": ("空闲", "grey"),
    "running": ("运行中", "blue"),
    "waiting": ("等待回复", "orange"),
    "completed": ("已完成", "green"),
    "failed": ("失败", "red"),
    "interrupted": ("已停止", "orange"),
    "cancelled": ("已取消", "orange"),
    "rolled_back": ("已回滚", "orange"),
}
_TRUNCATION = "内容过长，已截断。"
_FENCE = re.compile(r"^[ \t]{0,3}(`{3,}|~{3,})(.*)$", re.MULTILINE)
_MD_LINK = re.compile(r"^\[([^\]]+)\]\(([^)]+)\)$")


def _format_thread_link(thread_link: str) -> str:
    """Format a T3 thread link safely for Feishu Card 2.0 markdown."""
    link = thread_link.strip()
    if not link:
        return ""
    match = _MD_LINK.match(link)
    if match:
        title, target = match.group(1), match.group(2).strip()
        if target.startswith(("http://", "https://")):
            return f"[打开 T3 线程 · {_label(title, 40)}]({target})"
        return f"T3 线程：`{target}`"
    if link.startswith(("http://", "https://")):
        return f"[打开 T3 线程]({link})"
    return f"T3 线程：`{link}`"


def _plain(text: str) -> dict[str, str]:
    return {"tag": "plain_text", "content": text}


def _markdown(content: str) -> dict[str, str]:
    return {"tag": "markdown", "content": content}


def _label(text: str, limit: int = 120) -> str:
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _json_size(value: Any) -> int:
    # In send/patch requests, the card JSON is itself a quoted JSON string.
    encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return len(json.dumps(encoded, ensure_ascii=False).encode())


def _truncate(text: str, budget: int = 24000) -> str:
    if _json_size(text) <= budget:
        return text
    low, high = 0, min(len(text), budget)
    while low < high:
        middle = (low + high + 1) // 2
        if _json_size(text[:middle]) <= budget - 256:
            low = middle
        else:
            high = middle - 1
    prefix = text[:low].rstrip()
    # Prefer a nearby line boundary and keep the notice outside any code block.
    line_break = prefix.rfind("\n")
    if line_break > low * 0.9:
        prefix = prefix[:line_break]
    fence = ""
    fence_start = 0
    for match in _FENCE.finditer(prefix):
        marker, remainder = match.groups()
        if not fence:
            fence = marker
            fence_start = match.start()
        elif marker.startswith(fence) and not remainder.strip():
            fence = ""
    if fence:
        prefix = prefix + "\n" + fence if len(fence) <= 32 else prefix[:fence_start].rstrip()
    return prefix + "\n\n" + _TRUNCATION


def _button(label: str, action: str, **value: Any) -> dict[str, Any]:
    return {
        "tag": "button",
        "type": "danger" if action == "stop_run" else "default",
        "text": _plain(_label(label, 60)),
        "behaviors": [{"type": "callback", "value": {"action": action, **value}}],
    }


def _button_row(*buttons: dict[str, Any]) -> dict[str, Any]:
    return {
        "tag": "column_set",
        "flex_mode": "flow",
        "columns": [{"tag": "column", "width": "auto", "elements": [button]} for button in buttons],
    }


def _card(
    title: str,
    elements: list[dict[str, Any]],
    *,
    note: str,
    template: str = "blue",
    subtitle: str = "",
) -> dict[str, Any]:
    header: dict[str, Any] = {"title": _plain(_label(title)), "template": template}
    if subtitle:
        header["subtitle"] = _plain(_label(subtitle))
    footnote = {"tag": "markdown", "content": note, "text_size": "notation"}
    body: list[dict[str, Any]] = [footnote]
    card = {
        "schema": "2.0",
        "config": {"wide_screen_mode": True, "update_multi": True},
        "header": header,
        "body": {"elements": body},
    }
    # Keep room for the send envelope and the 200-component limit. Preserve
    # the input ordering so that numbered fallbacks match the conversation.
    size = _json_size(card)
    components = 1
    for element in elements:
        element_size = _json_size(element)
        count = 1 + 2 * len(element.get("columns", []))
        if size + element_size > 28500 or components + count > 195:
            footnote["content"] = f"仅显示部分内容。{note}"
            break
        body.insert(-1, element)
        components += count
        size += element_size
    return card


def _subtitle(project: str, thread: str, model: str | None = None) -> str:
    return " · ".join(_label(value, 45) for value in (project, thread, model) if value)


def _sync_button(synced: bool) -> dict[str, Any]:
    return _button("关闭同步" if synced else "开启同步", "toggle_sync", enabled=not synced)


def build_status_card(
    *,
    title: str,
    project_title: str,
    thread_id: str,
    thread_title: str,
    status: str = "running",
    detail: str = "",
    synced: bool = False,
    model: str | None = None,
    show_stop: bool = True,
) -> dict[str, Any]:
    label, template = _STATUS.get(status, (_label(status, 40), "grey"))
    elements = [
        _markdown(f"**{label}** · {'已同步' if synced else '独立会话'}"),
    ]
    if detail:
        elements.append(_markdown(_truncate(detail)))
    if show_stop:
        elements.append(_button("停止运行", "stop_run", thread_id=thread_id))
    return _card(
        title or "运行状态",
        elements,
        template=template,
        subtitle=_subtitle(project_title, thread_title, model),
        note="可发送 `/stop` 停止运行。" if show_stop else "发送 `/help` 查看命令。",
    )


def build_reply_card(
    *,
    thread_id: str,
    thread_title: str,
    project_title: str,
    reply_text: str,
    thread_link: str = "",
    status: str = "completed",
    is_inbox: bool = False,
    is_owner: bool = True,
    synced: bool = False,
    model: str | None = None,
    is_current: bool = True,
    spawned_threads: list[T3Thread] | None = None,
) -> dict[str, Any]:
    label, template = _STATUS.get(status, (_label(status, 40), "grey"))
    elements = [_markdown(_truncate(reply_text or "（无文本回复）"))]
    if thread_link and len(thread_link) <= 1024:
        elements.append(_markdown(_format_thread_link(thread_link)))
    note = "发送 `/help` 查看命令。"
    if is_owner:
        buttons = [_sync_button(synced)]
        if spawned_threads:
            spawn_buttons = [
                _button(
                    f"切换 · {_label(item.title or item.thread_id, 20)}",
                    "use_thread",
                    thread_id=item.thread_id,
                    thread_title=item.title or item.thread_id,
                )
                for item in spawned_threads[:2]
            ]
            buttons[0:0] = spawn_buttons
            note = "已自动跟踪新开线程，有提问或完成后会自动推送。"
        elif not is_inbox:
            if is_current:
                buttons[0:0] = [
                    _button("返回 Inbox", "go_inbox"),
                    _button("结束线程", "done_thread", thread_id=thread_id),
                ]
                note = "可发送 `/inbox` 返回收件箱，或 `/done` 结束当前线程。"
            else:
                buttons[0:0] = [
                    _button(
                        "切换继续聊",
                        "use_thread",
                        thread_id=thread_id,
                        thread_title=thread_title or thread_id,
                    ),
                    _button("结束线程", "done_thread", thread_id=thread_id),
                ]
                note = "当前焦点仍在收件箱；点「切换继续聊」或发 `/use` 可进入该线程。"
        note += " `/sync on|off` 切换同步。"
        elements.append(_button_row(*buttons))
    return _card(
        label,
        elements,
        template=template,
        subtitle=_subtitle(project_title, thread_title, model),
        note=note,
    )


def build_thread_list_card(
    *,
    threads: list[T3Thread],
    current_thread_id: str | None,
    scope_label: str,
    synced: bool = False,
) -> dict[str, Any]:
    elements: list[dict[str, Any]] = []
    for index, thread in enumerate(threads, start=1):
        title = thread.title or thread.thread_id
        current = " · 当前" if thread.thread_id == current_thread_id else ""
        elements.append(
            {
                "tag": "div",
                "text": _plain(f"{index}. {_label(title)} · {_label(thread.status, 40)}{current}"),
            }
        )
        elements.append(
            _button_row(
                _button("切换", "use_thread", thread_id=thread.thread_id, thread_title=title),
                _button("订阅", "watch_thread", thread_id=thread.thread_id),
            )
        )
    if not elements:
        elements.append(_markdown("暂无线程。"))
    return _card(
        "T3 线程",
        elements,
        subtitle=_subtitle(scope_label, "已同步" if synced else "独立会话"),
        note="可发送 `/use 序号` 切换线程，或 `/watch 序号` 订阅。",
    )


def build_project_picker_card(
    *, projects: list[T3Project], current_project_id: str | None
) -> dict[str, Any]:
    elements = [
        _button(
            project.title + (" · 当前" if project.id == current_project_id else ""),
            "select_project",
            project_id=project.id,
            project_title=project.title,
        )
        for project in projects
    ]
    return _card(
        "选择默认项目",
        elements or [_markdown("暂无可选项目。")],
        note="也可发送 `/proj 项目名`。",
    )


def build_model_picker_card(
    *,
    thread_id: str,
    choices: list[tuple[str, str, str]],
    current_model: str | None = None,
) -> dict[str, Any]:
    elements = [
        _button(
            label + (" · 当前" if model == current_model else ""),
            "select_model",
            thread_id=thread_id,
            provider=provider,
            model=model,
        )
        for provider, model, label in choices
    ]
    return _card(
        "选择模型",
        elements or [_markdown("暂无可选模型。")],
        note="也可发送 `/model 模型名`。",
    )


def build_pending_question_card(
    *, question: PendingQuestion, thread_title: str = "", project_title: str = ""
) -> dict[str, Any]:
    elements = []
    for question_index, item in enumerate(question.questions):
        elements.append(_markdown(_truncate(f"**{question_index + 1}.** {item.question}", 2000)))
        buttons = [
            _button(
                f"{number}. {option}",
                "answer_pending",
                thread_id=question.thread_id,
                request_id=question.request_id,
                question_index=question_index,
                option=option,
            )
            for number, option in enumerate(item.options, start=1)
        ]
        elements.extend(_button_row(*buttons[i : i + 2]) for i in range(0, len(buttons), 2))
    return _card(
        "等待你的回复",
        elements or [_markdown("请在会话中回复。")],
        template="orange",
        subtitle=_subtitle(project_title, thread_title),
        note="按题顺序回复，可用选项序号（如 `1`）。多选用逗号分隔（如 `1,2`）。",
    )


def build_help_card(
    *, is_owner: bool, current_project: str = "", current_thread: str = "", synced: bool = False
) -> dict[str, Any]:
    elements = [_markdown("`/help` 查看帮助 · `/clear` 清空当前会话上下文")]
    if is_owner:
        elements.extend(
            [
                _markdown(
                    "`/new [任务]` 新建线程 · `/list [all]` 查看线程 · `/use 序号或 ID` 切换\n"
                    "`/inbox` 返回 Inbox · `/done` 结束线程 · `/stop` 停止运行\n"
                    "`/proj [项目]` 选择项目 · `/model [模型]` 选择模型 · `/watch 序号或 ID` 订阅"
                ),
                _sync_button(synced),
            ]
        )
    return _card(
        "T3 命令帮助",
        elements,
        subtitle=_subtitle(current_project, current_thread),
        note="可发送 `/sync on|off` 切换同步。" if is_owner else "直接发送消息即可开始对话。",
    )


def build_notify_card(
    *,
    title: str,
    body: str,
    level: str = "info",
    thread_id: str | None = None,
    thread_link: str | None = None,
) -> dict[str, Any]:
    template = {"success": "green", "warning": "orange", "error": "red"}.get(level, "blue")
    elements: list[dict[str, Any]] = []
    if body:
        elements.append(_markdown(_truncate(body)))
    if thread_link and len(thread_link) <= 1024:
        elements.append(_markdown(_format_thread_link(thread_link)))
    note = "发送 `/help` 查看命令。"
    if thread_id:
        elements.append(_button("订阅线程", "watch_thread", thread_id=thread_id))
        note = f"也可发送 `/watch {_label(thread_id)}` 订阅线程。"
    return _card(title or "T3 通知", elements, template=template, note=note)
