"""Canonical domain models shared across T3 IM Gateway modules."""

from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class Platform(str, Enum):
    FEISHU = "feishu"
    WEIXIN = "weixin"


class ChatType(str, Enum):
    DM = "dm"
    GROUP = "group"


class BindMode(str, Enum):
    INDEPENDENT = "independent"
    SHARED = "shared"


class RoleName(str, Enum):
    OWNER = "owner"
    GUEST = "guest"


class PolicyMode(str, Enum):
    STANDARD = "standard"
    QUERY_ONLY = "query_only"


TERMINAL_RUN_STATUSES: frozenset[str] = frozenset(
    {"completed", "interrupted", "failed", "cancelled", "rolled_back"}
)


def make_channel_key(platform: Platform, chat_type: ChatType, chat_id: str) -> str:
    """Build a stable canonical channel key for routing and persistence."""
    return f"{platform.value}:{chat_type.value}:{chat_id}"


class IncomingAttachment(BaseModel):
    """Attachment metadata carried by an inbound IM message."""

    filename: str
    mime_type: str = "application/octet-stream"
    attachment_type: str = "file"  # "image" or "file"
    data: bytes | None = None
    platform_key: str | None = None
    message_id: str | None = None
    size_bytes: int = 0


class IncomingMessage(BaseModel):
    """Normalized inbound message from any IM adapter."""

    platform: Platform
    chat_type: ChatType
    chat_id: str
    channel_key: str
    message_id: str
    sender_id: str
    sender_name: str = ""
    text: str = ""
    is_mention_bot: bool = False
    reply_to_message_id: str | None = None
    quoted_text: str | None = None
    attachments: list[IncomingAttachment] = Field(default_factory=list)
    context_token: str | None = None
    raw_timestamp: float = 0.0


class CardActionEvent(BaseModel):
    """Normalized interactive card callback event (e.g., Feishu card.action.trigger)."""

    platform: Platform
    chat_id: str
    channel_key: str
    open_message_id: str
    operator_id: str
    action: str
    value: dict[str, Any] = Field(default_factory=dict)
    token: str | None = None


class CardActionAck(BaseModel):
    """Synchronous acknowledgment returned to the IM platform within callback timeout."""

    toast_type: str = "info"  # "info" | "success" | "warning" | "error"
    toast_content: str = ""
    updated_card: dict[str, Any] | None = None


class RouteBinding(BaseModel):
    """Persisted routing state for one IM channel (DM or group)."""

    channel_key: str
    platform: Platform
    chat_type: ChatType
    chat_id: str
    role_scope: str = "owner"  # "owner" | "guest" | "group"
    bind_mode: BindMode = BindMode.INDEPENDENT
    active_thread_id: str | None = None
    active_thread_title: str | None = None
    inbox_thread_id: str | None = None
    default_project_id: str | None = None
    default_project_title: str | None = None
    last_message_at: float | None = None
    updated_at: float = 0.0


class SharedSyncSlot(BaseModel):
    """Shared target slot used by owner channels with `/sync on`."""

    slot_name: str = "owner"
    thread_id: str | None = None
    thread_title: str | None = None
    project_id: str | None = None
    project_title: str | None = None
    updated_at: float = 0.0


class TrackedRun(BaseModel):
    """Active or watched T3 run monitored by the background Watcher."""

    id: int | None = None
    run_id: str | None = None
    thread_id: str
    thread_title: str = ""
    project_title: str = ""
    channel_key: str
    platform: Platform
    chat_id: str
    status_message_id: str | None = None
    reply_to_message_id: str | None = None
    origin: str = "im"  # "im" | "watch"
    last_status: str = "running"
    pending_request_id: str | None = None
    notified_terminal: bool = False
    created_at: float = 0.0
    updated_at: float = 0.0


class T3Project(BaseModel):
    """Summary of a T3 Code project returned by `t3_project_list`."""

    id: str
    title: str
    workspace_root: str = ""
    default_provider: str | None = None
    default_model: str | None = None
    default_options: dict[str, Any] = Field(default_factory=dict)


class T3Thread(BaseModel):
    """Summary of a T3 Code thread returned by `t3_thread_list` or `t3_thread_read`."""

    thread_id: str
    project_id: str | None = None
    project_title: str = ""
    title: str = ""
    link: str = ""
    status: str = "idle"
    latest_run_id: str | None = None
    active_run_id: str | None = None
    provider_instance_id: str | None = None
    model: str | None = None
    runtime_mode: str | None = None
    settled: bool = False
    pending_request_count: int = 0
    updated_at: str = ""


class PendingQuestionItem(BaseModel):
    """One question entry inside a T3 pending user request."""

    question: str
    options: list[str] = Field(default_factory=list)
    is_multi_select: bool = False
    key: str | None = None


class PendingQuestion(BaseModel):
    """A pending `ask_question` request fetched via `t3_pending_request`."""

    request_id: str
    thread_id: str
    questions: list[PendingQuestionItem] = Field(default_factory=list)
    raw: dict[str, Any] = Field(default_factory=dict)


class NotifyRequest(BaseModel):
    """Outbound notification payload accepted by the local notify socket & CLI."""

    channel: str = "feishu"  # "feishu" | "weixin" | "all"
    title: str
    body: str
    thread_id: str | None = None
    thread_link: str | None = None
    level: str = "info"  # "info" | "success" | "warning" | "error"
