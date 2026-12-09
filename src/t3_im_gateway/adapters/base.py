"""Abstract IM adapter contract implemented by Feishu and WeChat adapters."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from typing import Any

from t3_im_gateway.models import (
    CardActionAck,
    CardActionEvent,
    IncomingAttachment,
    IncomingMessage,
    Platform,
)

MessageHandler = Callable[[IncomingMessage], Awaitable[None]]
CardActionHandler = Callable[[CardActionEvent], Awaitable[CardActionAck]]


class IMAdapter(ABC):
    """Protocol implemented by every messaging platform adapter."""

    platform: Platform

    def __init__(self) -> None:
        self._on_message: MessageHandler | None = None
        self._on_card_action: CardActionHandler | None = None

    def set_handlers(
        self,
        on_message: MessageHandler,
        on_card_action: CardActionHandler | None = None,
    ) -> None:
        self._on_message = on_message
        self._on_card_action = on_card_action

    @abstractmethod
    async def start(self) -> None:
        """Start receiving events from the messaging platform."""

    @abstractmethod
    async def stop(self) -> None:
        """Gracefully stop connections and background tasks."""

    @abstractmethod
    async def send_text(
        self,
        chat_id: str,
        text: str,
        reply_to: str | None = None,
    ) -> str | None:
        """Send a plain text message; returns the platform message ID if available."""

    async def send_card(
        self,
        chat_id: str,
        card: dict[str, Any],
        reply_to: str | None = None,
        fallback_text: str = "",
    ) -> str | None:
        """Send an interactive card; defaults to sending fallback_text on plain-text platforms."""
        return await self.send_text(chat_id, fallback_text or "(card)", reply_to=reply_to)

    async def update_card(self, message_id: str, card: dict[str, Any]) -> bool:
        """Update an existing interactive card in place. Returns False if unsupported."""
        return False

    async def add_reaction(self, message_id: str, emoji: str) -> bool:
        """Attach an acknowledgment emoji reaction to an inbound message."""
        return False

    async def download_attachment(self, attachment: IncomingAttachment) -> bytes:
        """Download binary bytes for an inbound attachment."""
        if attachment.data is not None:
            return attachment.data
        raise NotImplementedError(f"{self.platform.value} adapter does not support attachment download")

    async def get_chat_name(self, chat_id: str) -> str | None:
        """Resolve a human-readable group/chat name when available."""
        return None
