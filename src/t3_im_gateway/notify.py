"""Owner-only notifications over a local Unix-domain socket."""

from __future__ import annotations

import argparse
import asyncio
import errno
import json
import logging
import socket
import stat
import sys
from contextlib import suppress
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from t3_im_gateway.adapters.base import IMAdapter
from t3_im_gateway.config import GatewayConfig
from t3_im_gateway.models import NotifyRequest, Platform

logger = logging.getLogger(__name__)
_MAX_PAYLOAD = 1024 * 1024
_LEVELS = ("info", "success", "warning", "error")
_CHANNELS = ("feishu", "weixin", "all")


class NotifyServer:
    """Accept local notification requests and deliver them to configured owner DMs."""

    def __init__(
        self, config: GatewayConfig, state: Any, adapters: dict[Platform, IMAdapter]
    ) -> None:
        self.config = config
        self.state = state
        self.adapters = adapters
        self.socket_path = config.resolved_notify_socket()
        self._server: asyncio.Server | None = None
        self._socket_identity: tuple[int, int] | None = None
        self._clients: dict[asyncio.Task[None], asyncio.StreamWriter] = {}
        self._lifecycle_lock = asyncio.Lock()

    async def start(self) -> None:
        async with self._lifecycle_lock:
            if self._server is not None:
                return
            self.socket_path.parent.mkdir(parents=True, exist_ok=True)
            await self._remove_stale_socket()
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                sock.bind(str(self.socket_path))
                info = self.socket_path.lstat()
                self._socket_identity = (info.st_dev, info.st_ino)
                self.socket_path.chmod(0o600)
                self._server = await asyncio.start_unix_server(
                    self._accept, sock=sock, limit=_MAX_PAYLOAD + 1
                )
            except BaseException:
                sock.close()
                self._unlink_owned_socket()
                raise

    async def stop(self) -> None:
        async with self._lifecycle_lock:
            if self._server is None:
                return
            self._server.close()
            clients = list(self._clients.items())
            for client, writer in clients:
                writer.close()
                client.cancel()
            await asyncio.gather(*(client for client, _ in clients), return_exceptions=True)
            await asyncio.gather(
                *(writer.wait_closed() for _, writer in clients), return_exceptions=True
            )
            await self._server.wait_closed()
            self._server = None
            self._unlink_owned_socket()

    async def _remove_stale_socket(self) -> None:
        try:
            info = self.socket_path.lstat()
        except FileNotFoundError:
            return
        if not stat.S_ISSOCK(info.st_mode):
            raise FileExistsError(f"Notify socket path is occupied: {self.socket_path}")
        try:
            _, writer = await asyncio.open_unix_connection(self.socket_path)
        except OSError as exc:
            if exc.errno not in (errno.ECONNREFUSED, errno.ENOENT):
                raise
            self._unlink_socket((info.st_dev, info.st_ino))
        else:
            writer.close()
            await writer.wait_closed()
            raise OSError(errno.EADDRINUSE, "Notify socket is in use", str(self.socket_path))

    def _unlink_socket(self, identity: tuple[int, int]) -> None:
        with suppress(FileNotFoundError):
            info = self.socket_path.lstat()
            if stat.S_ISSOCK(info.st_mode) and (info.st_dev, info.st_ino) == identity:
                self.socket_path.unlink()

    def _unlink_owned_socket(self) -> None:
        if self._socket_identity is not None:
            self._unlink_socket(self._socket_identity)
            self._socket_identity = None

    def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self._server is None or not self._server.is_serving():
            writer.close()
            return
        task = asyncio.create_task(self._handle(reader, writer))
        self._clients[task] = writer
        task.add_done_callback(self._clients.pop)

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        http = False
        try:
            try:
                first = await asyncio.wait_for(reader.readline(), timeout=10)
                if not first:
                    return
                http = not first.lstrip().startswith(b"{") and b" HTTP/" in first
                body = (
                    await asyncio.wait_for(self._read_http_body(first, reader), timeout=10)
                    if http
                    else first
                )
                if len(body) > _MAX_PAYLOAD:
                    raise ValueError("Notify request exceeds the payload limit")
                request = NotifyRequest.model_validate_json(body)
            except ValidationError:
                result = {"ok": False, "error": "Invalid notification JSON"}
            except (ValueError, asyncio.IncompleteReadError, asyncio.TimeoutError) as exc:
                result = {"ok": False, "error": str(exc) or "Incomplete notify request"}
            else:
                result = await self._dispatch(request)

            payload = (json.dumps(result, ensure_ascii=False) + "\n").encode("utf-8")
            if http:
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                    + f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n".encode()
                )
            writer.write(payload)
            await writer.drain()
        except OSError:
            logger.debug("Notify socket client disconnected")
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    @staticmethod
    async def _read_http_body(first: bytes, reader: asyncio.StreamReader) -> bytes:
        if first.split() != [b"POST", b"/notify", b"HTTP/1.1"]:
            raise ValueError("Expected POST /notify HTTP/1.1")
        content_length: int | None = None
        header_bytes = 0
        while True:
            line = await reader.readline()
            header_bytes += len(line)
            if header_bytes > 8192 or not line:
                raise ValueError("Invalid notify HTTP headers")
            if line in (b"\n", b"\r\n"):
                break
            key, separator, value = line.partition(b":")
            if not separator:
                raise ValueError("Invalid notify HTTP header")
            if key.lower() == b"transfer-encoding":
                raise ValueError("Notify HTTP requests require a Content-Length")
            if key.lower() == b"content-length":
                if content_length is not None or not value.strip().isdigit():
                    raise ValueError("Invalid Content-Length")
                content_length = int(value)
        if content_length is None or not 0 < content_length <= _MAX_PAYLOAD:
            raise ValueError("Invalid Content-Length")
        return await reader.readexactly(content_length)

    def _target(self, platform: Platform) -> str | None:
        if platform == Platform.FEISHU:
            return (
                (self.config.feishu.owner_dm_chat_id or "").strip()
                or self.state.get_meta("owner_feishu_dm_chat_id")
            )
        owners = self.config.weixin.owner_ids
        return (owners[0].strip() if owners else "") or self.state.get_meta(
            "owner_weixin_dm_chat_id"
        )

    async def _dispatch(self, request: NotifyRequest) -> dict[str, Any]:
        if request.channel not in _CHANNELS:
            return {"ok": False, "error": "Unknown notification channel"}
        if request.level not in _LEVELS:
            return {"ok": False, "error": "Unknown notification level"}

        platforms = list(Platform) if request.channel == "all" else [Platform(request.channel)]
        fallback = "\n\n".join(
            part for part in (request.title, request.body, request.thread_link or "") if part
        )
        results: dict[str, dict[str, Any]] = {}
        for platform in platforms:
            try:
                adapter = self.adapters.get(platform)
                if adapter is None:
                    result = {"ok": False, "error": "Adapter unavailable"}
                elif target := self._target(platform):
                    message_id = await self._deliver(adapter, platform, target, request, fallback)
                    result = (
                        {"ok": True, "message_id": message_id}
                        if message_id is not None
                        else {"ok": False, "error": "Delivery failed"}
                    )
                else:
                    result = {"ok": False, "error": "Owner DM target unavailable"}
            except Exception as exc:
                logger.warning("Notify delivery failed for %s (%s)", platform.value, type(exc).__name__)
                result = {"ok": False, "error": "Delivery failed"}
            results[platform.value] = result
        return {"ok": all(result["ok"] for result in results.values()), "results": results}

    async def _deliver(
        self,
        adapter: IMAdapter,
        platform: Platform,
        target: str,
        request: NotifyRequest,
        fallback: str,
    ) -> str | None:
        if platform == Platform.FEISHU and self.config.feishu.enable_cards:
            try:
                from t3_im_gateway.adapters.feishu_cards import build_notify_card

                card = build_notify_card(
                    title=request.title,
                    body=request.body,
                    level=request.level,
                    thread_id=request.thread_id,
                    thread_link=request.thread_link,
                )
                return await adapter.send_card(target, card, fallback_text=fallback)
            except Exception as exc:
                logger.warning("Could not send Feishu notify card (%s)", type(exc).__name__)
        return await adapter.send_text(target, fallback)


async def send_notify(socket_path: Path, request: NotifyRequest) -> dict[str, Any]:
    """Send a newline-delimited JSON request and read the result."""
    reader, writer = await asyncio.open_unix_connection(socket_path.expanduser())
    try:
        writer.write((request.model_dump_json() + "\n").encode("utf-8"))
        await writer.drain()
        reply = await reader.readline()
        if not reply:
            raise ConnectionError("Notify server closed without a response")
        result = json.loads(reply)
        if not isinstance(result, dict):
            raise ValueError("Invalid notify server response")
        return result
    finally:
        writer.close()
        with suppress(OSError):
            await writer.wait_closed()


def cli_main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="t3-im-notify", description="Notify an IM gateway owner.")
    parser.add_argument("--socket", "-s", type=Path, default=GatewayConfig().resolved_notify_socket())
    parser.add_argument("--channel", choices=_CHANNELS, default="feishu")
    parser.add_argument("--title", required=True)
    parser.add_argument("--body", required=True)
    parser.add_argument("--thread-id")
    parser.add_argument("--thread-link")
    parser.add_argument("--level", choices=_LEVELS, default="info")
    args = parser.parse_args(argv)
    request = NotifyRequest(
        channel=args.channel,
        title=args.title,
        body=args.body,
        thread_id=args.thread_id,
        thread_link=args.thread_link,
        level=args.level,
    )
    try:
        result = asyncio.run(send_notify(args.socket, request))
    except (OSError, ValueError) as exc:
        print(f"t3-im-notify: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result.get("ok") else 1
