"""Streamable HTTP client for the local T3 Code MCP server."""

from __future__ import annotations

import asyncio
import json
import re
from itertools import count
from typing import Any

import httpx

from t3_im_gateway.config import T3Config
from t3_im_gateway.models import (
    IncomingAttachment,
    PendingQuestion,
    PendingQuestionItem,
    T3Project,
    T3Thread,
)

_PROTOCOL_VERSION = "2025-03-26"


class T3ClientError(RuntimeError):
    """Transport, JSON-RPC, or T3 tool failure."""


class _ExpiredSession(T3ClientError):
    pass


def _present(**fields: Any) -> dict[str, Any]:
    return {key: value for key, value in fields.items() if value is not None}


def _parse_model_options(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return {str(key): value for key, value in raw.items() if value is not None}
    if isinstance(raw, list):
        parsed: dict[str, Any] = {}
        for item in raw:
            if isinstance(item, dict) and item.get("id") and item.get("value") is not None:
                parsed[str(item["id"])] = item["value"]
        return parsed
    return {}


def _format_model_options(options: dict[str, Any] | None) -> list[dict[str, Any]] | None:
    if not options:
        return None
    formatted = [{"id": str(key), "value": value} for key, value in options.items() if value is not None]
    return formatted or None


def _model_selection(
    provider: str | None,
    model: str | None,
    options: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    if not model:
        return None
    return _present(instanceId=provider, model=model, options=_format_model_options(options))


def _project(data: dict[str, Any]) -> T3Project:
    selection = data.get("defaultModelSelection") or {}
    return T3Project(
        id=data["id"],
        title=data["title"],
        workspace_root=data.get("workspaceRoot") or "",
        default_provider=selection.get("instanceId") or selection.get("provider"),
        default_model=selection.get("model"),
        default_options=_parse_model_options(selection.get("options")),
    )


def _thread(data: dict[str, Any]) -> T3Thread:
    return T3Thread(
        thread_id=data.get("threadId") or data["id"],
        project_id=data.get("projectId"),
        project_title=data.get("projectTitle") or (data.get("project") or {}).get("title") or "",
        title=data.get("title") or "",
        link=data.get("link") or "",
        status=data.get("status") or "idle",
        latest_run_id=data.get("latestRunId"),
        active_run_id=data.get("activeRunId"),
        provider_instance_id=data.get("providerInstanceId"),
        model=data.get("model"),
        runtime_mode=data.get("runtimeMode"),
        settled=bool(data.get("settled")),
        pending_request_count=data.get("pendingRequestCount") or 0,
        updated_at=data.get("updatedAt") or "",
    )


class T3Client:
    def __init__(self, config: T3Config, transport: httpx.AsyncBaseTransport | None = None):
        self._url = httpx.URL(config.mcp_url)
        token = config.resolve_token()
        self._auth = {"Authorization": f"Bearer {token}"} if token else {}
        self._timeout = config.request_timeout_sec
        self._cli_path = config.cli_path
        self._cli_base_dir = config.cli_base_dir
        self._http = httpx.AsyncClient(timeout=config.request_timeout_sec, transport=transport)
        self._initialize_lock = asyncio.Lock()
        self._session: tuple[str | None, str] | None = None
        self._ids = count(1)

    @property
    def has_cli(self) -> bool:
        return bool(self._cli_path)

    async def _run_cli(self, subargs: list[str], *, stdin_text: str | None = None) -> dict[str, Any]:
        if not self._cli_path:
            raise T3ClientError("t3 CLI path is not configured")
        cmd = [self._cli_path, *subargs]
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.PIPE if stdin_text is not None else asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            payload = stdin_text.encode("utf-8") if stdin_text is not None else None
            stdout, stderr = await asyncio.wait_for(proc.communicate(payload), timeout=self._timeout)
        except TimeoutError as exc:
            with suppress_os_error():
                proc.kill()
            raise T3ClientError(f"t3 CLI timed out after {self._timeout}s") from exc
        except OSError as exc:
            raise T3ClientError(f"Failed to execute t3 CLI: {exc}") from exc
        out_text = stdout.decode("utf-8", errors="replace").strip()
        err_text = stderr.decode("utf-8", errors="replace").strip()
        if proc.returncode != 0:
            raise T3ClientError(f"t3 CLI exited {proc.returncode}: {err_text or out_text}")
        if not out_text:
            raise T3ClientError("t3 CLI returned empty output")
        try:
            decoded = json.loads(out_text)
        except ValueError:
            decoded = None
            for line in reversed(out_text.splitlines()):
                line = line.strip()
                if line.startswith("{"):
                    try:
                        decoded = json.loads(line)
                        break
                    except ValueError:
                        continue
            if not isinstance(decoded, dict):
                raise T3ClientError(f"t3 CLI returned non-JSON output: {out_text[:500]}") from None
        if not isinstance(decoded, dict):
            raise T3ClientError(f"t3 CLI returned unexpected JSON: {out_text[:500]}")
        return decoded

    async def __aenter__(self) -> T3Client:
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.close()

    async def close(self) -> None:
        await self._http.aclose()

    async def _rpc(
        self, method: str, params: dict[str, Any] | None, session: tuple[str | None, str] | None
    ) -> tuple[dict[str, Any], str | None]:
        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        request_id = None
        if method != "notifications/initialized":
            request_id = payload["id"] = next(self._ids)
        headers = {**self._auth, "Accept": "application/json, text/event-stream"}
        if session is not None:
            session_id, version = session
            headers["MCP-Protocol-Version"] = version
            if session_id:
                headers["Mcp-Session-Id"] = session_id
        try:
            async with self._http.stream("POST", self._url, json=payload, headers=headers) as response:
                if response.is_error:
                    if session is not None and response.status_code == 404:
                        raise _ExpiredSession("MCP session expired (HTTP 404)")
                    body = (await response.aread()).decode(errors="replace")
                    if session is not None and _invalid_session(body):
                        raise _ExpiredSession("MCP session is invalid")
                    raise T3ClientError(f"{method} returned HTTP {response.status_code}: {body[:500]}")
                received_id = response.headers.get("Mcp-Session-Id")
                if request_id is None:
                    return {}, received_id
                if response.headers.get("Content-Type", "").lower().startswith("text/event-stream"):
                    envelope = await self._read_sse(response, request_id)
                else:
                    await response.aread()
                    envelope = response.json()
        except httpx.HTTPError as exc:
            raise T3ClientError(f"{method} transport failed: {exc}") from exc
        except ValueError as exc:
            raise T3ClientError(f"{method} returned invalid JSON: {exc}") from exc
        if not isinstance(envelope, dict):
            raise T3ClientError(f"{method} returned an invalid JSON-RPC envelope")
        if error := envelope.get("error"):
            detail = error.get("message", str(error)) if isinstance(error, dict) else str(error)
            if session is not None and _invalid_session(detail):
                raise _ExpiredSession(detail)
            raise T3ClientError(f"{method} JSON-RPC error: {detail}")
        if envelope.get("id") != request_id or not isinstance(envelope.get("result"), dict):
            raise T3ClientError(f"{method} did not return a matching JSON-RPC result")
        return envelope["result"], received_id

    @staticmethod
    async def _read_sse(response: httpx.Response, request_id: int) -> dict[str, Any]:
        parts = []
        async for line in response.aiter_lines():
            if line.startswith("data:"):
                parts.append(line.removeprefix("data:").lstrip(" "))
            elif not line and parts:
                envelope = json.loads("\n".join(parts))
                parts.clear()
                if isinstance(envelope, dict) and (
                    envelope.get("id") == request_id
                    or (envelope.get("id") is None and envelope.get("error"))
                ):
                    return envelope
        if parts:
            envelope = json.loads("\n".join(parts))
            if isinstance(envelope, dict):
                return envelope
        raise T3ClientError("SSE stream closed before a matching JSON-RPC result arrived")

    async def _ensure_session(
        self, expired: tuple[str | None, str] | None = None
    ) -> tuple[str | None, str]:
        async with self._initialize_lock:
            if self._session is expired:
                self._session = None
            if self._session is None:
                result, session_id = await self._rpc(
                    "initialize",
                    {
                        "protocolVersion": _PROTOCOL_VERSION,
                        "capabilities": {},
                        "clientInfo": {"name": "t3-im-gateway", "version": "0.1.0"},
                    },
                    None,
                )
                session = (session_id, result.get("protocolVersion") or _PROTOCOL_VERSION)
                await self._rpc("notifications/initialized", None, session)
                self._session = session
            return self._session

    async def call_tool(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        session = await self._ensure_session()
        try:
            result, _ = await self._rpc("tools/call", {"name": name, "arguments": arguments}, session)
        except _ExpiredSession:
            session = await self._ensure_session(expired=session)
            result, _ = await self._rpc("tools/call", {"name": name, "arguments": arguments}, session)

        content = result.get("content") or []
        detail = content[0].get("text") if content and isinstance(content[0], dict) else None
        if result.get("isError"):
            raise T3ClientError(f"{name}: {detail or result.get('structuredContent') or 'tool failed'}")
        structured = result.get("structuredContent")
        if isinstance(structured, dict):
            return structured
        if detail:
            try:
                decoded = json.loads(detail)
            except ValueError as exc:
                raise T3ClientError(f"{name} returned non-JSON content: {detail[:500]}") from exc
            if isinstance(decoded, dict):
                return decoded
        raise T3ClientError(f"{name} returned no JSON object")

    async def list_projects(self, limit: int = 50) -> list[T3Project]:
        result = await self.call_tool("t3_project_list", {"limit": limit})
        return [_project(item) for item in result.get("projects", [])]

    async def create_project(
        self,
        title: str,
        workspace_root: str | None = None,
        create_if_missing: bool = True,
        default_provider: str | None = None,
        default_model: str | None = None,
    ) -> T3Project:
        result = await self.call_tool("t3_project_create", _present(
            title=title, workspaceRoot=workspace_root, createWorkspaceRootIfMissing=create_if_missing,
            defaultModelSelection=_model_selection(default_provider, default_model),
        ))
        return _project(result.get("project", result))

    async def list_threads(
        self, *, project_id: str | None = None, all_projects: bool = False,
        limit: int = 20, settled: bool | None = None,
    ) -> list[T3Thread]:
        effective_all = all_projects or project_id is None
        result = await self.call_tool("t3_thread_list", _present(
            projectId=project_id,
            allProjects=True if effective_all else None,
            limit=limit,
            settled=settled,
        ))
        return [_thread(item) for item in result.get("threads", [])]

    async def launch_thread(
        self, *, title: str, project_id: str, message: str | None = None,
        runtime_mode: str = "auto", provider: str | None = None, model: str | None = None,
        options: dict[str, Any] | None = None,
        client_request_id: str | None = None,
    ) -> dict[str, Any]:
        if self._cli_path and runtime_mode != "approval-required" and message and message.strip():
            args = ["thread", "start"]
            if self._cli_base_dir:
                args.extend(["--base-dir", self._cli_base_dir])
            args.extend(["--title", title])
            if provider and model:
                args.extend(["--provider", provider, "--model", model])
                for opt_id, opt_val in (options or {}).items():
                    if opt_val is None:
                        continue
                    formatted_val = (
                        "true" if opt_val is True
                        else "false" if opt_val is False
                        else str(opt_val)
                    )
                    args.extend(["--option", f"{opt_id}={formatted_val}"])
            args.extend(["--json", project_id, "-"])
            result = await self._run_cli(args, stdin_text=message)
            result.setdefault("status", "running")
            return result
        return await self.call_tool("t3_thread_launch", _present(
            title=title, projectId=project_id, message=message, runtimeMode=runtime_mode,
            modelSelection=_model_selection(provider, model, options), clientRequestId=client_request_id,
        ))

    async def send_message(
        self, *, thread_id: str, message: str, fresh_context: bool = False,
        mode: str = "auto", client_request_id: str | None = None,
    ) -> dict[str, Any]:
        if self._cli_path and not fresh_context:
            args = ["thread", "send"]
            if self._cli_base_dir:
                args.extend(["--base-dir", self._cli_base_dir])
            args.extend(["--json", thread_id, "-"])
            return await self._run_cli(args, stdin_text=message)
        return await self.call_tool("t3_thread_send", _present(
            threadId=thread_id, message=message, freshContext=fresh_context,
            mode=mode, clientRequestId=client_request_id,
        ))

    async def read_thread(
        self,
        thread_id: str,
        *,
        limit: int = 10,
        view: str = "messages",
        max_chars_per_item: int | None = None,
    ) -> dict[str, Any]:
        return await self.call_tool(
            "t3_thread_read",
            _present(
                threadId=thread_id,
                limit=limit,
                view=view,
                maxCharsPerItem=max_chars_per_item,
            ),
        )

    async def get_launched_threads(
        self, thread_id: str, run_id: str | None = None,
    ) -> list[T3Thread]:
        """Extract threads launched via `t3_thread_launch` / `create_threads` in a run."""
        result = await self.read_thread(
            thread_id, limit=50, view="activity", max_chars_per_item=16000,
        )
        items = result.get("items", result.get("messages", []))
        launched: list[T3Thread] = []
        seen: set[str] = {thread_id}
        for item in items:
            if not isinstance(item, dict):
                continue
            if run_id is not None and item.get("runId") != run_id:
                continue
            if item.get("status") in {"failed", "error"}:
                continue
            kind = str(item.get("type") or "")
            if kind not in {"dynamic_tool", "tool_call", "mcp_tool", "mcp_tool_call", "tool_use"}:
                continue
            for entry in _extract_launched_threads(item.get("text")):
                if entry.thread_id and entry.thread_id not in seen:
                    seen.add(entry.thread_id)
                    launched.append(entry)
        return launched

    async def get_latest_assistant_reply(
        self, thread_id: str, run_id: str | None = None,
    ) -> tuple[T3Thread, str]:
        result = await self.read_thread(thread_id, limit=100)
        thread = _thread(result.get("thread", result))
        items = result.get("items", result.get("messages", []))
        if any(isinstance(item, dict) and "position" in item for item in items):
            ordered = sorted(items, key=lambda it: it.get("position", -1), reverse=True)
        else:
            ordered = items
        for item in ordered:
            if run_id is not None and item.get("runId") != run_id:
                continue
            role = item.get("role") or item.get("createdBy")
            kind = item.get("type", "")
            if kind in {"assistant_message", "assistantMessage", "assistant-message", "assistant", "agentMessage"} or (
                role in {"assistant", "agent"} and kind in {"", "message"}
            ):
                if reply := item.get("text"):
                    return thread, reply
        return thread, ""

    async def interrupt_thread(self, thread_id: str) -> dict[str, Any]:
        return await self.call_tool("t3_thread_interrupt", {"threadId": thread_id})

    async def configure_thread(
        self,
        thread_id: str,
        *,
        provider: str | None = None,
        model: str | None = None,
        options: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return await self.call_tool("t3_thread_configure", _present(
            threadId=thread_id, modelSelection=_model_selection(provider, model, options),
        ))

    async def settle_thread(self, thread_id: str, settled: bool = True) -> dict[str, Any]:
        return await self.call_tool("t3_thread_organize", {
            "threadId": thread_id, "action": "settle" if settled else "unsettle",
        })

    async def get_capabilities(self) -> list[tuple[str, str, str]]:
        result = await self.call_tool("orchestrator_capabilities", {})
        return [
            (provider["providerInstanceId"], model["id"], model.get("label") or model["id"])
            for provider in result.get("providers", [])
            if provider.get("canRunChildTask", True)
            for model in provider.get("models", [])
        ]

    async def list_pending_requests(self, thread_id: str) -> list[str]:
        result = await self.call_tool("t3_pending_request", {"action": "list", "threadId": thread_id})
        entries = result.get("requestIds") or result.get("requests") or result.get("pendingRequests") or []
        return [
            request_id
            for item in entries
            if (request_id := item if isinstance(item, str) else item.get("requestId") or item.get("id"))
        ]

    async def read_pending_request(self, thread_id: str, request_id: str) -> PendingQuestion:
        result = await self.call_tool("t3_pending_request", {
            "action": "read", "threadId": thread_id, "requestId": request_id,
        })
        request = result.get("request", result)
        body = request.get("params") or request.get("payload") or request
        return PendingQuestion(
            thread_id=thread_id, request_id=request_id, raw=result,
            questions=[
                PendingQuestionItem(
                    question=item.get("question") or item.get("header") or "",
                    options=[
                        option if isinstance(option, str) else option["label"]
                        for option in item.get("options") or []
                    ],
                    is_multi_select=bool(item.get("isMultiSelect", item.get("multiSelect"))),
                    key=item.get("id") or item.get("key"),
                )
                for item in body.get("questions", [])
            ],
        )

    async def respond_pending_request(
        self, thread_id: str, request_id: str, answers: dict[str, Any],
    ) -> dict[str, Any]:
        return await self.call_tool("t3_pending_request", {
            "action": "respond", "threadId": thread_id, "requestId": request_id, "answers": answers,
        })

    async def upload_and_send_attachments(
        self, *, thread_id: str, attachments: list[IncomingAttachment], message: str = "",
        client_request_id: str | None = None,
    ) -> dict[str, Any]:
        # The attachment send tool currently has no clientRequestId argument.
        uploaded = []
        for attachment in attachments:
            if attachment.data is None:
                raise T3ClientError(f"Attachment {attachment.filename!r} has no downloaded bytes")
            upload = {
                "name": attachment.filename,
                "mimeType": attachment.mime_type,
                "sizeBytes": len(attachment.data),
                "type": attachment.attachment_type,
            }
            prepared = await self.call_tool("t3_attachment_prepare_upload", {"upload": upload})
            url = prepared.get("uploadUrl") or prepared.get("relativeUrl")
            attachment_id = prepared.get("attachmentId")
            if not url or not attachment_id:
                raise T3ClientError("t3_attachment_prepare_upload omitted the URL or attachment ID")
            try:
                response = await self._http.post(
                    self._url.join(url), content=attachment.data,
                    headers={**self._auth, "Content-Type": attachment.mime_type},
                )
                response.raise_for_status()
            except httpx.HTTPError as exc:
                raise T3ClientError(f"Upload failed for {attachment.filename!r}: {exc}") from exc
            uploaded.append({"id": attachment_id, **upload})
        return await self.call_tool("t3_thread_send_attachments", {
            "threadId": thread_id, "attachments": uploaded, "message": message,
        })


def _invalid_session(detail: str) -> bool:
    detail = detail.lower()
    return "session" in detail and any(
        word in detail for word in ("invalid", "expired", "not found", "unknown", "no active", "missing")
    )


_LAUNCH_TOOL_SUFFIXES = ("t3_thread_launch", "create_threads")
_OUTPUT_THREAD_ID_RE = re.compile(r'"threadId"\s*:\s*"([^"]+)"')


def _launched_entry(
    data: dict[str, Any], *, fallback_title: str = "", fallback_project_id: str | None = None,
) -> T3Thread | None:
    nested = data.get("thread") if isinstance(data.get("thread"), dict) else {}
    thread_id = data.get("threadId") or data.get("thread_id") or nested.get("threadId") or nested.get("id")
    if not isinstance(thread_id, str) or not thread_id:
        return None
    run_id = (
        data.get("runId")
        or data.get("run_id")
        or data.get("activeRunId")
        or data.get("latestRunId")
        or nested.get("activeRunId")
        or nested.get("latestRunId")
    )
    return T3Thread(
        thread_id=thread_id,
        project_id=data.get("projectId") or nested.get("projectId") or fallback_project_id,
        project_title=data.get("projectTitle") or nested.get("projectTitle") or "",
        title=data.get("title") or nested.get("title") or fallback_title,
        link=data.get("link") or nested.get("link") or "",
        status=data.get("status") or nested.get("status") or "running",
        latest_run_id=run_id,
        active_run_id=run_id,
        model=data.get("model") or nested.get("model"),
    )


def _extract_launched_threads(text: Any) -> list[T3Thread]:
    if not isinstance(text, str) or not text.strip():
        return []
    if not any(name in text for name in _LAUNCH_TOOL_SUFFIXES):
        return []
    try:
        payload = json.loads(text)
    except ValueError:
        marker = text.find('"output"')
        if marker == -1:
            return []
        return [
            T3Thread(thread_id=tid, status="running")
            for tid in _OUTPUT_THREAD_ID_RE.findall(text[marker:])
        ]
    if not isinstance(payload, dict):
        return []
    tool_name = str(payload.get("toolName") or payload.get("tool_name") or "")
    if not any(tool_name == name or tool_name.endswith(f".{name}") for name in _LAUNCH_TOOL_SUFFIXES):
        return []
    output = payload.get("output")
    if isinstance(output, str):
        try:
            output = json.loads(output)
        except ValueError:
            return []
    if not isinstance(output, dict):
        return []
    tool_input = payload.get("input") if isinstance(payload.get("input"), dict) else {}
    entries: list[T3Thread] = []
    if tool_name.endswith("create_threads"):
        raw_threads = output.get("threads") or []
        input_threads = tool_input.get("threads") or []
        for idx, item in enumerate(raw_threads):
            if not isinstance(item, dict):
                continue
            inp = input_threads[idx] if idx < len(input_threads) and isinstance(input_threads[idx], dict) else {}
            target = inp.get("target") if isinstance(inp.get("target"), dict) else {}
            if parsed := _launched_entry(
                item,
                fallback_title=str(inp.get("title") or ""),
                fallback_project_id=target.get("projectId"),
            ):
                entries.append(parsed)
    else:
        if parsed := _launched_entry(
            output,
            fallback_title=str(tool_input.get("title") or ""),
            fallback_project_id=tool_input.get("projectId"),
        ):
            entries.append(parsed)
    return entries


class suppress_os_error:
    """Context manager ignoring OSError during subprocess cleanup."""

    def __enter__(self) -> None:
        return None

    def __exit__(self, exc_type: type[BaseException] | None, *_: Any) -> bool:
        return exc_type is not None and issubclass(exc_type, OSError)
