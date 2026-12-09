# t3-im-gateway Architecture & Module Contracts

`t3-im-gateway` is a thin, T3-native IM gateway connecting **Feishu (Lark)** and **personal WeChat (iLink)** directly to a local **T3 Code** MCP server (`http://127.0.0.1:3773/mcp`).

## Core Design Principles
1. **T3 is the single brain**: No duplicate LLM runtime or session store. Every conversation lives in a T3 thread.
2. **Zero thread spam (Inbox + `freshContext`)**:
   - Each DM channel (Feishu DM, WeChat DM) and each Feishu group keeps **one reusable Inbox thread** inside the configured `Inbox` project (or `guest_project` for isolated guest users).
   - Explicit `/clear` or idle timeout (`inbox_idle_reset_mins`) calls `t3_thread_send(..., freshContext=True)` instead of spawning new junk threads.
   - Formal engineering threads are only created on `/new` (defaulting to `default_work_project`, `runtimeMode="auto"`, inheriting the work project's `defaultModelSelection` + `options`) or when the Inbox concierge explicitly launches one via `t3_thread_launch`.
   - `t3.inbox_provider`, `t3.inbox_model`, and `t3.inbox_model_options` allow running Inbox on a fast / low-reasoning profile while work threads keep full reasoning settings.
   - When `t3.auto_watch_spawned_threads` is enabled, `T3Watcher` inspects completed owner Inbox runs (`view="activity"`) for newly launched threads (`t3_thread_launch` / `create_threads`), automatically subscribes to them (`origin="auto_watch"`), and pushes their pending questions and final results back to the originating IM chat while keeping the user's focus in Inbox.
3. **Flexible cross-channel sync**:
   - Owner channels default to `independent` threads and can toggle `/sync on|off` to share the `owner` sync slot across Feishu & WeChat.
4. **Role-based isolation ready for read-only expansion**:
   - `owner`: full command set, arbitrary project/model/thread switching, `/sync`, `/watch`, `/new`, `/done`.
   - `guest`: restricted commands (`/help`, `/clear`), isolated into `guest_project` (or `Inbox` guest-scoped thread), never sees owner threads or sync slot. `policy_mode="query_only"` is supported out of the box via policy hooks and optional system prefix.
   - In group chats, `@bot` always replies using the group's reusable thread; owner retains management commands while non-owner allowlisted users remain restricted to `guest` policy and never access owner private slots.
5. **Interactive-first Feishu, lightweight WeChat**:
   - Feishu uses Card 2.0 interactive cards (`card.action.trigger` over WebSocket) with command fallbacks for every button.
   - WeChat uses iLink long-polling (`/ilink/bot/getupdates`, `/ilink/bot/sendmessage`), persisted `get_updates.buf` + `context_tokens.json`, plain-text formatting, and burst pacing.
6. **Outbound notification loop**:
   - `Watcher` monitors IM-triggered and `/watch`-subscribed runs for `completed`, `failed`, `interrupted`, `cancelled`, and `waiting` (with `t3_pending_request` interactive choices).
   - `NotifyServer` exposes a local Unix-domain HTTP socket (`t3-im-notify` CLI) allowing T3 agents and cron tasks to push owner-only cards/text safely.

## Card Action Schema (Shared Between `feishu_cards.py`, `feishu.py`, and `router.py`)
Every Feishu Card 2.0 button carries a JSON `value` dict with key `"action"`:
- `{"action": "use_thread", "thread_id": "...", "thread_title": "..."}`
- `{"action": "stop_run", "thread_id": "..."}`
- `{"action": "go_inbox"}`
- `{"action": "done_thread", "thread_id": "..."}`
- `{"action": "toggle_sync", "enabled": true|false}`
- `{"action": "select_project", "project_id": "...", "project_title": "..."}`
- `{"action": "select_model", "thread_id": "...", "provider": "...", "model": "..."}`
- `{"action": "answer_pending", "thread_id": "...", "request_id": "...", "question_index": 0, "option": "..."}`
- `{"action": "watch_thread", "thread_id": "..."}`

## T3 MCP Tools & Local CLI Used (`t3_client.py`)
- MCP (`/mcp`):
  - `orchestrator_capabilities`
  - `t3_project_list`, `t3_project_create`
  - `t3_thread_list`, `t3_thread_read`, `t3_thread_launch`, `t3_thread_send` (`freshContext`, `mode`), `t3_thread_wait`, `t3_thread_interrupt`, `t3_thread_configure`, `t3_thread_organize`
  - `t3_pending_request` (`list`, `read`, `respond`)
  - `t3_attachment_prepare_upload`, `t3_thread_send_attachments`
- Optional local `t3` CLI (`t3.cli_path` + `t3.cli_base_dir`):
  - `t3 thread start --json <project_id> -` and `t3 thread send --json <thread_id> -` for launching and messaging `auto`-mode threads on the same host without hitting external `/mcp`'s `approval-required` ceiling.

## Cross-Module Python Contracts

Core module exports and interface signatures:

### 1. `t3_im_gateway.adapters.feishu_cards`
Every builder returns a valid Feishu Card JSON 2.0 dict (`{"schema": "2.0", "config": {"wide_screen_mode": True}, "header": ..., "body": {"elements": [...]}}`):
- `build_status_card(*, title: str, project_title: str, thread_id: str, thread_title: str, status: str = "running", detail: str = "", synced: bool = False, model: str | None = None, show_stop: bool = True) -> dict[str, Any]`
- `build_reply_card(*, thread_id: str, thread_title: str, project_title: str, reply_text: str, thread_link: str = "", status: str = "completed", is_inbox: bool = False, is_owner: bool = True, synced: bool = False, model: str | None = None) -> dict[str, Any]`
- `build_thread_list_card(*, threads: list[T3Thread], current_thread_id: str | None, scope_label: str, synced: bool = False) -> dict[str, Any]`
- `build_project_picker_card(*, projects: list[T3Project], current_project_id: str | None) -> dict[str, Any]`
- `build_model_picker_card(*, thread_id: str, choices: list[tuple[str, str, str]], current_model: str | None = None) -> dict[str, Any]`
- `build_pending_question_card(*, question: PendingQuestion, thread_title: str = "", project_title: str = "") -> dict[str, Any]`
- `build_help_card(*, is_owner: bool, current_project: str = "", current_thread: str = "", synced: bool = False) -> dict[str, Any]`
- `build_notify_card(*, title: str, body: str, level: str = "info", thread_id: str | None = None, thread_link: str | None = None) -> dict[str, Any]`

### 2. `t3_im_gateway.state.StateStore`
SQLite-backed store initialized with `StateStore(db_path: Path)`:
- `init_db() -> None`
- `close() -> None`
- `get_binding(channel_key: str) -> RouteBinding | None`
- `upsert_binding(binding: RouteBinding) -> RouteBinding`
- `get_shared_slot(slot_name: str = "owner") -> SharedSyncSlot`
- `update_shared_slot(slot: SharedSyncSlot) -> SharedSyncSlot`
- `record_message_seen(platform: str, message_id: str) -> bool` (returns `True` if newly recorded, `False` if duplicate)
- `add_tracked_run(run: TrackedRun) -> TrackedRun`
- `update_tracked_run(run: TrackedRun) -> None`
- `list_active_tracked_runs() -> list[TrackedRun]` (where `notified_terminal = 0`)
- `get_latest_pending_run(channel_key: str) -> TrackedRun | None` (active run on that channel with non-null `pending_request_id`)
- `get_meta(key: str) -> str | None` / `set_meta(key: str, value: str) -> None` (used e.g. to remember auto-discovered `owner_feishu_dm_chat_id`, `owner_weixin_dm_chat_id`, last numbered `/list` cache per channel)

### 3. `t3_im_gateway.policy.PolicyEngine`
Initialized with `PolicyEngine(config: GatewayConfig)`:
- `resolve_role(platform: Platform, user_id: str) -> RoleName | None` (returns `None` if user is not allowlisted)
- `get_role_policy(role: RoleName) -> RolePolicyConfig`
- `is_group_allowed(platform: Platform, chat_id: str, sender_role: RoleName | None) -> bool`
- `can_run_command(role: RoleName, command: str) -> bool` (normalizes `/cmd`, checks `"*"` or exact command)
- `format_prompt_for_role(role: RoleName, text: str, *, sender_name: str = "", is_group: bool = False, quoted_text: str | None = None) -> str` (applies `query_only` guardrails / `system_prefix` when configured, plus group sender/quoted context)

### 4. `t3_im_gateway.t3_client.T3Client`
Async context manager / client initialized with `T3Client(config: T3Config, transport: httpx.AsyncBaseTransport | None = None)`:
- `async def close() -> None`
- `async def call_tool(name: str, arguments: dict[str, Any]) -> dict[str, Any]`
- `async def list_projects(limit: int = 50) -> list[T3Project]`
- `async def create_project(title: str, workspace_root: str | None = None, create_if_missing: bool = True, default_provider: str | None = None, default_model: str | None = None) -> T3Project`
- `async def list_threads(*, project_id: str | None = None, all_projects: bool = False, limit: int = 20, settled: bool | None = None) -> list[T3Thread]`
- `async def launch_thread(*, title: str, project_id: str, message: str | None = None, runtime_mode: str = "auto", provider: str | None = None, model: str | None = None, options: dict[str, Any] | None = None, client_request_id: str | None = None) -> dict[str, Any]`
- `async def send_message(*, thread_id: str, message: str, fresh_context: bool = False, mode: str = "auto", client_request_id: str | None = None) -> dict[str, Any]`
- `async def read_thread(thread_id: str, *, limit: int = 10, view: str = "messages", max_chars_per_item: int | None = None) -> dict[str, Any]`
- `async def get_launched_threads(thread_id: str, run_id: str | None = None) -> list[T3Thread]`
- `async def get_latest_assistant_reply(thread_id: str, run_id: str | None = None) -> tuple[T3Thread, str]`
- `async def interrupt_thread(thread_id: str) -> dict[str, Any]`
- `async def configure_thread(thread_id: str, *, provider: str | None = None, model: str | None = None, options: dict[str, Any] | None = None) -> dict[str, Any]`
- `async def settle_thread(thread_id: str, settled: bool = True) -> dict[str, Any]`
- `async def get_capabilities() -> list[tuple[str, str, str]]` (returns runnable `(provider_instance_id, model_id, display_label)` tuples)
- `async def list_pending_requests(thread_id: str) -> list[str]`
- `async def read_pending_request(thread_id: str, request_id: str) -> PendingQuestion`
- `async def respond_pending_request(thread_id: str, request_id: str, answers: dict[str, Any]) -> dict[str, Any]`
- `async def upload_and_send_attachments(*, thread_id: str, attachments: list[IncomingAttachment], message: str = "", client_request_id: str | None = None) -> dict[str, Any]`

### 5. `t3_im_gateway.watcher.T3Watcher`
Initialized with `T3Watcher(config: GatewayConfig, t3_client: T3Client, state: StateStore, adapters: dict[Platform, IMAdapter])`:
- `async def start() -> None`
- `async def stop() -> None`
- `async def poll_once() -> None` (exposed cleanly for deterministic unit testing!)
- Polls `state.list_active_tracked_runs()`, reads thread status via `t3_client.read_thread(...)`, detects:
  - `pending_request_count > 0` -> fetches `t3_pending_request` and sends interactive question card (Feishu) or numbered text options (WeChat), stores `pending_request_id` on the tracked run so user clicks or replies `1`/`2` resolve it.
  - terminal status (`completed`, `failed`, `interrupted`, `cancelled`, `rolled_back`) -> fetches latest assistant reply, updates status card in-place (Feishu `update_card`, fallback `send_card`) or sends concise chunked text (WeChat), marks `notified_terminal = True`.

### 6. `t3_im_gateway.notify.NotifyServer` & `send_notify`
- `NotifyServer(config: GatewayConfig, state: StateStore, adapters: dict[Platform, IMAdapter])`:
  - `async def start() -> None` / `async def stop() -> None`
  - Listens on Unix domain socket (`0600` permissions!) accepting JSON line / HTTP POST `NotifyRequest`.
  - Resolves owner DM target strictly from `config.feishu.owner_dm_chat_id` (or `state.get_meta("owner_feishu_dm_chat_id")`) and `config.weixin.owner_ids[0]`. Never sends to arbitrary third-party chats.
- `send_notify(socket_path: Path, request: NotifyRequest) -> dict[str, Any]` + `cli_main()` for `t3-im-notify`.
