# t3-im-gateway

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](pyproject.toml)

A thin, **T3-native** IM gateway connecting **Feishu (Lark)** and **personal WeChat (iLink)** directly to a local **T3 Code** server via MCP (with optional local `t3` CLI integration for `auto` mode).

Unlike generic CLI wrappers that bolt a second agent runtime on top of your editor, `t3-im-gateway` treats **T3 Code as the single source of truth** for projects, threads, multi-model selection, attachments, and execution.

```mermaid
flowchart LR
  FS["Feishu (Lark)\nWS + Card 2.0"] <--> GW["t3-im-gateway\nRouter · Policy · SQLite · Watcher"]
  WX["Personal WeChat\niLink Long-Poll"] <--> GW
  CLI["t3-im-notify CLI\nUnix Socket (0600)"] --> GW
  GW <-->|"MCP + local t3 CLI"| T3["T3 Code Server\nInbox · Work Projects · Threads"]
```

## Key Features

- **Zero Junk-Thread Spam (`Inbox` + `freshContext`)**:
  - Each DM channel and Feishu group reuses **one persistent Inbox thread** inside a dedicated `Inbox` project.
  - Explicit `/clear` or idle timeout sends `freshContext: true` to clear model context *in place* instead of polluting your work projects with throwaway threads.
  - Formal engineering tasks are only spawned in your work project (with `runtimeMode: "auto"`) via `/new` or your Inbox concierge.
- **Independent or Synced Cross-Channel Routing (`/sync on|off`)**:
  - Bind Feishu DM and WeChat DM to separate T3 threads by default, or flip `/sync on` to continue the exact same thread seamlessly across Feishu, WeChat, and T3 Web.
- **Interactive-First Feishu Card 2.0**:
  - Native WebSocket long connection (`lark-oapi`) — **no public IP or webhook domain required**.
  - Status cards with **Stop** buttons, reply cards with **Return to Inbox / Settle (`/done`)** actions, thread list cards with one-click **Switch** buttons, project/model pickers, and interactive cards for T3 `ask_question` (`t3_pending_request`).
  - Full slash-command & numbered-reply fallbacks work even without card callbacks enabled.
  - Supports **Feishu group `@bot` replies** (with quoted message context and per-group reusable threads) and **image/file attachment upload** into T3.
- **Lightweight Personal WeChat (iLink)**:
  - Async long-polling (`/ilink/bot/getupdates` & `/ilink/bot/sendmessage`), atomic `get_updates.buf` & `context_tokens.json` persistence, plain-text markdown cleanup, chunking, burst throttling, and built-in QR login (`t3-im-gateway weixin-login`).
- **Role-Based Access Control (RBAC)**:
  - Clean separation between `owner` and `guest` roles from day one. Guests are isolated from owner threads/sync slots and can be switched to `policy_mode: query_only` for read-only workflows.
- **Outbound Push Loop (Watcher + `t3-im-notify`)**:
  - Background `T3Watcher` monitors IM-triggered and `/watch`-subscribed threads and pushes completion, failure, or `pending_request` cards/messages back to your phone.
  - Local Unix-domain socket (`0600`) + `t3-im-notify` CLI lets scheduled T3 tasks and long-running scripts send structured notifications strictly to owner channels.

## Quick Start

### 1. Prerequisites
- Python 3.10+ and [`uv`](https://docs.astral.sh/uv/) (or `pip`)
- A running **T3 Code** server exposing its local MCP endpoint (default `http://127.0.0.1:3773/mcp`) and MCP bearer token
- A Feishu/Lark custom app with Bot capability + WebSocket Event Subscription (`im.message.receive_v1`) and optionally Card Callback (`card.action.trigger` over persistent connection)

### 2. Install

```bash
git clone https://github.com/00fish0/t3-im-gateway.git
cd t3-im-gateway
uv sync
```

### 3. Configure T3 Code, Feishu, and WeChat

```bash
cp config.example.yaml config.yaml
cp .env.example .env
# Edit config.yaml and .env with your T3 MCP token and Feishu/WeChat credentials
```

- **T3 Code MCP Token**: Issue a dedicated MCP bearer token on your T3 host:
  ```bash
  t3 auth session issue --base-dir /path/to/t3/home --label t3-im-gateway --subject mcp-client --ttl 365d --token-only > t3-mcp-token
  ```
- **Running Threads in `auto` Mode (Same Host)**: T3 Code caps external `/mcp` clients to `approval-required`. When running `t3-im-gateway` on the same machine as T3 Code, set `t3.cli_path` (path to the `t3` binary) and `t3.cli_base_dir` (`T3CODE_HOME`) in `config.yaml` so launching and messaging `auto`-mode threads uses the official `t3 thread start` / `t3 thread send` CLI while reads, watcher polling, and pending questions stay on `/mcp`.
- **Feishu (Lark) App Setup** (no public IP required):
  1. Create a custom app in Feishu Open Platform and enable **Bot** capability.
  2. Under **Event & Callbacks**, choose **Receive events through persistent connection (WebSocket)** and add `im.message.receive_v1`.
  3. Under **Callback Configuration**, choose **Receive callbacks through persistent connection** and add `card.action.trigger` to enable interactive Card 2.0 buttons (optional — slash commands always work as fallbacks).
  4. Grant the bot `im:message` / `im:message:send_as_bot` / `im:resource` permissions and publish.

Validate your configuration:

```bash
uv run t3-im-gateway validate-config --config config.yaml
```

Optional personal WeChat QR login:

```bash
uv run t3-im-gateway weixin-login
```

### 4. Run

```bash
uv run t3-im-gateway run --config config.yaml
```

See [deploy/t3-im-gateway.service.example](deploy/t3-im-gateway.service.example) for running as a `systemd` service, and [deploy/inbox-AGENTS.md.example](deploy/inbox-AGENTS.md.example) for recommended instructions to place inside your T3 `Inbox` project workspace.

> **Note**: If your T3 MCP token is scoped to normal thread operations (without `t3_project_create` permission), create the `Inbox` project (and optional `Guest` project) once in the T3 Code UI before sending your first IM message.

## Commands

| Command | Description | Role |
|---|---|---|
| `/help` | Show role-aware command cheatsheet | owner / guest |
| `/clear` | Reset model context in place (`freshContext=true`) without creating a new thread | owner / guest |
| `/new [task]` | Launch a formal thread (`runtimeMode=auto`) in your work project and switch to it | owner |
| `/list [all]` | List recent T3 threads (current project or `all` projects); Feishu shows one-click buttons | owner |
| `/use <num\|id>` | Attach current channel to any T3 thread (including threads started in T3 Web) | owner |
| `/inbox` | Return to this channel's persistent Inbox thread | owner |
| `/done` | Mark current formal thread `settled` and return to Inbox | owner |
| `/sync [on\|off]` | Share one target thread across Feishu & WeChat (`on`) or keep independent (`off`) | owner |
| `/proj [name]` | Switch default work project for `/new` (loaded dynamically via `t3_project_list`) | owner |
| `/model [name]` | Switch provider/model on the current thread (`t3_thread_configure`) | owner |
| `/stop` | Interrupt the active T3 run (`t3_thread_interrupt`) | owner |
| `/watch <num\|id>` | Subscribe to a T3 thread started elsewhere and get notified on completion / questions | owner |

## Sending Notifications from T3 Agents / Scripts

```bash
t3-im-notify \
  --socket ./data/notify.sock \
  --channel feishu \
  --level success \
  --title "Nightly Benchmark Finished" \
  --body "All 12 cases passed. P99 latency dropped 14%." \
  --thread-id "<optional-thread-id>"
```

## Development & Testing

```bash
uv sync --extra dev
uv run pytest -v
uv run ruff check src tests
```

See [ARCHITECTURE.md](ARCHITECTURE.md) for module boundaries and interface contracts.

## License

[MIT](LICENSE)
