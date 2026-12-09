# t3-im-gateway

**Thin, T3-native IM gateway connecting Feishu (Lark) and personal WeChat (iLink) directly to T3 Code.**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776ab.svg)](pyproject.toml)
![Feishu Card 2.0 + WS](https://img.shields.io/badge/Feishu-Card%202.0%20%2B%20WS-0969da.svg)
![WeChat iLink](https://img.shields.io/badge/WeChat-iLink-1a7f37.svg)

**English** · [简体中文](README_zh.md)

---

Unlike generic IM bots that bolt a *second* disconnected LLM runtime on top of your dev machine, `t3-im-gateway` treats **T3 Code as the single source of truth** — one thread history, one set of projects and models, seamlessly shared between your desktop T3 UI and your phone.

## Why `t3-im-gateway`?

If you already run coding agents inside **T3 Code**, wiring up mobile IM usually hits three painful walls:

1. **Split-brain sessions** — Generic CLI bridges run isolated agent sessions that never show up in your T3 Code workspace, and you cannot steer or inspect a thread you started on your laptop from your phone.
2. **Thread spam** — Sending quick questions from chat spawns dozens of throwaway threads that pollute your engineering projects.
3. **Painful setup & plain-text UX** — Webhook bots demand public IPs/tunnels and dump raw markdown walls instead of clickable controls.

`t3-im-gateway` solves all three in ~2,600 lines of typed Python with zero external databases.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/feishu-cards-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/feishu-cards-light.svg" />
  <img alt="Feishu Card 2.0 interactions" src="docs/assets/feishu-cards-light.svg" width="100%" />
</picture>

---

## Comparison With Alternatives

| Capability | **`t3-im-gateway`** (T3-native) | CLI Wrapper Bridges (e.g. `cc-connect`) | Standalone IM Agent Bots (e.g. OpenClaw) | T3 Code Web / Desktop Only |
|---|:---:|:---:|:---:|:---:|
| **Single brain with T3 Code** (continue Web threads on mobile & vice versa) | **Yes** (`/use`, `/watch`) | No (separate CLI sessions) | No (separate agent runtime) | Yes |
| **Zero junk-thread spam** (`Inbox` reuse + `freshContext` / idle reset) | **Yes** (dedicated `Inbox`) | Partial (per-chat sessions) | N/A | Manual cleanup |
| **Multi-provider / multi-model** (inherits all T3 providers & `/model` picker) | **Yes** (dynamic via T3) | Usually tied to 1 CLI | Configured separately | Yes |
| **Feishu Card 2.0 clickable buttons over WebSocket** (no public IP) | **Yes** (`card.action.trigger`) | Limited / text-first | Varies by plugin | N/A |
| **Personal WeChat (iLink)** with QR login & burst pacing | **Yes** (built-in) | Some support | Via plugins | No |
| **Cross-channel sync** (independent by default, toggle `/sync on`) | **Yes** (Feishu ↔ WeChat ↔ T3) | No | Rare | N/A |
| **Feishu group `@bot`** + quoted context + guest RBAC (`query_only` ready) | **Yes** (isolated per group/guest) | Basic allowlist | Varies | No |
| **Proactive push** (completion + interactive `ask_question` + `t3-im-notify`) | **Yes** (Watcher + `0600` socket) | Basic / custom scripts | Often supported | Browser tab only |
| **Footprint** | Typed Python + SQLite WAL | Go/Node + CLI subprocesses | Full framework + plugin stack | Browser / Electron |

> **Honest trade-off**: If you *don't* use T3 Code and want a standalone all-purpose personal chatbot, a general IM agent framework is a better fit. If **T3 Code is already your engineering control plane**, `t3-im-gateway` gives you native mobile command-and-control without duplicating your agent stack.

---

## Architecture

```mermaid
flowchart LR
  FS["Feishu (Lark)\nWS + Card 2.0"] <--> GW["t3-im-gateway\nRouter · Policy · SQLite · Watcher"]
  WX["Personal WeChat\niLink Long-Poll"] <--> GW
  CLI["t3-im-notify CLI\nUnix Socket (0600)"] --> GW
  GW <-->|"MCP + local t3 CLI"| T3["T3 Code Server\nInbox · Work Projects · Threads"]
```

### 4 Design Highlights

1. **Fast/Heavy Dual-Track & Zero Thread Spam (`Inbox` + Auto-Watch)**
   - Every DM channel (`Feishu Inbox`, `WeChat Quick Ask`) and every Feishu group reuses **one persistent thread** inside a dedicated `Inbox` project — optionally pinned to a fast / low-effort profile (`inbox_provider`, `inbox_model`, `inbox_model_options`) for instant replies.
   - Explicit `/clear` or idle timeout (`inbox_idle_reset_mins: 120`) resets context without littering your engineering projects.
   - Heavy work is promoted cleanly to your work project via `/new <task>` (preserving the work project's own full reasoning `defaultModelSelection` + options) or automatically spawned by the Inbox concierge via `t3_thread_launch` — with `auto_watch_spawned_threads: true`, the gateway automatically tracks spawned threads and pushes their questions and final results back to Feishu/WeChat while your chat stays in Inbox.
2. **Independent by Default, Synced on Demand (`/sync on|off`)**
   - Keep Feishu DM and WeChat DM bound to separate threads by default, or flip `/sync on` to share one active target thread across Feishu, WeChat, and T3 Web.
3. **Hybrid T3 MCP + Local `t3` CLI (`auto` Mode Ready)**
   - Reads, thread listing, status polling, and pending questions run over T3's local Streamable HTTP MCP (`/mcp`).
   - Because T3 Code caps unthreaded external `/mcp` callers to `approval-required`, configuring `t3.cli_path` + `t3.cli_base_dir` on the same host automatically routes `auto`-mode thread launches and follow-up turns through the official `t3 thread start` / `t3 thread send` CLI — including threads you originally started in T3 Web.
4. **Defense-in-Depth RBAC & Local-Only Outbound Push**
   - Strict `owner` vs `guest` role separation: guests are locked to `/help` & `/clear`, isolated into per-sender guest/inbox threads, and can be switched to `policy_mode: query_only` for read-only team usage.
   - `t3-im-notify` communicates exclusively over a local `0600` Unix domain socket and only delivers to configured/learned owner DM targets.

---

## Real-World Workflows From Your Phone

- **Commute & On-Call Triage**: Send `/list all` in Feishu, tap **Switch** on a running T3 thread you started at your desk, ask for status, or reply to an `ask_question` prompt with one tap.
- **Zero-Clutter Casual Q&A**: Message the bot in Feishu or WeChat anytime — quick questions stay neatly contained inside `Inbox` instead of spawning 30 dead threads in your main codebase project.
- **Team Group `@bot`**: Mention the bot in a Feishu engineering group (even replying to an error screenshot or message) — the gateway attaches the quoted context + image and answers in an isolated per-group thread without ever touching your private owner threads.
- **Nightly Benchmarks & Cron Alerts**: Pipe job results into `t3-im-notify` to receive rich green/amber/red Feishu Card 2.0 alerts with a direct link to the T3 thread.

---

## Quick Start

### 1. Prerequisites
- Python **3.10+** and [`uv`](https://docs.astral.sh/uv/) (or `pip`)
- A running **T3 Code** server (default local MCP endpoint `http://127.0.0.1:3773/mcp`)
- A **Feishu / Lark** custom app (and/or a personal WeChat account via iLink)

### 2. Install

```bash
git clone https://github.com/00fish0/t3-im-gateway.git
cd t3-im-gateway
uv sync
```

### 3. Configure

```bash
cp config.example.yaml config.yaml
cp .env.example .env
```

Issue a dedicated T3 Code MCP bearer token on your T3 host:

```bash
umask 077 && t3 auth session issue \
  --base-dir /path/to/t3/home \
  --label t3-im-gateway \
  --subject mcp-client \
  --ttl 365d \
  --token-only > ./t3-mcp-token
```

For **`auto`-mode threads on the same host**, also set `t3.cli_path` and `t3.cli_base_dir` in `config.yaml`:

```yaml
t3:
  mcp_url: "http://127.0.0.1:3773/mcp"
  token_file: "./t3-mcp-token"
  cli_path: "/path/to/t3"
  cli_base_dir: "/path/to/t3/home"
  default_work_project: "MyProject"
  inbox_project: "Inbox"
```

> **Tip**: Create an `Inbox` project once in the T3 Code UI (optionally dropping [`deploy/inbox-AGENTS.md.example`](deploy/inbox-AGENTS.md.example) into its folder as `AGENTS.md`).

<details>
<summary><strong>Feishu / Lark Open Platform Setup (No Public IP Required)</strong></summary>

1. Create a custom app in the [Feishu Open Platform](https://open.feishu.cn/app) (or [Lark Developer Console](https://open.larksuite.com/app)) and enable **Bot** capability.
2. Under **Events & Callbacks → Event Configuration**, choose **Receive events through persistent connection (WebSocket)** and subscribe to `im.message.receive_v1`.
3. Under **Events & Callbacks → Callback Configuration**, choose **Receive callbacks through persistent connection** and add `card.action.trigger` to enable interactive Card 2.0 buttons *(optional — all slash commands and numbered replies work even without card callbacks)*.
4. Grant bot scopes (`im:message`, `im:message:send_as_bot`, `im:resource`, and group/chat read scopes if using `@bot` in groups), then publish a version.
5. Put `FEISHU_APP_ID`, `FEISHU_APP_SECRET`, and your `FEISHU_OWNER_OPEN_ID` (`ou_...`) into `.env` / `config.yaml`.

</details>

<details>
<summary><strong>Personal WeChat (iLink) QR Login</strong></summary>

Run the built-in self-bind QR helper:

```bash
uv run t3-im-gateway weixin-login
```

Scan the QR code with WeChat, copy the printed `token` and `account_id` into `.env` / `config.yaml`, set `weixin.enabled: true`, and send `/help` to the bot once to initialize your `context_token`.

</details>

### 4. Validate & Run

```bash
uv run t3-im-gateway validate-config --config config.yaml
uv run t3-im-gateway run --config config.yaml
```

For production Linux deployments, see [`deploy/t3-im-gateway.service.example`](deploy/t3-im-gateway.service.example).

---

## Command Reference

| Command | Description | Role |
|---|---|---|
| `/help` | Show role-aware command cheatsheet & current binding status | owner / guest |
| `/clear` | Reset context (`freshContext: true` or fresh Inbox rotation in CLI `auto` mode) | owner / guest |
| `/new [task]` | Launch a formal `auto`-mode thread in your work project and bind to it | owner |
| `/list [all]` | List active T3 threads (current work project or `all`); Feishu renders clickable **Switch** cards | owner |
| `/use <num\|id>` | Attach current channel to any T3 thread (including threads created in T3 Web) | owner |
| `/inbox` | Return to this channel's persistent Inbox thread | owner |
| `/done` | Mark current formal thread `settled` and return to Inbox | owner |
| `/sync [on\|off]` | Share one target thread across Feishu & WeChat (`on`) or keep independent (`off`) | owner |
| `/proj [name]` | Switch default work project for `/new` (loaded dynamically via `t3_project_list`) | owner |
| `/model [name]` | Switch provider/model on the current thread (`t3_thread_configure`) | owner |
| `/stop` | Interrupt the active T3 run (`t3_thread_interrupt`) | owner |
| `/watch <num\|id>` | Subscribe to a T3 thread started elsewhere and receive completion / question alerts | owner |

---

## Proactive Notifications (`t3-im-notify`)

Send structured cards or text directly from cron jobs, training scripts, or T3 agents over the local `0600` Unix socket:

```bash
t3-im-notify \
  --socket ./data/notify.sock \
  --channel feishu \
  --level success \
  --title "Nightly Benchmark Finished" \
  --body "All 12 suites passed. P99 latency dropped 14%." \
  --thread-id "<optional-thread-id>"
```

Use `--channel weixin` or `--channel all` to target personal WeChat or both channels.

---

## Development & Testing

```bash
uv sync --extra dev
uv run ruff check src tests
uv run pytest -v
```

- **83 unit & end-to-end integration tests** covering `T3Client` (MCP + CLI + model options + launched-thread discovery), SQLite WAL state, RBAC policy, `MessageRouter`, Feishu Card 2.0 builders & SDK WebSocket lifecycle, WeChat iLink long-polling & throttling, `T3Watcher` auto-watch, and `NotifyServer`.
- See [`ARCHITECTURE.md`](ARCHITECTURE.md) for module boundaries and interface contracts.
- A ready-to-use GitHub Actions workflow template is provided at [`deploy/github-actions-ci.yml.example`](deploy/github-actions-ci.yml.example).

## License

[MIT](LICENSE)
