# t3-im-gateway

**轻薄、T3 原生的 IM 网关：用飞书（Card 2.0）和个人微信（iLink）直接驱动本地 T3 Code。**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776ab.svg)](pyproject.toml)
![Feishu Card 2.0 + WS](https://img.shields.io/badge/Feishu-Card%202.0%20%2B%20WS-0969da.svg)
![WeChat iLink](https://img.shields.io/badge/WeChat-iLink-1a7f37.svg)

[English](README.md) · **简体中文**

---

与在开发机上另起一套割裂 Agent 运行时的通用封装不同，`t3-im-gateway` 坚持**「T3 Code 是唯一大脑」**——同一套项目、同一套多模型能力、同一条线程历史，电脑端 T3 Web 与手机端飞书/微信无缝接力。

## 为什么做 `t3-im-gateway`？

如果你已经把日常编码、排障、实验都放在 **T3 Code** 里跑，用手机 IM 远程操控通常绕不开三个痛点：

1. **会话割裂（双脑）** —— 通用 CLI 桥接工具自己维护另一套会话，既进不了你的 T3 工作区，也没法在手机上随时切到电脑里正在跑的线程。
2. **废对话刷屏** —— 在聊天软件里随手问一句就新建一个线程，很快把主力代码项目的侧边栏塞满一次性废对话。
3. **部署麻烦、体验粗糙** —— Webhook 机器人要配公网 IP / 域名 / 内网穿透，交互只能啃一大坨原始 Markdown，连点个按钮切换线程或回答 Agent 提问都做不到。

`t3-im-gateway` 用约 2,600 行带类型标注的纯 Python + 本地 SQLite WAL 一次性解决这三个问题，零外部数据库依赖。

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/feishu-cards-dark.svg" />
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/feishu-cards-light.svg" />
  <img alt="飞书 Card 2.0 交互卡片预览" src="docs/assets/feishu-cards-light.svg" width="100%" />
</picture>

---

## 横向对比：它和同类工具有什么区别？

| 能力维度 | **`t3-im-gateway`**（T3 原生） | CLI 包装桥接（如 `cc-connect` 等） | 独立 IM Agent 框架（如 OpenClaw 等） | 仅用 T3 Code 网页/桌面端 |
|---|:---:|:---:|:---:|:---:|
| **与 T3 Code 共享唯一大脑**（手机无缝接力 Web 线程） | **原生支持**（`/use`、`/watch`） | 不支持（独立 CLI 会话） | 不支持（独立 Agent 运行时） | 支持 |
| **防废对话污染机制**（`Inbox` 复用 + `freshContext`） | **原生设计**（专属 `Inbox` 项目） | 部分支持（按聊天窗口） | 不适用 | 需手动清理 |
| **多 Provider / 多模型**（自动继承 T3 全部模型） | **动态同步**（`/model` 一键选） | 通常绑定单一 CLI | 需另配一套 Key 与模型 | 支持 |
| **飞书 Card 2.0 按钮回调 + 长连接**（无需公网 IP） | **原生支持**（`card.action.trigger`） | 较弱 / 偏纯文本 | 视插件而定 | 无 |
| **个人微信（iLink）**（自带扫码绑定与防限流节流） | **内置支持** | 部分支持 | 需插件 | 无 |
| **跨渠道同步开关**（默认独立，按需 `/sync on`） | **支持**（飞书 ↔ 微信 ↔ T3） | 不支持 | 少见 | 无 |
| **飞书群 `@机器人`** + 引用回复 + 访客权限隔离 | **支持**（每群独立线程、`query_only` 就绪） | 基础白名单 | 视插件而定 | 无 |
| **主动推送闭环**（完成通知 + 交互提问 + `t3-im-notify`） | **完整闭环**（Watcher + `0600` Socket） | 偏基础 / 需自写脚本 | 较常见 | 依赖浏览器在线 |
| **体积与可维护性** | 纯 Python + SQLite，78 项单测 | Go/Node + 多进程包装 | 整套框架 + 插件生态 | 浏览器 / Electron |

> **客观选型建议**：如果你平时不用 T3 Code、只是想搭一个通用私人聊天助手，选独立 IM Agent 框架更合适；但只要 **T3 Code 已经是你的主力研发控制台**，`t3-im-gateway` 能让你在不重复造轮子的前提下，获得最顺手的移动端原生控制体验。

---

## 核心架构

```mermaid
flowchart LR
  FS["飞书 (Lark)\nWebSocket + Card 2.0"] <--> GW["t3-im-gateway\nRouter · Policy · SQLite · Watcher"]
  WX["个人微信\niLink 长轮询"] <--> GW
  CLI["t3-im-notify CLI\nUnix Socket (0600)"] --> GW
  GW <-->|"MCP + 本地 t3 CLI"| T3["T3 Code 服务\nInbox · 工作项目 · 线程"]
```

### 4 个核心设计亮点

1. **快慢双轨 + 零废对话污染（`Inbox` 复用 + 大任务自动分流追踪）**
   - 飞书私聊（`飞书收件箱`）、微信私聊（`微信随手问`）以及每个飞书群聊（`群聊 · <群名>`）各自只复用 `Inbox` 项目里的**一条持久化线程**，并可通过 `inbox_provider` / `inbox_model` / `inbox_model_options` 单独配置 Fast + 低思考强度以秒级响应随手问。
   - 发 `/clear` 或闲置超时（默认 120 分钟）自动重置上下文，不往你的主力工程项目里制造垃圾线程。
   - 真正要干重活时，既可发 `/new <任务>` 显式在工作项目开启正式线程（自动继承工作项目自身的强推理 `defaultModelSelection` 与 `options`），也可让 Inbox 助手按 `AGENTS.md` 自动调 `t3_thread_launch` 新开线程——开启 `auto_watch_spawned_threads: true` 后，网关会自动追踪新开线程并把中途提问与最终结果推回飞书/微信，同时保持你的对话焦点留在轻快的收件箱。
2. **跨渠道独立 / 同步自由切换（`/sync on|off`）**
   - 默认飞书和微信各自绑定独立线程，互不打扰；执行 `/sync on` 后即可让飞书、微信和 T3 Web 指向同一条活跃线程，走到哪聊到哪。
3. **T3 MCP + 官方本地 `t3` CLI 混合驱动（真正可用 `auto` 模式）**
   - 列项目、列线程、读回复、后台轮询与待回答问题走高速本地 `/mcp`。
   - 针对 T3 Code 外部 `/mcp` 客户端默认受限于 `approval-required` 的机制，在同机部署时配置 `t3.cli_path` 与 `t3.cli_base_dir`，启动和续聊 `auto` 模式线程会自动通过官方 `t3 thread start` / `t3 thread send` 执行——你在电脑 T3 Web 建的 `auto` 线程，在手机上照样直接发消息驱动。
4. **角色隔离与本地最小权限推送**
   - `owner` 与 `guest` 天然隔离：访客仅允许 `/help`、`/clear`，每人独立访客线程，绝不越权触碰 Owner 线程或同步槽，并内置 `policy_mode: query_only` 只读策略钩子。
   - `t3-im-notify` 仅监听 `0600` 权限的本地 Unix Socket，且严格只投递到已配置/自动学习的 Owner 私聊，不暴露网络端口。

---

## 典型手机端使用场景

- **通勤 / On-Call 远程控场**：飞书发 `/list all` 一眼看完所有运行中的 T3 任务，点卡片上的 **切换** 即可查看进度或补充指令；Agent 卡在 `ask_question` 时，手机直接点按钮就能继续跑。
- **随手问不脏工作区**：微信或飞书随手查报错、查状态，全部留在 `Inbox` 单线程里；确认要改代码时一条 `/new 修复缓存淘汰边界` 干净起新线程。
- **团队群聊 `@机器人`**：在研发群里引用报错消息或发一张截图 `@机器人`，网关自动带入引用上下文与图片，在当前群专属线程里回复，绝不串到你的私人对话。
- **定时巡检 / 夜间跑分推送**：脚本或 T3 定时任务跑完直接调一行 `t3-im-notify`，把绿/黄/红状态的飞书 Card 2.0 通知推到你手机，点链接直达对应 T3 线程。

---

## 5 分钟快速上手

### 1. 环境要求
- Python **3.10+** 与 [`uv`](https://docs.astral.sh/uv/)（或 `pip`）
- 运行中的 **T3 Code** 服务（默认本地 MCP 地址 `http://127.0.0.1:3773/mcp`）
- 一个飞书/Lark 企业自建应用（以及可选的个人微信 iLink 账号）

### 2. 安装

```bash
git clone https://github.com/00fish0/t3-im-gateway.git
cd t3-im-gateway
uv sync
```

### 3. 配置

```bash
cp config.example.yaml config.yaml
cp .env.example .env
```

在 T3 宿主机上签发一个专用的 MCP Token：

```bash
umask 077 && t3 auth session issue \
  --base-dir /path/to/t3/home \
  --label t3-im-gateway \
  --subject mcp-client \
  --ttl 365d \
  --token-only > ./t3-mcp-token
```

如果在 **T3 同机部署并希望直接使用 `auto` 模式**，在 `config.yaml` 中同时填上本地 `t3` CLI 路径与数据目录：

```yaml
t3:
  mcp_url: "http://127.0.0.1:3773/mcp"
  token_file: "./t3-mcp-token"
  cli_path: "/path/to/t3"
  cli_base_dir: "/path/to/t3/home"
  default_work_project: "MyProject"
  inbox_project: "Inbox"
```

> **建议**：先在 T3 Code 界面新建一个名为 `Inbox` 的项目（可把 [`deploy/inbox-AGENTS.md.example`](deploy/inbox-AGENTS.md.example) 放进该项目目录作为 `AGENTS.md`）。

<details>
<summary><strong>飞书开放平台配置步骤（全程免公网 IP）</strong></summary>

1. 在[飞书开放平台](https://open.feishu.cn/app)创建企业自建应用，开启**机器人**能力。
2. 在**事件与回调 → 事件配置**中选择**使用长连接接收事件（WebSocket）**，添加 `im.message.receive_v1`。
3. 在**事件与回调 → 回调配置**中选择**使用长连接接收回调**，添加 `card.action.trigger` 开启 Card 2.0 按钮交互*（可选——即使不开回调，所有斜杠命令和数字回复同样完全可用）*。
4. 开通机器人收发消息与资源读取权限（`im:message`、`im:message:send_as_bot`、`im:resource` 等）并发布版本。
5. 将 `FEISHU_APP_ID`、`FEISHU_APP_SECRET` 和你的 `FEISHU_OWNER_OPEN_ID`（`ou_...`）填入 `.env` / `config.yaml`。

</details>

<details>
<summary><strong>个人微信（iLink）扫码绑定</strong></summary>

运行内置扫码绑定工具：

```bash
uv run t3-im-gateway weixin-login
```

用微信扫码确认后，将输出的 `token` 和 `account_id` 写入 `.env` / `config.yaml`，将 `weixin.enabled` 设为 `true`，并在微信里给机器人发一条 `/help` 初始化 `context_token` 即可。

</details>

### 4. 校验并启动

```bash
uv run t3-im-gateway validate-config --config config.yaml
uv run t3-im-gateway run --config config.yaml
```

生产环境推荐使用 `systemd` 托管，参考模板见 [`deploy/t3-im-gateway.service.example`](deploy/t3-im-gateway.service.example)。

---

## 命令速查表

| 命令 | 说明 | 角色 |
|---|---|---|
| `/help` | 查看当前角色可用命令、当前项目/线程及同步状态 | owner / guest |
| `/clear` | 就地清空上下文（`freshContext: true`；CLI `auto` 收件箱模式下自动轮换新上下文） | owner / guest |
| `/new [任务]` | 在默认工作项目下启动正式 `auto` 模式线程并切换过去 | owner |
| `/list [all]` | 列出近期 T3 线程（当前工作项目或全部项目）；飞书直接显示可点击**切换**按钮卡片 | owner |
| `/use <编号\|ID>` | 绑定到任意已有 T3 线程（含电脑端 T3 Web 开启的线程） | owner |
| `/inbox` | 回到当前渠道的持久化收件箱线程 | owner |
| `/done` | 将当前正式线程标记为 `settled` 并回到收件箱 | owner |
| `/sync [on\|off]` | 开启（`on`）或关闭（`off`）飞书与微信跨渠道共享目标线程 | owner |
| `/proj [项目名]` | 切换 `/new` 默认工作项目（通过 `t3_project_list` 动态拉取） | owner |
| `/model [模型名]` | 切换当前线程的 Provider / 模型（`t3_thread_configure`） | owner |
| `/stop` | 中断当前正在运行的 T3 Turn（`t3_thread_interrupt`） | owner |
| `/watch <编号\|ID>` | 关注任意外部开启的 T3 线程，完成或待回答时主动推送通知 | owner |

---

## 主动推送（`t3-im-notify`）

在定时任务、实验脚本或 T3 Agent 内直接向你的手机推送卡片或消息：

```bash
t3-im-notify \
  --socket ./data/notify.sock \
  --channel feishu \
  --level success \
  --title "夜间基准测试完成" \
  --body "12 组用例全部通过，P99 延迟下降 14%。" \
  --thread-id "<可选的线程 ID>"
```

`--channel` 支持 `feishu`、`weixin` 或 `all`。

---

## 本地开发与测试

```bash
uv sync --extra dev
uv run ruff check src tests
uv run pytest -v
```

- 内置 **83 项单元测试与端到端集成测试**，覆盖 MCP/CLI 混合客户端（含模型 options 透传与新线程发现）、SQLite WAL 状态机、RBAC 策略、路由、飞书 Card 2.0 构建与 WebSocket 生命周期、微信 iLink 长轮询与限流重试、`T3Watcher` 自动追踪及 `NotifyServer`。
- 模块边界与接口契约见 [`ARCHITECTURE.md`](ARCHITECTURE.md)。
- GitHub Actions CI 模板见 [`deploy/github-actions-ci.yml.example`](deploy/github-actions-ci.yml.example)。

## 开源协议

[MIT](LICENSE)
