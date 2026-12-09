"""Configuration models and environment-variable loader for T3 IM Gateway."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field

from t3_im_gateway.models import PolicyMode

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")


def _expand_env(value: Any) -> Any:
    if isinstance(value, str):
        def _repl(match: re.Match[str]) -> str:
            var_name = match.group(1)
            default = match.group(2)
            env_val = os.environ.get(var_name)
            if env_val is not None:
                return env_val
            return default if default is not None else ""

        return _ENV_PATTERN.sub(_repl, value)
    if isinstance(value, dict):
        return {k: _expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand_env(v) for v in value]
    return value


def load_dotenv(path: Path) -> None:
    """Load simple KEY=VALUE lines into os.environ without overriding existing vars."""
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = val


class RolePolicyConfig(BaseModel):
    """Permission policy attached to an identity role (owner / guest / custom)."""

    allowed_commands: list[str] = Field(default_factory=lambda: ["/help", "/clear"])
    can_view_all_threads: bool = False
    can_switch_project: bool = False
    can_switch_model: bool = False
    can_sync: bool = False
    can_watch: bool = False
    can_use_work_project: bool = False
    policy_mode: PolicyMode = PolicyMode.STANDARD
    runtime_mode: str = "auto"
    system_prefix: str = ""


class T3Config(BaseModel):
    """T3 Code local MCP server connection and routing defaults."""

    mcp_url: str = "http://127.0.0.1:3773/mcp"
    token: str = ""
    token_file: str | None = None
    cli_path: str | None = None
    cli_base_dir: str | None = None
    default_work_project: str = "Inbox"
    inbox_project: str = "Inbox"
    guest_project: str | None = None
    default_runtime_mode: str = "auto"
    default_provider: str | None = None
    default_model: str | None = None
    default_model_options: dict[str, Any] = Field(default_factory=dict)
    inbox_provider: str | None = None
    inbox_model: str | None = None
    inbox_model_options: dict[str, Any] = Field(default_factory=dict)
    auto_watch_spawned_threads: bool = True
    inbox_idle_reset_mins: int = 120
    group_idle_reset_mins: int = 120
    request_timeout_sec: float = 30.0
    watcher_poll_interval_sec: float = 2.5

    def resolve_token(self) -> str:
        if self.token.strip():
            return self.token.strip()
        if self.token_file:
            p = Path(self.token_file).expanduser()
            if p.is_file():
                return p.read_text(encoding="utf-8").strip()
        return ""


class FeishuConfig(BaseModel):
    """Feishu (Lark) WebSocket bot and interactive card settings."""

    enabled: bool = True
    app_id: str = ""
    app_secret: str = ""
    domain: str = "feishu"  # "feishu" or "lark"
    owner_ids: list[str] = Field(default_factory=list)
    guest_ids: list[str] = Field(default_factory=list)
    allow_groups: bool = True
    allowed_group_ids: list[str] = Field(default_factory=list)
    enable_cards: bool = True
    reaction_emoji: str = "THUMBSUP"
    owner_dm_chat_id: str | None = None


class WeixinConfig(BaseModel):
    """Personal WeChat iLink bot long-poll settings."""

    enabled: bool = False
    base_url: str = "https://ilinkai.weixin.qq.com"
    token: str = ""
    account_id: str = ""
    owner_ids: list[str] = Field(default_factory=list)
    guest_ids: list[str] = Field(default_factory=list)
    state_dir: str = ""
    poll_timeout_sec: int = 35
    max_chunk_chars: int = 1800
    send_min_interval_sec: float = 0.8


class NotifyConfig(BaseModel):
    """Local Unix-socket outbound push API settings."""

    enabled: bool = True
    socket_path: str = "./data/notify.sock"
    default_channel: str = "feishu"


def _default_roles() -> dict[str, RolePolicyConfig]:
    return {
        "owner": RolePolicyConfig(
            allowed_commands=["*"],
            can_view_all_threads=True,
            can_switch_project=True,
            can_switch_model=True,
            can_sync=True,
            can_watch=True,
            can_use_work_project=True,
            policy_mode=PolicyMode.STANDARD,
            runtime_mode="auto",
        ),
        "guest": RolePolicyConfig(
            allowed_commands=["/help", "/clear"],
            can_view_all_threads=False,
            can_switch_project=False,
            can_switch_model=False,
            can_sync=False,
            can_watch=False,
            can_use_work_project=False,
            policy_mode=PolicyMode.STANDARD,
            runtime_mode="auto",
        ),
    }


class GatewayConfig(BaseModel):
    """Top-level configuration for t3-im-gateway."""

    data_dir: str = "./data"
    log_level: str = "INFO"
    t3: T3Config = Field(default_factory=T3Config)
    feishu: FeishuConfig = Field(default_factory=FeishuConfig)
    weixin: WeixinConfig = Field(default_factory=WeixinConfig)
    notify: NotifyConfig = Field(default_factory=NotifyConfig)
    roles: dict[str, RolePolicyConfig] = Field(default_factory=_default_roles)

    def resolved_data_dir(self) -> Path:
        return Path(self.data_dir).expanduser().resolve()

    def resolved_db_path(self) -> Path:
        return self.resolved_data_dir() / "gateway.db"

    def resolved_weixin_state_dir(self) -> Path:
        if self.weixin.state_dir:
            return Path(self.weixin.state_dir).expanduser().resolve()
        return self.resolved_data_dir() / "weixin"

    def resolved_notify_socket(self) -> Path:
        p = Path(self.notify.socket_path).expanduser()
        if not p.is_absolute():
            return (Path.cwd() / p).resolve()
        return p


def load_config(path: str | Path, env_file: str | Path | None = None) -> GatewayConfig:
    """Load GatewayConfig from a YAML file with ${ENV_VAR} expansion."""
    cfg_path = Path(path).expanduser().resolve()
    if env_file:
        load_dotenv(Path(env_file).expanduser())
    else:
        load_dotenv(cfg_path.parent / ".env")
    raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
    expanded = _expand_env(raw)
    return GatewayConfig.model_validate(expanded)
