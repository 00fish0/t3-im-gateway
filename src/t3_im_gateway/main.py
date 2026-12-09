"""CLI and asyncio daemon entrypoint for t3-im-gateway."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from pathlib import Path

from t3_im_gateway.adapters.base import IMAdapter
from t3_im_gateway.config import GatewayConfig, load_config
from t3_im_gateway.models import NotifyRequest, Platform

logger = logging.getLogger("t3_im_gateway")


def _configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


async def run_gateway(config: GatewayConfig) -> None:
    """Start adapters, router, T3 watcher, and notify server until interrupted."""
    from t3_im_gateway.adapters.feishu import FeishuAdapter
    from t3_im_gateway.adapters.weixin import WeixinAdapter
    from t3_im_gateway.notify import NotifyServer
    from t3_im_gateway.policy import PolicyEngine
    from t3_im_gateway.router import MessageRouter
    from t3_im_gateway.state import StateStore
    from t3_im_gateway.t3_client import T3Client
    from t3_im_gateway.watcher import T3Watcher

    data_dir = config.resolved_data_dir()
    data_dir.mkdir(parents=True, exist_ok=True)

    state = StateStore(config.resolved_db_path())
    state.init_db()

    t3_client = T3Client(config.t3)
    policy = PolicyEngine(config)

    adapters: dict[Platform, IMAdapter] = {}
    if config.feishu.enabled:
        adapters[Platform.FEISHU] = FeishuAdapter(config.feishu)
    if config.weixin.enabled:
        adapters[Platform.WEIXIN] = WeixinAdapter(
            config.weixin,
            state_dir=config.resolved_weixin_state_dir(),
        )

    if not adapters:
        logger.warning("No IM platforms enabled in config; running watcher/notify only.")

    router = MessageRouter(
        config=config,
        t3_client=t3_client,
        state=state,
        policy=policy,
        adapters=adapters,
    )
    for adapter in adapters.values():
        adapter.set_handlers(router.handle_message, router.handle_card_action)

    watcher = T3Watcher(
        config=config,
        t3_client=t3_client,
        state=state,
        adapters=adapters,
    )
    notify_server: NotifyServer | None = (
        NotifyServer(config=config, state=state, adapters=adapters)
        if config.notify.enabled
        else None
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    started_adapters: list[IMAdapter] = []
    try:
        # Ensure configured inbox project exists or log clearly if unavailable.
        try:
            projects = await t3_client.list_projects()
            titles = {p.title.casefold() for p in projects}
            if config.t3.inbox_project.casefold() not in titles:
                logger.info(
                    "Inbox project %r not found in T3 yet (available: %s); will resolve/create on demand.",
                    config.t3.inbox_project,
                    sorted(titles),
                )
        except Exception as exc:
            logger.warning("Initial T3 project probe failed (will retry on traffic): %s", exc)

        for platform, adapter in adapters.items():
            await adapter.start()
            started_adapters.append(adapter)
            logger.info("Started IM adapter: %s", platform.value)

        await watcher.start()
        if notify_server is not None:
            await notify_server.start()

        logger.info("t3-im-gateway is running.")
        await stop_event.wait()
    finally:
        logger.info("Shutting down t3-im-gateway...")
        if notify_server is not None:
            await notify_server.stop()
        await watcher.stop()
        for adapter in reversed(started_adapters):
            try:
                await adapter.stop()
            except Exception as exc:
                logger.warning("Error stopping adapter %s: %s", adapter.platform.value, exc)
        await t3_client.close()
        state.close()
        logger.info("t3-im-gateway stopped cleanly.")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="t3-im-gateway",
        description="Thin T3-native IM gateway for Feishu (Lark) and personal WeChat (iLink).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="Run the IM gateway daemon.")
    p_run.add_argument("--config", "-c", required=True, help="Path to config.yaml")
    p_run.add_argument("--env-file", help="Optional path to .env file")

    p_val = sub.add_parser("validate-config", help="Validate config.yaml without starting.")
    p_val.add_argument("--config", "-c", required=True, help="Path to config.yaml")
    p_val.add_argument("--env-file", help="Optional path to .env file")

    p_wx = sub.add_parser("weixin-login", help="Interactive QR login for personal WeChat iLink.")
    p_wx.add_argument(
        "--base-url",
        default="https://ilinkai.weixin.qq.com",
        help="WeChat iLink base URL",
    )

    p_notify = sub.add_parser("notify", help="Send a notification via the local notify socket.")
    p_notify.add_argument("--socket", "-s", default="./data/notify.sock", help="Unix socket path")
    p_notify.add_argument("--channel", default="feishu", choices=["feishu", "weixin", "all"])
    p_notify.add_argument("--title", required=True)
    p_notify.add_argument("--body", required=True)
    p_notify.add_argument("--thread-id", default=None)
    p_notify.add_argument("--thread-link", default=None)
    p_notify.add_argument(
        "--level",
        default="info",
        choices=["info", "success", "warning", "error"],
    )
    return parser


def cli_main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "validate-config":
        cfg = load_config(args.config, env_file=args.env_file)
        print(
            f"Config valid: data_dir={cfg.resolved_data_dir()} "
            f"feishu={cfg.feishu.enabled} weixin={cfg.weixin.enabled} "
            f"t3={cfg.t3.mcp_url} inbox={cfg.t3.inbox_project} work={cfg.t3.default_work_project}"
        )
        return 0

    if args.command == "weixin-login":
        from t3_im_gateway.adapters.weixin import weixin_qr_login

        result = asyncio.run(weixin_qr_login(base_url=args.base_url))
        print("WeChat iLink login succeeded:")
        for key, value in result.items():
            print(f"  {key}: {value}")
        return 0

    if args.command == "notify":
        from t3_im_gateway.notify import send_notify

        req = NotifyRequest(
            channel=args.channel,
            title=args.title,
            body=args.body,
            thread_id=args.thread_id,
            thread_link=args.thread_link,
            level=args.level,
        )
        resp = asyncio.run(send_notify(Path(args.socket), req))
        print(resp)
        return 0 if resp.get("ok") else 1

    if args.command == "run":
        cfg = load_config(args.config, env_file=args.env_file)
        _configure_logging(cfg.log_level)
        asyncio.run(run_gateway(cfg))
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(cli_main())
