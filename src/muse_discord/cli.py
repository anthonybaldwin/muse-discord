"""Command-line entrypoint for ``muse-discord``.

Commands:
- ``muse-discord run``          Start the Discord <-> Muse bridge service
- ``muse-discord pair``         Open BLE setup to pair with the Muse mobile app
- ``muse-discord info``         Display device identity, BLE name, and pairing status
- ``muse-discord unpair``       Remove saved Muse pairing credentials
- ``muse-discord doctor``       Run Muse Gadget diagnostics + verify bridge config
- ``muse-discord healthcheck``  Container readiness probe (exit 0 healthy, 1 unhealthy)
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import sys
from pathlib import Path

from muse_discord import __version__
from muse_discord.config import BridgeConfig
from muse_discord.health import HealthReporter, check_health, health_file_path

log = logging.getLogger("muse_discord")


def _configure_env_from_bridge(cfg: BridgeConfig) -> None:
    os.environ["MUSEGADGET_STATE_DIR"] = str(cfg.muse_state_dir)
    cfg.muse_state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    if cfg.muse_sdk_token:
        os.environ["MUSEGADGET_SDK_TOKEN"] = cfg.muse_sdk_token


async def _run_bridge_async(cfg: BridgeConfig) -> int:
    from muse_discord.discord_bot import MuseDiscordBot
    from muse_discord.muse_client import DiscordBridgeService
    from muse_discord.store import SessionStore

    if not cfg.discord_token:
        log.error(
            "Missing DISCORD_TOKEN (set via /run/secrets/DISCORD_TOKEN, DISCORD_TOKEN_FILE, or DISCORD_TOKEN)."
        )
        return 2

    cfg.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    store = SessionStore(cfg.state_dir / "routing.db")
    health = HealthReporter(path=health_file_path())
    health.write()

    bot_holder: dict[str, MuseDiscordBot] = {}

    def _on_muse_state(state: str, muse_name: str | None) -> None:
        health.muse_state = state
        health.muse_name = muse_name
        health.write()

    async def _on_persona(name: str | None, avatar: bytes | None) -> None:
        if "bot" in bot_holder:
            await bot_holder["bot"].sync_persona(name, avatar)

    async def _on_rename(session_id: str, title: str, force: bool) -> dict:
        if "bot" not in bot_holder:
            return {"ok": False, "error": "Discord bot not ready"}
        return await bot_holder["bot"].handle_muse_rename_thread(session_id, title, force)

    async def _on_send_file(
        session_id: str | None, filename: str, data: bytes, caption: str | None
    ) -> dict:
        if "bot" not in bot_holder:
            return {"ok": False, "error": "Discord bot not ready"}
        return await bot_holder["bot"].handle_muse_send_file(session_id, filename, data, caption)

    async def _on_get_ctx(session_id: str | None) -> dict:
        if "bot" not in bot_holder:
            return {"ok": False, "error": "Discord bot not ready"}
        return await bot_holder["bot"].handle_muse_get_context(session_id)

    async def _on_home_reply(msg_id: str, text: str, widgets: list) -> None:
        if "bot" in bot_holder:
            await bot_holder["bot"].handle_home_proactive_reply(msg_id, text, widgets)

    async def _on_home_user(text: str) -> None:
        if "bot" in bot_holder:
            await bot_holder["bot"].handle_home_external_user_msg(text)

    muse_service = DiscordBridgeService(
        state_dir=cfg.muse_state_dir,
        sdk_token=cfg.muse_sdk_token,
        display_name=cfg.device_display_name,
        on_persona_sync=_on_persona,
        on_muse_rename_thread=_on_rename,
        on_muse_send_file=_on_send_file,
        on_muse_get_context=_on_get_ctx,
        on_home_proactive_reply=_on_home_reply,
        on_home_external_user_msg=_on_home_user,
        on_state_change=_on_muse_state,
    )
    bot = MuseDiscordBot(cfg=cfg, store=store, muse=muse_service, health=health)
    bot_holder["bot"] = bot

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _request_stop() -> None:
        log.info("Shutdown signal received; stopping Discord & Muse sessions...")
        stop_event.set()
        muse_service.stop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _request_stop)
        except NotImplementedError:
            pass  # Windows event loop fallback

    muse_task = asyncio.create_task(muse_service.run(), name="muse-service")
    discord_task = asyncio.create_task(bot.start(cfg.discord_token), name="discord-bot")
    stopper_task = asyncio.create_task(stop_event.wait(), name="signal-wait")

    try:
        done, _ = await asyncio.wait(
            {muse_task, discord_task, stopper_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if discord_task in done and not discord_task.cancelled():
            exc = discord_task.exception()
            if exc is not None:
                log.error("Discord client exited with error: %s", exc)
                return 1
        if muse_task in done and not muse_task.cancelled():
            exc = muse_task.exception()
            if exc is not None:
                log.error("Muse service exited with error: %s", exc)
                return 1
        return 0
    finally:
        muse_service.stop()
        await bot.close()
        for t in (muse_task, discord_task, stopper_task):
            if not t.done():
                t.cancel()
        await asyncio.gather(muse_task, discord_task, stopper_task, return_exceptions=True)
        store.close()
        health.clear()


def cmd_run(args: argparse.Namespace) -> int:
    cfg = BridgeConfig.load(Path(args.config) if args.config else None)
    _configure_env_from_bridge(cfg)
    # Never log Authorization headers in websockets debug mode
    logging.getLogger("websockets").setLevel(logging.WARNING)
    return asyncio.run(_run_bridge_async(cfg))


def cmd_pair(args: argparse.Namespace) -> int:
    cfg = BridgeConfig.load(Path(args.config) if args.config else None)
    _configure_env_from_bridge(cfg)
    from musegadget.pair import PairOutcome, SetupWindow, pair

    def _on_open(window: SetupWindow) -> None:
        if not window.has_sdk_token:
            print(
                "WARNING: No SDK token configured! Set MUSEGADGET_SDK_TOKEN from https://gadgets.muse.ai/settings/sdk-tokens",
                file=sys.stderr,
            )
        print(f"BLE setup open for {window.timeout_s // 60} minutes.")
        print(f"In the Muse mobile app -> Settings -> Devices -> Add Device, pick: {window.ble_name}")

    result = pair(on_open=_on_open, force=args.force, timeout_s=args.timeout)
    if result.outcome is PairOutcome.PAIRED:
        print("Paired successfully! The bridge container will pick up pairing.json automatically.")
        return 0
    messages = {
        PairOutcome.ALREADY_PAIRED: "Already paired. Pass --force or run `muse-discord unpair` first.",
        PairOutcome.INVALID_SDK_TOKEN: f"Invalid SDK token: {result.sdk_token_problem}",
        PairOutcome.WINDOW_CLOSED: "BLE setup window timed out without pairing.",
    }
    print(messages.get(result.outcome, "Pairing failed."), file=sys.stderr)
    return 1


def cmd_info(args: argparse.Namespace) -> int:
    cfg = BridgeConfig.load(Path(args.config) if args.config else None)
    _configure_env_from_bridge(cfg)
    from musegadget import config as mg_config, identity as mg_identity

    ident = mg_identity.load_or_create(cfg.muse_state_dir)
    pairing = mg_config.load_json(mg_config.PAIRING_FILE, cfg.muse_state_dir)
    try:
        tok = mg_config.sdk_token(cfg.muse_state_dir)
        tok_str = mg_config.sdk_token_fingerprint(tok)
    except ValueError as exc:
        tok_str = f"INVALID ({exc})"

    print(f"muse-discord:  {__version__}")
    print(f"state dir:     {cfg.state_dir}")
    print(f"muse dir:      {cfg.muse_state_dir}")
    print(f"node id:       {ident.node_id}")
    print(f"BLE name:      {ident.ble_name}")
    print(f"SDK token:     {tok_str}")
    print(f"Muse paired:   {'yes' if pairing else 'no'}")
    print(f"Discord token: {'present' if cfg.discord_token else 'MISSING'}")
    print(f"Home channel:  {cfg.gates.home_channel_id or '(unset)'}")
    print(f"Guild ID:      {cfg.gates.guild_id or '(global)'}")
    print(f"Allowed users: {sorted(cfg.gates.allowed_user_ids) or ('ALL' if cfg.gates.allow_all_users else 'NONE (fail-closed)')}")
    return 0


def cmd_unpair(args: argparse.Namespace) -> int:
    cfg = BridgeConfig.load(Path(args.config) if args.config else None)
    _configure_env_from_bridge(cfg)
    from musegadget import config as mg_config

    mg_config.delete_json(mg_config.PAIRING_FILE, cfg.muse_state_dir)
    print("Removed Muse pairing.json (device identity preserved).")
    return 0


def cmd_doctor(args: argparse.Namespace) -> int:
    cfg = BridgeConfig.load(Path(args.config) if args.config else None)
    _configure_env_from_bridge(cfg)
    from musegadget import doctor

    print(f"muse-discord doctor v{__version__}")
    results = doctor.run_checks()
    for r in results:
        print(doctor.format_check(r))
    return 1 if any(r["status"] == "FAIL" for r in results) else 0


def cmd_healthcheck(_args: argparse.Namespace) -> int:
    ok, reason = check_health()
    if not ok:
        print(f"UNHEALTHY: {reason}", file=sys.stderr)
        return 1
    print(reason)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="muse-discord", description="Muse <-> Discord Bridge")
    parser.add_argument("-c", "--config", help="Path to config.yaml")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging")

    sub = parser.add_subparsers(dest="command")

    p_run = sub.add_parser("run", help="Start the Discord <-> Muse bridge")
    p_run.set_defaults(func=cmd_run)

    p_pair = sub.add_parser("pair", help="Open Bluetooth LE pairing window for the Muse app")
    p_pair.add_argument("--timeout", type=int, default=300, help="Seconds to keep BLE open (default: 300)")
    p_pair.add_argument("--force", action="store_true", help="Re-pair even if pairing.json exists")
    p_pair.set_defaults(func=cmd_pair)

    p_info = sub.add_parser("info", help="Show device identity, BLE name, and config summary")
    p_info.set_defaults(func=cmd_info)

    p_unpair = sub.add_parser("unpair", help="Delete saved Muse pairing credentials")
    p_unpair.set_defaults(func=cmd_unpair)

    p_doc = sub.add_parser("doctor", help="Run Muse & host setup checks")
    p_doc.set_defaults(func=cmd_doctor)

    p_hc = sub.add_parser("healthcheck", help="Container health probe")
    p_hc.set_defaults(func=cmd_healthcheck)

    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    func = getattr(args, "func", cmd_run)
    return func(args)


if __name__ == "__main__":
    raise SystemExit(main())
