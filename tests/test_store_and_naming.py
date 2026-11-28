from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest

from muse_discord.config import BridgeConfig
from muse_discord.discord_bot import MuseDiscordBot
from muse_discord.health import HealthReporter
from muse_discord.store import MessageDeduplicator, SessionStore


def test_session_store_home_vs_side_rotation_and_resume(tmp_path: Path) -> None:
    store = SessionStore(tmp_path / "routing.db")
    try:
        # Home channel -> session_id is None (Main Muse Chat)
        home = store.get_or_create(
            scope_key="home",
            is_home=True,
            discord_channel_id=1001,
            initial_title="Main Muse Chat",
            title_source="channel",
        )
        assert home.session_id is None
        assert home.muse_exists is True

        with pytest.raises(ValueError):
            store.rotate_side_session(scope_key="home", discord_channel_id=1001)

        # Side channel / thread -> isolated session_id
        t1 = store.get_or_create(
            scope_key="thread:555",
            is_home=False,
            discord_channel_id=555,
            parent_channel_id=1001,
            initial_title="Initial Topic",
            title_source="placeholder",
        )
        assert t1.session_id is not None and t1.session_id.startswith("dc-")

        # Rotate (/new) creates a new side chat while archiving the old one
        t2 = store.rotate_side_session(
            scope_key="thread:555",
            discord_channel_id=555,
            parent_channel_id=1001,
            title="Fresh Topic",
        )
        assert t2.session_id != t1.session_id
        assert store.get_active_by_channel(555).session_id == t2.session_id  # type: ignore[union-attr]

        # Cross-room IDOR attempt is blocked
        assert store.resume_side_session(scope_key="thread:999", session_id=t1.session_id) is None

        # Valid /resume switches back to t1
        resumed = store.resume_side_session(scope_key="thread:555", session_id=t1.session_id)
        assert resumed is not None
        assert resumed.session_id == t1.session_id
        assert store.get_active_by_channel(555).session_id == t1.session_id  # type: ignore[union-attr]
    finally:
        store.close()


def test_message_deduplicator_blocks_starter_echo() -> None:
    dedup = MessageDeduplicator()
    assert dedup.mark_or_is_duplicate(42) is False
    assert dedup.mark_or_is_duplicate(42) is True
    dedup.remember(999)
    assert dedup.mark_or_is_duplicate(999) is True


@pytest.mark.asyncio
async def test_bidirectional_thread_naming_and_loop_guard(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg_file = tmp_path / "config.yaml"
    cfg_file.write_text(
        """
discord:
  allowed_users: ["222222222222222222"]
  home_channel_id: "1001"
naming:
  discord_rename_sync: quiet_push
  muse_can_rename_threads: true
  protect_manual_thread_names: true
""",
        encoding="utf-8",
    )
    monkeypatch.setenv("MUSE_DISCORD_STATE_DIR", str(tmp_path))
    cfg = BridgeConfig.load(cfg_file)
    store = SessionStore(tmp_path / "routing.db")
    muse_mock = MagicMock()
    muse_mock.muse_name = "Juniper"
    muse_mock.connected = True
    muse_mock.paired = True
    muse_mock.sync_discord_rename_to_muse = AsyncMock(return_value=True)
    health = HealthReporter(path=tmp_path / "health.json")

    bot = MuseDiscordBot(cfg=cfg, store=store, muse=muse_mock, health=health)
    try:
        rec = store.get_or_create(
            scope_key="thread:777",
            is_home=False,
            discord_channel_id=777,
            parent_channel_id=2002,
            initial_title="placeholder words",
            title_source="placeholder",
        )
        store.mark_participated("thread:777", muse_exists=True)
        assert rec.session_id is not None

        fake_thread = MagicMock(spec=discord.Thread)
        fake_thread.id = 777
        fake_thread.edit = AsyncMock()
        monkeypatch.setattr(bot, "get_channel", lambda cid: fake_thread if cid == 777 else None)

        # 1. Muse -> Discord rename succeeds on placeholder-titled thread
        res1 = await bot.handle_muse_rename_thread(rec.session_id, "MQTT Broker Debugging", False)
        assert res1["renamed"] is True
        fake_thread.edit.assert_awaited_once_with(
            name="MQTT Broker Debugging", reason="Renamed by Muse"
        )

        # 2. Discord's resulting on_thread_update echo is suppressed by _self_renames!
        await bot._handle_discord_side_rename(777, "placeholder words", "MQTT Broker Debugging")
        muse_mock.sync_discord_rename_to_muse.assert_not_awaited()

        # 3. User manually renames thread in Discord -> synced to Muse via quiet_push!
        await bot._handle_discord_side_rename(777, "MQTT Broker Debugging", "Zigbee + MQTT Setup")
        muse_mock.sync_discord_rename_to_muse.assert_awaited_once_with(
            rec.session_id, "MQTT Broker Debugging", "Zigbee + MQTT Setup"
        )
        after_user = store.get_by_session_id(rec.session_id)
        assert after_user is not None
        assert after_user.title == "Zigbee + MQTT Setup"
        assert after_user.title_source == "discord_user"
        assert after_user.muse_synced_title == "Zigbee + MQTT Setup"

        # 4. Subsequent non-forced Muse auto-rename does NOT clobber user's manual Discord title!
        res2 = await bot.handle_muse_rename_thread(rec.session_id, "Unwanted Auto Title", False)
        assert res2["renamed"] is False

        # 5. Forced rename (when user explicitly asks Muse to rename) succeeds!
        res3 = await bot.handle_muse_rename_thread(rec.session_id, "Requested By User", True)
        assert res3["renamed"] is True
    finally:
        await bot.close()
        store.close()
