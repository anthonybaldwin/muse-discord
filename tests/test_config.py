from __future__ import annotations

import os
import time
from pathlib import Path

import pytest

from muse_discord.config import BridgeConfig, read_secret_or_env


def test_secret_file_resolution(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    secrets_dir = tmp_path / "secrets"
    secrets_dir.mkdir()
    (secrets_dir / "DISCORD_TOKEN").write_text("  secret-from-dir \n", encoding="utf-8")
    monkeypatch.delenv("DISCORD_TOKEN", raising=False)
    monkeypatch.delenv("DISCORD_TOKEN_FILE", raising=False)

    assert read_secret_or_env("DISCORD_TOKEN", secrets_dir=secrets_dir) == "secret-from-dir"

    explicit_file = tmp_path / "custom_token"
    explicit_file.write_text("secret-from-file-env\n", encoding="utf-8")
    monkeypatch.setenv("DISCORD_TOKEN_FILE", str(explicit_file))
    assert read_secret_or_env("DISCORD_TOKEN", secrets_dir=secrets_dir) == "secret-from-file-env"


def test_home_vs_side_channel_and_forum_inheritance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for var in (
        "DISCORD_HOME_CHANNEL_ID",
        "DISCORD_ALLOWED_USERS",
        "DISCORD_AUTO_THREAD",
        "DISCORD_REQUIRE_MENTION",
        "DISCORD_FREE_RESPONSE_CHANNELS",
        "DISCORD_NO_THREAD_CHANNELS",
    ):
        monkeypatch.delenv(var, raising=False)

    cfg_file = tmp_path / "config.yaml"
    cfg_file.write_text(
        """
discord:
  guild_id: "111111111111111111"
  home_channel_id: "1001"
  allowed_users: ["222222222222222222"]
  defaults:
    trigger: mention
    threading: auto_thread
  channels:
    "2002": # Forum channel ID
      trigger: free_response
      reply_type: text_and_voice
    "3003": # Inline no-thread side channel
      trigger: mention
      threading: none
    "4004": # Muted channel
      trigger: ignore
""",
        encoding="utf-8",
    )
    monkeypatch.setenv("MUSE_DISCORD_STATE_DIR", str(tmp_path))
    cfg = BridgeConfig.load(cfg_file)
    gates = cfg.gates

    # Fail-closed auth checks
    assert gates.is_user_authorized(222222222222222222) is True
    assert gates.is_user_authorized(999999999) is False

    # 1. Home channel inline -> free_response + no threads
    home_rule = gates.resolve_rule(1001, "muse-home", is_thread=False)
    assert home_rule.trigger == "free_response"
    assert home_rule.threading == "none"

    # 2. A thread created INSIDE the Home channel is a side chat inheriting defaults
    home_thread_rule = gates.resolve_rule(9001, "sub-topic", parent_id=1001, is_thread=True)
    assert home_thread_rule.threading == "none"
    assert home_thread_rule.trigger == "mention"

    # 3. Unconfigured guild channel -> mention + auto_thread
    generic_rule = gates.resolve_rule(5555, "general")
    assert generic_rule.trigger == "mention"
    assert generic_rule.threading == "auto_thread"

    # 4. Forum post inside Forum 2002 inherits parent ForumChannel rules!
    forum_post_rule = gates.resolve_rule(
        8888, "My Forum Post", parent_id=2002, parent_name="muse-forum", is_thread=True
    )
    assert forum_post_rule.trigger == "free_response"
    assert forum_post_rule.threading == "none"
    assert forum_post_rule.reply_type == "text_and_voice"

    # 5. Explicit no-threads channel 3003
    no_thread_rule = gates.resolve_rule(3003, "quick-ask")
    assert no_thread_rule.trigger == "mention"
    assert no_thread_rule.threading == "none"

    # 6. Ignored channel 4004
    ignored_rule = gates.resolve_rule(4004, "noisy")
    assert ignored_rule.trigger == "ignore"

    # 7. Hot-reload on file edit: switch defaults to global no-threads mode
    time.sleep(0.02)
    cfg_file.write_text(
        """
discord:
  allowed_users: ["222222222222222222"]
  defaults:
    trigger: mention
    threading: none
""",
        encoding="utf-8",
    )
    os.utime(cfg_file, ns=(time.time_ns() + 1_000_000_000, time.time_ns() + 1_000_000_000))
    assert cfg.refresh_live_gates() is True
    assert cfg.gates.resolve_rule(5555, "general").threading == "none"


def test_role_auth_never_applies_in_dm(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg_file = tmp_path / "config.yaml"
    cfg_file.write_text(
        """
discord:
  allowed_roles: ["77777"]
""",
        encoding="utf-8",
    )
    monkeypatch.setenv("MUSE_DISCORD_STATE_DIR", str(tmp_path))
    cfg = BridgeConfig.load(cfg_file)
    assert cfg.gates.is_user_authorized(12345, (77777,), is_dm=False) is True
    assert cfg.gates.is_user_authorized(12345, (77777,), is_dm=True) is False
