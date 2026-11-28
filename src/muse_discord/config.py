"""Configuration loader, per-channel rule engine, and live hot-reload support.

Supports:
- YAML config file (``MUSE_DISCORD_CONFIG`` or ``<state_dir>/config.yaml``)
- Environment variables (including Hermes-compatible env vars)
- Secret files (``/run/secrets/<NAME>`` or ``<NAME>_FILE``) so secrets never
  need to live in ``docker inspect`` environment blocks if undesired.
- Hot-reloading channel rules & allowlists on ``config.yaml`` mtime changes
  without dropping the Discord Gateway or Muse Noise connection.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Literal

import yaml

log = logging.getLogger(__name__)

TriggerMode = Literal["mention", "free_response", "ignore"]
ThreadingMode = Literal["auto_thread", "none"]
ReplyToMode = Literal["first", "all", "off"]
ReplyType = Literal["text", "voice", "text_and_voice"]
RenameSyncMode = Literal["quiet_push", "next_message", "off"]

VALID_ARCHIVE_MINUTES = frozenset({60, 1440, 4320, 10080})


def read_secret_or_env(
    *names: str,
    secrets_dir: Path = Path("/run/secrets"),
) -> str | None:
    """Resolve a secret from ``<NAME>_FILE``, ``/run/secrets/<NAME>``, or ``$<NAME>``."""
    for name in names:
        file_var = os.environ.get(f"{name}_FILE", "").strip()
        if file_var:
            path = Path(file_var)
            if path.is_file():
                val = path.read_text(encoding="utf-8").strip()
                if val:
                    return val
        secret_file = secrets_dir / name
        try:
            if secret_file.is_file():
                val = secret_file.read_text(encoding="utf-8").strip()
                if val:
                    return val
        except OSError:
            pass
        env_val = os.environ.get(name, "").strip()
        if env_val:
            return env_val
    return None


def _parse_bool(value: Any, default: bool) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in ("1", "true", "yes", "on"):
            return True
        if lowered in ("0", "false", "no", "off"):
            return False
    return default


def _parse_csv_or_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, (list, tuple, set)):
        return [str(item).strip() for item in value if str(item).strip()]
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return [str(int(value))]
    if isinstance(value, str):
        return [part.strip() for part in value.split(",") if part.strip()]
    return []


def _normalize_channel_key(raw: str) -> str:
    cleaned = raw.strip()
    if cleaned.startswith("<#") and cleaned.endswith(">"):
        cleaned = cleaned[2:-1]
    return cleaned.lstrip("#").strip().lower()


@dataclass(frozen=True)
class ChannelRule:
    """Resolved behavior for a Discord channel, forum, thread, or DM."""

    trigger: TriggerMode = "mention"
    threading: ThreadingMode = "auto_thread"
    thread_require_mention: bool = False
    auto_archive_minutes: int = 1440
    reply_type: ReplyType = "text"
    reply_to_mode: ReplyToMode = "first"
    streaming: bool = True
    reactions: bool = True
    history_backfill: int = 25
    prompt_prefix: str | None = None
    forum_tags: tuple[str, ...] = ()
    group_sessions_per_user: bool = False
    mirror_external_messages: bool = False


@dataclass(frozen=True)
class ChannelRuleOverride:
    """Partial override applied to a specific channel/forum ID or name."""

    trigger: TriggerMode | None = None
    threading: ThreadingMode | None = None
    thread_require_mention: bool | None = None
    auto_archive_minutes: int | None = None
    reply_type: ReplyType | None = None
    reply_to_mode: ReplyToMode | None = None
    streaming: bool | None = None
    reactions: bool | None = None
    history_backfill: int | None = None
    prompt_prefix: str | None = None
    forum_tags: tuple[str, ...] | None = None
    group_sessions_per_user: bool | None = None
    mirror_external_messages: bool | None = None

    def apply_to(self, base: ChannelRule) -> ChannelRule:
        updates: dict[str, Any] = {}
        for field_name in (
            "trigger",
            "threading",
            "thread_require_mention",
            "auto_archive_minutes",
            "reply_type",
            "reply_to_mode",
            "streaming",
            "reactions",
            "history_backfill",
            "prompt_prefix",
            "forum_tags",
            "group_sessions_per_user",
            "mirror_external_messages",
        ):
            val = getattr(self, field_name)
            if val is not None:
                updates[field_name] = val
        return replace(base, **updates) if updates else base

    @classmethod
    def from_dict(cls, data: MappingLike) -> "ChannelRuleOverride":
        if not isinstance(data, dict):
            raise ValueError("channel rule must be a mapping")
        trigger = data.get("trigger") or data.get("mode")
        if trigger is not None:
            trigger = str(trigger).strip().lower()
            if trigger == "always":
                trigger = "free_response"
            if trigger not in ("mention", "free_response", "ignore"):
                raise ValueError(f"invalid trigger mode: {trigger!r}")

        threading = data.get("threading")
        if threading is None and "threads" in data:
            threading = "auto_thread" if _parse_bool(data["threads"], True) else "none"
        if threading is None and "auto_thread" in data:
            threading = "auto_thread" if _parse_bool(data["auto_thread"], True) else "none"
        if threading is not None:
            threading = str(threading).strip().lower()
            if threading in ("inline", "off", "false", "no_thread", "no_threads"):
                threading = "none"
            elif threading in ("thread", "threads", "auto", "true"):
                threading = "auto_thread"
            if threading not in ("auto_thread", "none"):
                raise ValueError(f"invalid threading mode: {threading!r}")

        reply_type = data.get("reply_type")
        if reply_type is not None:
            reply_type = str(reply_type).strip().lower()
            if reply_type in ("both", "voice_and_text"):
                reply_type = "text_and_voice"
            if reply_type not in ("text", "voice", "text_and_voice"):
                raise ValueError(f"invalid reply_type: {reply_type!r}")

        reply_to_mode = data.get("reply_to_mode")
        if reply_to_mode is not None:
            reply_to_mode = str(reply_to_mode).strip().lower()
            if reply_to_mode not in ("first", "all", "off"):
                raise ValueError(f"invalid reply_to_mode: {reply_to_mode!r}")

        archive = data.get("auto_archive_minutes")
        if archive is not None:
            archive = int(archive)
            if archive not in VALID_ARCHIVE_MINUTES:
                raise ValueError(
                    f"auto_archive_minutes must be one of {sorted(VALID_ARCHIVE_MINUTES)}"
                )

        backfill = data.get("history_backfill")
        if backfill is not None:
            backfill = max(0, min(int(backfill), 100))

        tags = data.get("forum_tags")
        parsed_tags = tuple(_parse_csv_or_list(tags)) if tags is not None else None

        prompt = data.get("prompt_prefix") or data.get("system_prompt")
        if prompt is not None:
            prompt = str(prompt).strip() or None

        return cls(
            trigger=trigger,  # type: ignore[arg-type]
            threading=threading,  # type: ignore[arg-type]
            thread_require_mention=(
                _parse_bool(data["thread_require_mention"], False)
                if "thread_require_mention" in data
                else None
            ),
            auto_archive_minutes=archive,
            reply_type=reply_type,  # type: ignore[arg-type]
            reply_to_mode=reply_to_mode,  # type: ignore[arg-type]
            streaming=_parse_bool(data["streaming"], True) if "streaming" in data else None,
            reactions=_parse_bool(data["reactions"], True) if "reactions" in data else None,
            history_backfill=backfill,
            prompt_prefix=prompt,
            forum_tags=parsed_tags,
            group_sessions_per_user=(
                _parse_bool(data["group_sessions_per_user"], False)
                if "group_sessions_per_user" in data
                else None
            ),
            mirror_external_messages=(
                _parse_bool(data["mirror_external_messages"], False)
                if "mirror_external_messages" in data
                else None
            ),
        )


MappingLike = dict[str, Any]


@dataclass
class LiveGates:
    """Mutable config view reloaded automatically when ``config.yaml`` changes."""

    home_channel_id: int | None = None
    guild_id: int | None = None
    allow_all_users: bool = False
    allowed_user_ids: frozenset[int] = frozenset()
    allowed_role_ids: frozenset[int] = frozenset()
    allowed_channels: frozenset[str] = frozenset()
    ignored_channels: frozenset[str] = frozenset()
    ignore_other_mentions: bool = True
    free_response_auto_thread: bool = False

    defaults: ChannelRule = field(default_factory=ChannelRule)
    home_rule: ChannelRule = field(
        default_factory=lambda: ChannelRule(
            trigger="free_response",
            threading="none",
            reply_to_mode="first",
            streaming=True,
            reactions=True,
            history_backfill=15,
            mirror_external_messages=True,
        )
    )
    channel_overrides: dict[str, ChannelRuleOverride] = field(default_factory=dict)

    # Naming & synchronization preferences
    sync_bot_nickname: bool = True
    sync_bot_avatar: bool = False
    discord_rename_sync: RenameSyncMode = "quiet_push"
    muse_can_rename_threads: bool = True
    protect_manual_thread_names: bool = True

    # Streaming pacing
    stream_edit_interval_s: float = 1.0
    stream_buffer_chars: int = 24
    text_batch_delay_s: float = 0.6
    split_paste_batch_delay_s: float = 2.0

    def is_user_authorized(
        self,
        user_id: int,
        role_ids: tuple[int, ...] = (),
        *,
        is_dm: bool = False,
    ) -> bool:
        if self.allow_all_users:
            return True
        if user_id in self.allowed_user_ids:
            return True
        if not is_dm and self.allowed_role_ids and any(r in self.allowed_role_ids for r in role_ids):
            return True
        return False

    def is_channel_allowed(
        self,
        channel_id: int,
        channel_name: str | None = None,
        parent_id: int | None = None,
        parent_name: str | None = None,
        *,
        is_dm: bool = False,
    ) -> bool:
        if is_dm:
            return True
        keys = self._keys_for(channel_id, channel_name, parent_id, parent_name)
        if self.ignored_channels and (keys & self.ignored_channels):
            return False
        if self.home_channel_id and (
            channel_id == self.home_channel_id or parent_id == self.home_channel_id
        ):
            return True
        if self.allowed_channels and "*" not in self.allowed_channels:
            return bool(keys & self.allowed_channels)
        return True

    def resolve_rule(
        self,
        channel_id: int,
        channel_name: str | None = None,
        parent_id: int | None = None,
        parent_name: str | None = None,
        *,
        is_dm: bool = False,
        is_thread: bool = False,
    ) -> ChannelRule:
        """Resolve effective ``ChannelRule`` with parent-channel inheritance."""
        if is_dm:
            base = replace(self.defaults, trigger="free_response", threading="none")
            override = self.channel_overrides.get(str(channel_id))
            return override.apply_to(base) if override else base

        if self.home_channel_id and channel_id == self.home_channel_id and not is_thread:
            base = self.home_rule
        else:
            base = self.defaults

        # Parent channel / ForumChannel rules apply first, then exact thread/channel overrides win.
        resolved = base
        if parent_id is not None:
            for key in self._ordered_keys(parent_id, parent_name):
                if key in self.channel_overrides:
                    resolved = self.channel_overrides[key].apply_to(resolved)
        for key in self._ordered_keys(channel_id, channel_name):
            if key in self.channel_overrides:
                resolved = self.channel_overrides[key].apply_to(resolved)

        # Match Hermes semantics: free_response channels reply inline by default unless
        # explicitly configured with threading: auto_thread or free_response_auto_thread: true.
        explicit_threading = self._has_explicit_threading(channel_id, channel_name, parent_id, parent_name)
        if (
            resolved.trigger == "free_response"
            and not explicit_threading
            and not self.free_response_auto_thread
        ):
            resolved = replace(resolved, threading="none")

        if is_thread and resolved.threading != "none":
            resolved = replace(resolved, threading="none")

        return resolved

    def _has_explicit_threading(
        self,
        channel_id: int,
        channel_name: str | None,
        parent_id: int | None,
        parent_name: str | None,
    ) -> bool:
        keys: list[str] = []
        if parent_id is not None:
            keys.extend(self._ordered_keys(parent_id, parent_name))
        keys.extend(self._ordered_keys(channel_id, channel_name))
        return any(
            key in self.channel_overrides and self.channel_overrides[key].threading is not None
            for key in keys
        )

    @staticmethod
    def _ordered_keys(channel_id: int, channel_name: str | None) -> list[str]:
        out = [str(channel_id)]
        if channel_name:
            norm = _normalize_channel_key(channel_name)
            if norm and norm not in out:
                out.append(norm)
        return out

    @classmethod
    def _keys_for(
        cls,
        channel_id: int,
        channel_name: str | None,
        parent_id: int | None,
        parent_name: str | None,
    ) -> set[str]:
        keys = set(cls._ordered_keys(channel_id, channel_name))
        if parent_id is not None:
            keys.update(cls._ordered_keys(parent_id, parent_name))
        return keys


@dataclass
class BridgeConfig:
    """Top-level configuration container with hot-reloadable ``gates``."""

    state_dir: Path
    muse_state_dir: Path
    config_path: Path | None
    discord_token: str | None
    muse_sdk_token: str | None
    device_display_name: str
    command_sync_policy: Literal["safe", "bulk", "off"] = "safe"
    gates: LiveGates = field(default_factory=LiveGates)
    _config_mtime_ns: int | None = field(default=None, init=False, repr=False)

    @classmethod
    def load(
        cls,
        config_path: Path | None = None,
        *,
        secrets_dir: Path = Path("/run/secrets"),
    ) -> "BridgeConfig":
        state_dir = Path(os.environ.get("MUSE_DISCORD_STATE_DIR") or "/data").expanduser()
        muse_state_dir = Path(
            os.environ.get("MUSEGADGET_STATE_DIR") or (state_dir / "musegadget")
        ).expanduser()

        if config_path is None:
            env_cfg = os.environ.get("MUSE_DISCORD_CONFIG", "").strip()
            if env_cfg:
                config_path = Path(env_cfg).expanduser()
            else:
                candidate = state_dir / "config.yaml"
                config_path = candidate if candidate.exists() else candidate

        discord_token = read_secret_or_env(
            "DISCORD_TOKEN", "DISCORD_BOT_TOKEN", secrets_dir=secrets_dir
        )
        muse_sdk_token = read_secret_or_env(
            "MUSEGADGET_SDK_TOKEN", "MUSE_SDK_TOKEN", secrets_dir=secrets_dir
        )
        display_name = (
            os.environ.get("MUSE_DISCORD_DEVICE_NAME", "").strip() or "Muse Discord Bridge"
        )
        sync_policy_raw = (
            os.environ.get("DISCORD_COMMAND_SYNC_POLICY", "safe").strip().lower()
        )
        sync_policy: Literal["safe", "bulk", "off"] = (
            sync_policy_raw if sync_policy_raw in ("safe", "bulk", "off") else "safe"  # type: ignore[assignment]
        )

        cfg = cls(
            state_dir=state_dir,
            muse_state_dir=muse_state_dir,
            config_path=config_path,
            discord_token=discord_token,
            muse_sdk_token=muse_sdk_token,
            device_display_name=display_name,
            command_sync_policy=sync_policy,
        )
        cfg.refresh_live_gates(force=True)
        return cfg

    def refresh_live_gates(self, *, force: bool = False) -> bool:
        """Reload ``config.yaml`` if modified since last check; returns True on reload."""
        mtime_ns: int | None = None
        raw_yaml: dict[str, Any] = {}

        if self.config_path is not None:
            try:
                stat = self.config_path.stat()
                mtime_ns = stat.st_mtime_ns
            except FileNotFoundError:
                mtime_ns = None
            except OSError as exc:
                log.warning("Could not stat config file %s: %s", self.config_path, exc)
                return False

        if not force and mtime_ns == self._config_mtime_ns:
            return False

        if mtime_ns is not None and self.config_path is not None:
            try:
                loaded = yaml.safe_load(self.config_path.read_text(encoding="utf-8")) or {}
                if not isinstance(loaded, dict):
                    raise ValueError("top-level YAML document must be a mapping")
                raw_yaml = loaded
            except Exception as exc:
                log.error("Failed to parse %s (retaining previous rules): %s", self.config_path, exc)
                return False

        self.gates = _build_gates(raw_yaml)
        self._config_mtime_ns = mtime_ns
        return True


def _build_gates(raw: dict[str, Any]) -> LiveGates:
    discord_sec = raw.get("discord") if isinstance(raw.get("discord"), dict) else raw

    # Guild & Home Channel IDs
    guild_raw = os.environ.get("DISCORD_GUILD_ID") or discord_sec.get("guild_id")
    guild_id = int(guild_raw) if guild_raw and str(guild_raw).strip().isdigit() else None

    home_raw = os.environ.get("DISCORD_HOME_CHANNEL_ID") or discord_sec.get("home_channel_id")
    home_channel_id = int(home_raw) if home_raw and str(home_raw).strip().isdigit() else None

    # Allowed users / roles
    raw_users = _parse_csv_or_list(
        os.environ.get("DISCORD_ALLOWED_USERS") or discord_sec.get("allowed_users")
    )
    allow_all = _parse_bool(
        os.environ.get("DISCORD_ALLOW_ALL_USERS"),
        _parse_bool(discord_sec.get("allow_all_users"), False),
    ) or ("*" in raw_users)
    user_ids = frozenset(int(u) for u in raw_users if u.isdigit())

    raw_roles = _parse_csv_or_list(
        os.environ.get("DISCORD_ALLOWED_ROLES") or discord_sec.get("allowed_roles")
    )
    role_ids = frozenset(int(r) for r in raw_roles if r.isdigit())

    allowed_channels = frozenset(
        _normalize_channel_key(c)
        for c in _parse_csv_or_list(
            os.environ.get("DISCORD_ALLOWED_CHANNELS") or discord_sec.get("allowed_channels")
        )
    )
    ignored_channels = frozenset(
        _normalize_channel_key(c)
        for c in _parse_csv_or_list(
            os.environ.get("DISCORD_IGNORED_CHANNELS") or discord_sec.get("ignored_channels")
        )
    )

    # Global default rule
    require_mention = _parse_bool(
        os.environ.get("DISCORD_REQUIRE_MENTION"),
        _parse_bool(discord_sec.get("require_mention"), True),
    )
    auto_thread = _parse_bool(
        os.environ.get("DISCORD_AUTO_THREAD"),
        _parse_bool(discord_sec.get("auto_thread"), True),
    )
    free_response_auto_thread = _parse_bool(
        os.environ.get("DISCORD_FREE_RESPONSE_AUTO_THREAD"),
        _parse_bool(discord_sec.get("free_response_auto_thread"), False),
    )
    thread_require_mention = _parse_bool(
        os.environ.get("DISCORD_THREAD_REQUIRE_MENTION"),
        _parse_bool(discord_sec.get("thread_require_mention"), False),
    )
    reactions = _parse_bool(
        os.environ.get("DISCORD_REACTIONS"),
        _parse_bool(discord_sec.get("reactions"), True),
    )
    streaming = _parse_bool(
        os.environ.get("DISCORD_STREAMING"),
        _parse_bool(discord_sec.get("streaming"), True),
    )

    defaults = ChannelRule(
        trigger="mention" if require_mention else "free_response",
        threading="auto_thread" if auto_thread else "none",
        thread_require_mention=thread_require_mention,
        reactions=reactions,
        streaming=streaming,
    )
    if isinstance(discord_sec.get("defaults"), dict):
        defaults = ChannelRuleOverride.from_dict(discord_sec["defaults"]).apply_to(defaults)

    # Home channel defaults: main Muse chat, free-response, inline (no threads)
    home_rule = ChannelRule(
        trigger="free_response",
        threading="none",
        thread_require_mention=thread_require_mention,
        reply_to_mode=defaults.reply_to_mode,
        reply_type=defaults.reply_type,
        streaming=defaults.streaming,
        reactions=defaults.reactions,
        history_backfill=15,
        mirror_external_messages=_parse_bool(
            os.environ.get("DISCORD_MIRROR_HOME_MESSAGES"),
            _parse_bool(discord_sec.get("mirror_home_messages"), True),
        ),
    )
    if isinstance(discord_sec.get("home_rule"), dict):
        home_rule = ChannelRuleOverride.from_dict(discord_sec["home_rule"]).apply_to(home_rule)

    # Build per-channel overrides from Hermes-style flat lists FIRST, then explicit `channels:` map
    overrides: dict[str, ChannelRuleOverride] = {}

    for ch in _parse_csv_or_list(
        os.environ.get("DISCORD_FREE_RESPONSE_CHANNELS")
        or discord_sec.get("free_response_channels")
    ):
        key = _normalize_channel_key(ch)
        overrides[key] = ChannelRuleOverride(trigger="free_response")

    for ch in _parse_csv_or_list(
        os.environ.get("DISCORD_NO_THREAD_CHANNELS") or discord_sec.get("no_thread_channels")
    ):
        key = _normalize_channel_key(ch)
        prev = overrides.get(key, ChannelRuleOverride())
        overrides[key] = replace(prev, threading="none")

    raw_channels = discord_sec.get("channels")
    if isinstance(raw_channels, dict):
        for raw_key, rule_dict in raw_channels.items():
            if not isinstance(rule_dict, dict):
                continue
            key = _normalize_channel_key(str(raw_key))
            parsed = ChannelRuleOverride.from_dict(rule_dict)
            if key in overrides:
                # Merge over flat list entry
                merged = overrides[key]
                for fname in parsed.__dataclass_fields__:
                    val = getattr(parsed, fname)
                    if val is not None:
                        merged = replace(merged, **{fname: val})
                overrides[key] = merged
            else:
                overrides[key] = parsed

    naming_sec = raw.get("naming") if isinstance(raw.get("naming"), dict) else discord_sec
    rename_sync_raw = (
        os.environ.get("MUSE_DISCORD_RENAME_SYNC")
        or naming_sec.get("discord_rename_sync")
        or "quiet_push"
    )
    rename_sync: RenameSyncMode = (
        str(rename_sync_raw).strip().lower()  # type: ignore[assignment]
        if str(rename_sync_raw).strip().lower() in ("quiet_push", "next_message", "off")
        else "quiet_push"
    )

    return LiveGates(
        home_channel_id=home_channel_id,
        guild_id=guild_id,
        allow_all_users=allow_all,
        allowed_user_ids=user_ids,
        allowed_role_ids=role_ids,
        allowed_channels=allowed_channels,
        ignored_channels=ignored_channels,
        ignore_other_mentions=_parse_bool(
            os.environ.get("DISCORD_IGNORE_OTHER_MENTIONS"),
            _parse_bool(discord_sec.get("ignore_other_mentions"), True),
        ),
        free_response_auto_thread=free_response_auto_thread,
        defaults=defaults,
        home_rule=home_rule,
        channel_overrides=overrides,
        sync_bot_nickname=_parse_bool(
            os.environ.get("MUSE_SYNC_BOT_NICKNAME"),
            _parse_bool(naming_sec.get("sync_bot_nickname"), True),
        ),
        sync_bot_avatar=_parse_bool(
            os.environ.get("MUSE_SYNC_BOT_AVATAR"),
            _parse_bool(naming_sec.get("sync_bot_avatar"), False),
        ),
        discord_rename_sync=rename_sync,
        muse_can_rename_threads=_parse_bool(
            naming_sec.get("muse_can_rename_threads"), True
        ),
        protect_manual_thread_names=_parse_bool(
            naming_sec.get("protect_manual_thread_names"), True
        ),
        stream_edit_interval_s=max(
            0.5, float(discord_sec.get("stream_edit_interval_s", 1.0))
        ),
        stream_buffer_chars=max(1, int(discord_sec.get("stream_buffer_chars", 24))),
        text_batch_delay_s=max(0.0, float(discord_sec.get("text_batch_delay_s", 0.6))),
        split_paste_batch_delay_s=max(
            0.5, float(discord_sec.get("split_paste_batch_delay_s", 2.0))
        ),
    )
