"""SQLite routing store & bounded inbound message deduplicator.

Maps Discord surfaces to Muse conversations:
- ``home`` (inline in ``home_channel_id``) -> ``session_id = None`` (Main Muse Chat)
- Everything else (threads, Forum posts, other guild channels, DMs) -> dedicated
  Muse side-chat ``session_id`` matching ``[A-Za-z0-9-]{1,64}``.
"""

from __future__ import annotations

import re
import sqlite3
import threading
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

TitleSource = Literal["placeholder", "muse", "discord_user", "channel"]

_SESSION_ID_RE = re.compile(r"^[A-Za-z0-9-]{1,64}$")


def mint_side_session_id(prefix: str = "dc") -> str:
    """Generate a fresh, valid Muse side-chat ``session_id`` (``[A-Za-z0-9-]{1,64}``)."""
    clean_prefix = re.sub(r"[^A-Za-z0-9]", "", prefix)[:12] or "dc"
    return f"{clean_prefix}-{uuid.uuid4().hex[:24]}"


@dataclass(frozen=True)
class SessionRecord:
    scope_key: str
    session_id: str | None  # None == Main Muse Chat (Home channel)
    discord_channel_id: int
    parent_channel_id: int | None
    title: str
    title_source: TitleSource
    muse_synced_title: str | None
    muse_exists: bool
    participated: bool
    last_bot_message_id: int | None
    is_active: bool
    created_at: int
    updated_at: int


class MessageDeduplicator:
    """Bounded TTL cache preventing duplicate ``MESSAGE_CREATE`` runs across Gateway resumes
    and auto-thread starter message echoes."""

    def __init__(self, *, ttl_s: float = 300.0, max_entries: int = 2048) -> None:
        self._ttl_s = ttl_s
        self._max_entries = max_entries
        self._seen: OrderedDict[str, float] = OrderedDict()

    def mark_or_is_duplicate(self, message_id: str | int) -> bool:
        key = str(message_id)
        now = time.monotonic()
        self._prune(now)
        if key in self._seen:
            return True
        self._seen[key] = now
        while len(self._seen) > self._max_entries:
            self._seen.popitem(last=False)
        return False

    def remember(self, message_id: str | int) -> None:
        key = str(message_id)
        now = time.monotonic()
        self._prune(now)
        self._seen[key] = now
        self._seen.move_to_end(key)
        while len(self._seen) > self._max_entries:
            self._seen.popitem(last=False)

    def _prune(self, now: float) -> None:
        cutoff = now - self._ttl_s
        while self._seen:
            oldest_key, ts = next(iter(self._seen.items()))
            if ts >= cutoff:
                break
            self._seen.pop(oldest_key, None)


class SessionStore:
    """Thread-safe SQLite store persisting Discord <-> Muse session mappings and titles."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        db_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._conn:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS sessions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    scope_key TEXT NOT NULL,
                    session_id TEXT,
                    discord_channel_id INTEGER NOT NULL,
                    parent_channel_id INTEGER,
                    title TEXT NOT NULL DEFAULT '',
                    title_source TEXT NOT NULL DEFAULT 'placeholder',
                    muse_synced_title TEXT,
                    muse_exists INTEGER NOT NULL DEFAULT 0,
                    participated INTEGER NOT NULL DEFAULT 0,
                    last_bot_message_id INTEGER,
                    is_active INTEGER NOT NULL DEFAULT 1,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_sessions_scope_active
                    ON sessions(scope_key, is_active);
                CREATE UNIQUE INDEX IF NOT EXISTS idx_sessions_session_id
                    ON sessions(session_id) WHERE session_id IS NOT NULL;
                CREATE INDEX IF NOT EXISTS idx_sessions_channel
                    ON sessions(discord_channel_id, is_active);
                """
            )

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @staticmethod
    def build_scope_key(
        *,
        is_home: bool,
        is_dm: bool,
        is_thread: bool,
        channel_id: int,
        user_id: int | None = None,
        per_user: bool = False,
    ) -> str:
        if is_home:
            return "home"
        if is_dm:
            return f"dm:{channel_id}"
        if is_thread:
            return f"thread:{channel_id}"
        if per_user and user_id is not None:
            return f"channel:{channel_id}:user:{user_id}"
        return f"channel:{channel_id}"

    def get_or_create(
        self,
        *,
        scope_key: str,
        is_home: bool,
        discord_channel_id: int,
        parent_channel_id: int | None = None,
        initial_title: str = "",
        title_source: TitleSource = "placeholder",
    ) -> SessionRecord:
        now = int(time.time())
        with self._lock, self._conn:
            row = self._conn.execute(
                "SELECT * FROM sessions WHERE scope_key = ? AND is_active = 1 ORDER BY id DESC LIMIT 1",
                (scope_key,),
            ).fetchone()
            if row is not None:
                if row["discord_channel_id"] != discord_channel_id:
                    self._conn.execute(
                        "UPDATE sessions SET discord_channel_id = ?, updated_at = ? WHERE id = ?",
                        (discord_channel_id, now, row["id"]),
                    )
                    row = self._conn.execute(
                        "SELECT * FROM sessions WHERE id = ?", (row["id"],)
                    ).fetchone()
                return self._to_record(row)

            session_id = None if is_home else mint_side_session_id("dc")
            self._conn.execute(
                """
                INSERT INTO sessions (
                    scope_key, session_id, discord_channel_id, parent_channel_id,
                    title, title_source, muse_synced_title, muse_exists,
                    participated, last_bot_message_id, is_active, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, NULL, ?, 0, NULL, 1, ?, ?)
                """,
                (
                    scope_key,
                    session_id,
                    discord_channel_id,
                    parent_channel_id,
                    initial_title,
                    title_source,
                    1 if is_home else 0,
                    now,
                    now,
                ),
            )
            created = self._conn.execute(
                "SELECT * FROM sessions WHERE scope_key = ? AND is_active = 1 ORDER BY id DESC LIMIT 1",
                (scope_key,),
            ).fetchone()
            return self._to_record(created)

    def rotate_side_session(
        self,
        *,
        scope_key: str,
        discord_channel_id: int,
        parent_channel_id: int | None = None,
        title: str = "New Side Chat",
        title_source: TitleSource = "placeholder",
    ) -> SessionRecord:
        """Archive the active side-chat session for ``scope_key`` and mint a fresh one."""
        if scope_key == "home":
            raise ValueError("Home channel uses Muse's continuous main chat; open a thread for a side chat")
        now = int(time.time())
        new_sid = mint_side_session_id("dc")
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE sessions SET is_active = 0, updated_at = ? WHERE scope_key = ? AND is_active = 1",
                (now, scope_key),
            )
            self._conn.execute(
                """
                INSERT INTO sessions (
                    scope_key, session_id, discord_channel_id, parent_channel_id,
                    title, title_source, muse_synced_title, muse_exists,
                    participated, last_bot_message_id, is_active, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, NULL, 0, 1, NULL, 1, ?, ?)
                """,
                (
                    scope_key,
                    new_sid,
                    discord_channel_id,
                    parent_channel_id,
                    title,
                    title_source,
                    now,
                    now,
                ),
            )
            row = self._conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (new_sid,)
            ).fetchone()
            return self._to_record(row)

    def resume_side_session(self, *, scope_key: str, session_id: str) -> SessionRecord | None:
        """Switch ``scope_key`` back to a previously archived ``session_id`` (scoped to prevent IDOR)."""
        if not _SESSION_ID_RE.fullmatch(session_id):
            return None
        now = int(time.time())
        with self._lock, self._conn:
            target = self._conn.execute(
                "SELECT * FROM sessions WHERE scope_key = ? AND session_id = ?",
                (scope_key, session_id),
            ).fetchone()
            if target is None:
                return None
            self._conn.execute(
                "UPDATE sessions SET is_active = 0, updated_at = ? WHERE scope_key = ? AND is_active = 1",
                (now, scope_key),
            )
            self._conn.execute(
                "UPDATE sessions SET is_active = 1, updated_at = ? WHERE id = ?",
                (now, target["id"]),
            )
            refreshed = self._conn.execute(
                "SELECT * FROM sessions WHERE id = ?", (target["id"],)
            ).fetchone()
            return self._to_record(refreshed)

    def list_scope_sessions(self, scope_key: str, *, limit: int = 25) -> list[SessionRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM sessions WHERE scope_key = ? ORDER BY updated_at DESC, id DESC LIMIT ?",
                (scope_key, limit),
            ).fetchall()
            return [self._to_record(r) for r in rows]

    def get_by_session_id(self, session_id: str) -> SessionRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM sessions WHERE session_id = ? LIMIT 1",
                (session_id,),
            ).fetchone()
            return self._to_record(row) if row else None

    def get_active_by_channel(self, discord_channel_id: int) -> SessionRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM sessions WHERE discord_channel_id = ? AND is_active = 1 ORDER BY id DESC LIMIT 1",
                (discord_channel_id,),
            ).fetchone()
            return self._to_record(row) if row else None

    def mark_participated(
        self,
        scope_key: str,
        *,
        muse_exists: bool | None = None,
        last_bot_message_id: int | None = None,
    ) -> None:
        now = int(time.time())
        with self._lock, self._conn:
            updates = ["participated = 1", "updated_at = ?"]
            params: list[object] = [now]
            if muse_exists is not None:
                updates.append("muse_exists = ?")
                params.append(1 if muse_exists else 0)
            if last_bot_message_id is not None:
                updates.append("last_bot_message_id = ?")
                params.append(last_bot_message_id)
            params.append(scope_key)
            self._conn.execute(
                f"UPDATE sessions SET {', '.join(updates)} WHERE scope_key = ? AND is_active = 1",
                params,
            )

    def has_participated(self, discord_channel_id: int) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT participated FROM sessions WHERE discord_channel_id = ? AND participated = 1 LIMIT 1",
                (discord_channel_id,),
            ).fetchone()
            return row is not None

    def update_title(
        self,
        *,
        session_id: str | None = None,
        discord_channel_id: int | None = None,
        title: str,
        title_source: TitleSource,
        mark_muse_synced: bool = False,
    ) -> SessionRecord | None:
        now = int(time.time())
        with self._lock, self._conn:
            if session_id is not None:
                row = self._conn.execute(
                    "SELECT * FROM sessions WHERE session_id = ? LIMIT 1", (session_id,)
                ).fetchone()
            elif discord_channel_id is not None:
                row = self._conn.execute(
                    "SELECT * FROM sessions WHERE discord_channel_id = ? AND is_active = 1 ORDER BY id DESC LIMIT 1",
                    (discord_channel_id,),
                ).fetchone()
            else:
                return None

            if row is None:
                return None

            synced_val = title if mark_muse_synced else row["muse_synced_title"]
            self._conn.execute(
                """
                UPDATE sessions
                SET title = ?, title_source = ?, muse_synced_title = ?, updated_at = ?
                WHERE id = ?
                """,
                (title, title_source, synced_val, now, row["id"]),
            )
            updated = self._conn.execute(
                "SELECT * FROM sessions WHERE id = ?", (row["id"],)
            ).fetchone()
            return self._to_record(updated)

    def mark_title_synced_to_muse(self, session_id: str, title: str) -> None:
        now = int(time.time())
        with self._lock, self._conn:
            self._conn.execute(
                "UPDATE sessions SET muse_synced_title = ?, updated_at = ? WHERE session_id = ?",
                (title, now, session_id),
            )

    @staticmethod
    def _to_record(row: sqlite3.Row) -> SessionRecord:
        return SessionRecord(
            scope_key=str(row["scope_key"]),
            session_id=row["session_id"],
            discord_channel_id=int(row["discord_channel_id"]),
            parent_channel_id=(
                int(row["parent_channel_id"]) if row["parent_channel_id"] is not None else None
            ),
            title=str(row["title"] or ""),
            title_source=row["title_source"],
            muse_synced_title=row["muse_synced_title"],
            muse_exists=bool(row["muse_exists"]),
            participated=bool(row["participated"]),
            last_bot_message_id=(
                int(row["last_bot_message_id"])
                if row["last_bot_message_id"] is not None
                else None
            ),
            is_active=bool(row["is_active"]),
            created_at=int(row["created_at"]),
            updated_at=int(row["updated_at"]),
        )
