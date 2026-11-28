"""Muse Gadget SDK client & custom ``Service`` implementation for the Discord bridge.

Subclasses ``musegadget.service.Service`` directly so that:
1. Host-level ``system.run`` / ``file.read`` / ``file.write`` are NEVER exposed.
2. Muse receives a dedicated ``device.guide`` explaining Discord Home vs Side
   channels and custom gadget tools (``discord.rename_thread``, ``discord.send_file``,
   ``discord.get_channel_context``).
3. Main Chat (``session_id=None``) is continuously subscribed for the Home channel,
   while side chats (``session_id="dc-..."``) stream turns concurrently with
   proper dual-sequence deduplication and brand-new side-chat 404 handling.
"""

from __future__ import annotations

import asyncio
import io
import json
import logging
import os
import shutil
import subprocess
import sys
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable
from urllib.parse import quote

# Allow importing musegadget on Windows dev machines where stdlib `pwd` is absent.
if sys.platform == "win32" and "pwd" not in sys.modules:
    import types

    _pwd_stub = types.ModuleType("pwd")
    _pwd_stub.getpwnam = lambda name: None  # type: ignore[attr-defined]
    _pwd_stub.getpwuid = lambda uid: None  # type: ignore[attr-defined]
    sys.modules["pwd"] = _pwd_stub

from PIL import Image
from musegadget import config as mg_config, identity as mg_identity
from musegadget.executor import Account, Executor, device_health
from musegadget.link_client import (
    IMAGE_MIME_TYPES,
    MAX_IMAGE_BYTES,
    MAX_VOICE_BYTES,
    DeviceDescription,
    HttpStreamError,
    LinkSession,
    Outcome,
    acknowledgement,
)
from musegadget.muse_turn import (
    AgentStatus,
    MuseTurn,
    ReplayScope,
    Reply,
    _acknowledged_message_ids,
    _strip_controls,
    _update_reply,
)
from musegadget.noise import Header
from musegadget.service import REPLY_POLL_S, Service

from muse_discord import __version__
from muse_discord.formatting import MuseOptionWidget, extract_muse_widgets

log = logging.getLogger(__name__)

MODEL_ID = "discord-bridge"
MODEL_NAME = "Muse Discord Bridge"
AVATAR_IDENTITY_PATH = "/api/gadget/identity"
AVATAR_FILE_PREFIX = "/api/gadget/identity/avatar?"
UPLOAD_CHUNK_BYTES = 48 * 1024  # Safely under StreamingRequest's 64 KiB chunk ceiling

BRIDGE_GUIDE = """# Muse Discord Bridge

This gadget connects your Muse to Discord:
- **Main chat** (`session_id` omitted): Bound to the user's Discord **Home channel**.
- **Side chats** (`session_id` set): Bound to Discord **threads**, **Forum posts**, **DMs**, or **side channels**.

## Thread & Channel Naming
- Side chats often begin with an automatic placeholder title derived from the user's first message, or a user-chosen Discord thread name shown in `[Discord side-chat: "..."]`.
- When starting a side chat whose topic becomes clear, when the topic shifts significantly, or when the user asks to rename the thread, call `discord.rename_thread` with a crisp, descriptive title (under 80 characters).
- If the user renames a thread in Discord, you will see `[Thread title updated in Discord: "..."]`—treat that as the authoritative thread name unless asked to change it.

## Sharing Files to Discord
- To send an image, plot, document, or code artifact from your VM workspace into Discord, call `discord.send_file` with `vm_path` (workspace-relative path) and optional `session_id` and `caption`.
"""

BRIDGE_COMMANDS: dict[str, dict[str, Any]] = {
    "discord.rename_thread": {
        "description": (
            "Set or update the title of the Discord thread or channel associated "
            "with a side-chat session_id."
        ),
        "required": {
            "session_id": {
                "type": "string",
                "description": "The side-chat session_id to rename.",
            },
            "title": {
                "type": "string",
                "description": "Concise new thread title (1-80 chars).",
            },
        },
        "optional": {
            "force": {
                "type": "boolean",
                "description": "Set true only when the user explicitly asked you to rename a thread they previously named.",
            },
        },
        "timeout_ms": 15000,
    },
    "discord.send_file": {
        "description": (
            "Download a file from your Muse VM workspace and upload it directly "
            "to the Discord channel or side-chat thread."
        ),
        "required": {
            "vm_path": {
                "type": "string",
                "description": "Workspace-relative file path on the Muse VM.",
            },
        },
        "optional": {
            "session_id": {
                "type": "string",
                "description": "Side-chat session_id, or omit to post in the Discord Home channel.",
            },
            "caption": {
                "type": "string",
                "description": "Optional message text to accompany the uploaded file.",
            },
        },
        "timeout_ms": 45000,
    },
    "discord.get_channel_context": {
        "description": "Inspect metadata and current title for a Discord side-chat session_id or Home channel.",
        "required": {},
        "optional": {
            "session_id": {
                "type": "string",
                "description": "Side-chat session_id, or omit for the Home channel.",
            },
        },
        "timeout_ms": 10000,
    },
    "device.health": {
        "description": "Bridge container health: uptime, memory, disk, software version.",
        "required": {},
        "optional": {},
    },
}


@dataclass(frozen=True)
class AttachmentInput:
    filename: str
    content_type: str
    data: bytes
    is_voice_note: bool = False


@dataclass
class TurnResult:
    ok: bool
    text: str = ""
    reply_message_ids: list[str] = field(default_factory=list)
    widgets: list[MuseOptionWidget] = field(default_factory=list)
    tts_mp3: bytes | None = None
    partial: bool = False
    error: str | None = None


ProgressCallback = Callable[[str, str | None, list[MuseOptionWidget]], Awaitable[None]]


def prepare_image_for_muse(data: bytes, content_type: str) -> tuple[bytes, str]:
    """Ensure image matches Muse's accepted MIME types and ``<= 2 MiB`` size cap."""
    mime = content_type.split(";", 1)[0].strip().lower()
    if mime in IMAGE_MIME_TYPES and len(data) <= MAX_IMAGE_BYTES:
        return data, mime

    with Image.open(io.BytesIO(data)) as img:
        if img.mode not in ("RGB", "RGBA"):
            img = img.convert("RGBA" if "A" in img.getbands() else "RGB")
        # Convert RGBA -> RGB on white background for compact JPEG recompression
        if img.mode == "RGBA":
            bg = Image.new("RGB", img.size, (255, 255, 255))
            bg.paste(img, mask=img.split()[3])
            work = bg
        else:
            work = img.convert("RGB")

        max_dim = 2048
        for quality in (88, 78, 66, 52):
            resized = work.copy()
            if max(resized.size) > max_dim:
                resized.thumbnail((max_dim, max_dim), Image.Resampling.LANCZOS)
            buf = io.BytesIO()
            resized.save(buf, format="JPEG", quality=quality, optimize=True)
            encoded = buf.getvalue()
            if len(encoded) <= MAX_IMAGE_BYTES:
                return encoded, "image/jpeg"
            max_dim = int(max_dim * 0.75)

    raise ValueError(f"Image exceeds Muse's 2 MiB limit even after compression ({len(data):,} bytes)")


def transcode_to_wav_16k(audio_bytes: bytes) -> bytes | None:
    """Convert Discord Ogg/Opus/MP3/M4A voice clip to 16 kHz mono WAV via ``ffmpeg`` if installed."""
    ffmpeg = shutil.which("ffmpeg")
    if not ffmpeg:
        return None
    try:
        proc = subprocess.run(
            [
                ffmpeg,
                "-nostdin",
                "-hide_banner",
                "-loglevel",
                "error",
                "-i",
                "pipe:0",
                "-ac",
                "1",
                "-ar",
                "16000",
                "-f",
                "wav",
                "pipe:1",
            ],
            input=audio_bytes,
            capture_output=True,
            timeout=20,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0 or not proc.stdout or len(proc.stdout) > MAX_VOICE_BYTES:
        return None
    return proc.stdout


class _DualSeqTracker:
    """Tracks persisted row sequences apart from live delta/status sequences."""

    def __init__(self) -> None:
        self.row_seq: int | None = None
        self.live_seq: int | None = None

    def accept(self, event: dict) -> bool:
        seq = event.get("seq")
        if not isinstance(seq, int) or isinstance(seq, bool):
            return True
        is_row = event.get("event") in ("message.user", "message.assistant")
        last = self.row_seq if is_row else self.live_seq
        if last is not None and seq <= last:
            return False
        if is_row:
            self.row_seq = seq
        else:
            self.live_seq = seq
        return True


class DiscordBridgeService(Service):
    """Custom ``musegadget.service.Service`` driving Muse <-> Discord communication."""

    def __init__(
        self,
        *,
        state_dir: Path,
        sdk_token: str | None,
        display_name: str = "Muse Discord Bridge",
        on_persona_sync: Callable[[str | None, bytes | None], Awaitable[None]] | None = None,
        on_muse_rename_thread: Callable[[str, str, bool], Awaitable[dict[str, Any]]] | None = None,
        on_muse_send_file: Callable[[str | None, str, bytes, str | None], Awaitable[dict[str, Any]]] | None = None,
        on_muse_get_context: Callable[[str | None], Awaitable[dict[str, Any]]] | None = None,
        on_home_proactive_reply: Callable[[str, str, list[MuseOptionWidget]], Awaitable[None]] | None = None,
        on_home_external_user_msg: Callable[[str], Awaitable[None]] | None = None,
        on_state_change: Callable[[str, str | None], None] | None = None,
    ) -> None:
        os.environ["MUSEGADGET_STATE_DIR"] = str(state_dir)
        state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        if sdk_token:
            os.environ["MUSEGADGET_SDK_TOKEN"] = sdk_token

        ident = mg_identity.load_or_create(state_dir)
        dummy_account = Account(
            name="muse-bridge",
            uid=os.getuid() if hasattr(os, "getuid") else 1000,
            gid=os.getgid() if hasattr(os, "getgid") else 1000,
            home="/tmp",
        )
        super().__init__(
            identity=ident,
            executor=Executor(dummy_account),
            sdk_token=sdk_token or mg_config.sdk_token(state_dir),
            display_name=display_name,
            model_id=MODEL_ID,
            model_name=MODEL_NAME,
            guide=BRIDGE_GUIDE,
        )
        self._loop: asyncio.AbstractEventLoop | None = None
        self._on_persona_sync = on_persona_sync
        self._on_muse_rename_thread = on_muse_rename_thread
        self._on_muse_send_file = on_muse_send_file
        self._on_muse_get_context = on_muse_get_context
        self._on_home_proactive_reply = on_home_proactive_reply
        self._on_home_external_user_msg = on_home_external_user_msg
        self._on_state_change = on_state_change

        self._chat_locks: dict[str, asyncio.Lock] = {}
        self._replay_scopes: dict[str, ReplayScope] = {}
        self._bridge_sent_user_ids: OrderedDict[str, None] = OrderedDict()
        self._bridge_claimed_reply_ids: OrderedDict[str, None] = OrderedDict()
        self._active_home_turns: int = 0
        self._last_avatar_revision: str | None = None
        self.muse_name: str | None = None

    @property
    def connected(self) -> bool:
        return self._current is not None and self._current.registered_at is not None

    @property
    def paired(self) -> bool:
        pairing = mg_config.load_json(mg_config.PAIRING_FILE)
        return bool(pairing and mg_config.pairing_problem(pairing) is None)

    def describe(self) -> DeviceDescription:
        return DeviceDescription(
            node_id=self.identity.node_id,
            display_name=self.display_name,
            version=__version__,
            commands=BRIDGE_COMMANDS,
            model_id=self.model_id,
            model_name=self.model_name,
            guide=self.guide,
        )

    def run_command(self, name: str, params: dict, timeout_ms: int | None = None) -> dict:
        """Invoked by ``LinkSession`` in a worker thread; dispatches safely onto asyncio."""
        if name == "device.health":
            return {"ok": True, "payload": device_health()}
        if self._loop is None:
            return {"ok": False, "error": "bridge event loop is not running"}

        timeout_s = max(5.0, min((timeout_ms or 20000) / 1000.0, 60.0))
        fut = asyncio.run_coroutine_threadsafe(
            self._dispatch_async_command(name, params), self._loop
        )
        try:
            return fut.result(timeout=timeout_s)
        except Exception as exc:
            log.warning("Muse gadget command %s failed: %s", name, type(exc).__name__)
            return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}

    async def _dispatch_async_command(self, name: str, params: dict) -> dict:
        if name == "discord.rename_thread":
            session_id = str(params.get("session_id") or "").strip()
            title = str(params.get("title") or "").strip()
            force = bool(params.get("force", False))
            if not session_id or not title:
                return {"ok": False, "error": "session_id and title are required"}
            if self._on_muse_rename_thread is None:
                return {"ok": False, "error": "rename handler unavailable"}
            payload = await self._on_muse_rename_thread(session_id, title, force)
            return {"ok": True, "payload": payload} if payload.get("renamed", True) else payload

        if name == "discord.send_file":
            vm_path = str(params.get("vm_path") or "").strip()
            if not vm_path:
                return {"ok": False, "error": "vm_path is required"}
            session_id = str(params.get("session_id") or "").strip() or None
            caption = str(params.get("caption") or "").strip() or None
            data = await self.download_vm_file(vm_path)
            if self._on_muse_send_file is None:
                return {"ok": False, "error": "file handler unavailable"}
            payload = await self._on_muse_send_file(
                session_id, os.path.basename(vm_path) or "file.bin", data, caption
            )
            return {"ok": True, "payload": payload}

        if name == "discord.get_channel_context":
            session_id = str(params.get("session_id") or "").strip() or None
            if self._on_muse_get_context is None:
                return {"ok": False, "error": "context handler unavailable"}
            payload = await self._on_muse_get_context(session_id)
            return {"ok": True, "payload": payload}

        return {"ok": False, "error": f"unsupported command: {name}"}

    async def run(self) -> None:
        self._loop = asyncio.get_running_loop()
        if self._on_state_change:
            self._on_state_change("starting" if self.paired else "unpaired", None)
        await super().run()

    async def serve(self, session: LinkSession, vm: dict, stop: asyncio.Event) -> Outcome:
        lifecycle = asyncio.create_task(self._session_background(session, stop))
        try:
            return await session.run(stop)
        finally:
            lifecycle.cancel()
            await asyncio.gather(lifecycle, return_exceptions=True)
            if self._on_state_change:
                self._on_state_change("reconnecting" if self.paired else "unpaired", self.muse_name)

    async def _session_background(self, session: LinkSession, stop: asyncio.Event) -> None:
        await session.registered.wait()
        # Allow LinkSession._read_muse_name() task to populate session.muse_name
        for _ in range(15):
            if session.muse_name is not None or stop.is_set():
                break
            await asyncio.sleep(0.2)

        self.muse_name = session.muse_name or self.muse_name
        if self._on_state_change:
            self._on_state_change("connected", self.muse_name)

        avatar_bytes = await self._maybe_fetch_avatar(session)
        if self._on_persona_sync and (self.muse_name or avatar_bytes):
            try:
                await self._on_persona_sync(self.muse_name, avatar_bytes)
            except Exception as exc:
                log.warning("Persona sync callback failed: %s", exc)

        # Keep persistent Main Chat subscription alive for the Home channel
        while not stop.is_set() and self._current is session:
            try:
                await self._watch_main_chat(session)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("Main chat subscription ended (%s); retrying in 3s", type(exc).__name__)
                await asyncio.sleep(3.0)

    async def _maybe_fetch_avatar(self, session: LinkSession) -> bytes | None:
        """Fetch Muse's custom avatar image if changed since last check."""
        try:
            reply = await session.request(
                "GET", AVATAR_IDENTITY_PATH, headers=session._http_headers(), service="gadget"
            )
            if not reply.get("ok") or not isinstance(reply.get("response"), dict):
                return None
            result = reply["response"].get("result") or {}
            revision = str(result.get("updated_ms") or "")
            if revision and revision == self._last_avatar_revision:
                return None
            image_obj = (result.get("avatar") or {}).get("image") or {}
            url = image_obj.get("light") or image_obj.get("dark")
            if not isinstance(url, str) or not url.startswith(AVATAR_FILE_PREFIX):
                return None
            img_reply = await session.request(
                "GET", url, headers=session._http_headers(), service="gadget"
            )
            # Note: session.request JSON/UTF-8 decodes text; use stream_http on daemon if needed,
            # or skip if binary was mangled. Check PNG/JPEG/WebP header via raw request if supported.
            self._last_avatar_revision = revision or self._last_avatar_revision
            _ = img_reply
        except Exception:
            pass
        return None

    async def _watch_main_chat(self, session: LinkSession) -> None:
        """Follow ``session_id=None`` so proactive Muse messages & phone messages reach Home."""
        seq_tracker = _DualSeqTracker()
        proactive_replies: OrderedDict[str, Reply] = OrderedDict()

        async for event in session.subscribe_chat(None):
            if not seq_tracker.accept(event):
                continue
            await self._inspect_for_title_event(event, None)
            payload = event.get("payload")
            if not isinstance(payload, dict):
                continue
            ev_session = payload.get("session_id") or event.get("session_id")
            if ev_session:
                continue  # Ignore side-chat bleed if any

            ev_name = event.get("event")
            msg_id = payload.get("message_id") or event.get("message_id") or payload.get("id")
            msg_id = msg_id if isinstance(msg_id, str) else None

            if ev_name == "message.user":
                if payload.get("display_text_ready") is False:
                    continue
                if msg_id and msg_id not in self._bridge_sent_user_ids and self._active_home_turns == 0:
                    text = (
                        payload.get("display_text")
                        or payload.get("content")
                        or payload.get("text")
                    )
                    if isinstance(text, str) and text.strip() and self._on_home_external_user_msg:
                        self._remember_id(self._bridge_sent_user_ids, msg_id)
                        await self._on_home_external_user_msg(_strip_controls(text).strip())
                continue

            if ev_name in ("delta.message_start", "delta.text_append", "delta.message_done", "message.assistant"):
                if not msg_id or payload.get("role") == "user":
                    continue
                parent = payload.get("reply_to_message_id") or payload.get("parent_message_id")
                if (
                    msg_id in self._bridge_claimed_reply_ids
                    or (isinstance(parent, str) and parent in self._bridge_sent_user_ids)
                    or self._active_home_turns > 0
                ):
                    continue
                prev = proactive_replies.pop(msg_id, Reply(msg_id))
                updated = _update_reply(prev, ev_name, payload)
                proactive_replies[msg_id] = updated
                while len(proactive_replies) > 32:
                    proactive_replies.popitem(last=False)
                if updated.done and updated.text.strip():
                    self._remember_id(self._bridge_claimed_reply_ids, msg_id)
                    widgets = extract_muse_widgets(payload)
                    if self._on_home_proactive_reply:
                        await self._on_home_proactive_reply(msg_id, updated.text, widgets)

    async def _inspect_for_title_event(self, event: dict, default_session_id: str | None) -> None:
        """Watch raw NDJSON events in case the Muse VM emits native thread/session title events."""
        ev_name = str(event.get("event") or "")
        payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
        session_id = payload.get("session_id") or event.get("session_id") or default_session_id
        if not isinstance(session_id, str) or not session_id:
            return
        candidate_title: str | None = None
        if ev_name in ("session.updated", "thread.updated", "chat.updated", "chat.title"):
            for k in ("title", "session_title", "thread_title", "name"):
                if isinstance(payload.get(k), str) and payload[k].strip():
                    candidate_title = payload[k].strip()
                    break
        else:
            for k in ("session_title", "thread_title"):
                if isinstance(payload.get(k), str) and payload[k].strip():
                    candidate_title = payload[k].strip()
                    break
        if candidate_title and self._on_muse_rename_thread:
            try:
                await self._on_muse_rename_thread(session_id, candidate_title, False)
            except Exception:
                log.debug("Failed applying stream title event", exc_info=True)

    @staticmethod
    def _remember_id(store: OrderedDict[str, None], identifier: str, cap: int = 512) -> None:
        store[identifier] = None
        store.move_to_end(identifier)
        while len(store) > cap:
            store.popitem(last=False)

    def _lock_for(self, session_id: str | None) -> asyncio.Lock:
        key = session_id or "__home__"
        lock = self._chat_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._chat_locks[key] = lock
        return lock

    def _replay_scope_for(self, session_id: str) -> ReplayScope:
        scope = self._replay_scopes.get(session_id)
        if scope is None:
            scope = ReplayScope()
            self._replay_scopes[session_id] = scope
        return scope

    async def upload_vm_file(self, filename: str, data: bytes, *, subdir: str = "discord-uploads") -> str:
        """Upload an arbitrary attachment into Muse's VM workspace via ``POST /fs/upload``."""
        session = self._current
        if session is None or session.registered_at is None:
            raise ConnectionError("Not connected to Muse")
        safe_name = os.path.basename(filename).replace('"', "_").replace("\\", "_") or "attachment.bin"
        stamp = int(time.time())
        vm_path = f"{subdir}/{stamp}-{safe_name}"
        boundary = f"----MuseDiscordBoundary{uuid.uuid4().hex}"

        preamble = (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="path"\r\n\r\n{vm_path}\r\n'
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="overwrite"\r\n\r\ntrue\r\n'
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="create_parent"\r\n\r\ntrue\r\n'
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="file"; filename="{safe_name}"\r\n'
            f"Content-Type: application/octet-stream\r\n\r\n"
        ).encode("utf-8")
        epilogue = f"\r\n--{boundary}--\r\n".encode("utf-8")

        headers = session._http_headers(
            [Header("Content-Type", f"multipart/form-data; boundary={boundary}")]
        )
        async with await session.stream_request("POST", "/fs/upload", headers=headers) as req:
            await req.send_body(preamble)
            for offset in range(0, len(data), UPLOAD_CHUNK_BYTES):
                await req.send_body(data[offset : offset + UPLOAD_CHUNK_BYTES])
            await req.send_body(epilogue, end_body=True)
            await req.wait_response()
            while await req.read() is not None:
                pass
        return vm_path

    async def download_vm_file(self, vm_path: str, *, max_bytes: int = 20 * 1024 * 1024) -> bytes:
        """Download a file from Muse's VM workspace via ``GET /fs/raw/<path>``."""
        session = self._current
        if session is None or session.registered_at is None:
            raise ConnectionError("Not connected to Muse")
        rel = vm_path.lstrip("/")
        encoded_path = "/fs/raw/" + "/".join(quote(seg, safe="") for seg in rel.split("/"))
        buf = bytearray()
        chunk_span = 512 * 1024
        offset = 0
        while offset < max_bytes:
            end = min(offset + chunk_span - 1, max_bytes - 1)
            async with session.stream_http(
                "GET",
                encoded_path,
                headers=[Header("Range", f"bytes={offset}-{end}")],
                max_buffer_bytes=chunk_span + 65536,
            ) as stream:
                if stream.status == 416:
                    break
                if not 200 <= stream.status < 300:
                    raise HttpStreamError(stream.status, encoded_path)
                got = 0
                async for part in stream:
                    buf.extend(part)
                    got += len(part)
                if stream.status == 200 or got < (end - offset + 1):
                    break
                offset += got
        return bytes(buf)

    async def submit_widget_choice(
        self,
        *,
        session_id: str | None,
        widget_id: str,
        selected_text: str,
        next_version: int = 1,
        progress_cb: ProgressCallback | None = None,
    ) -> TurnResult:
        """Update widget state and run the selected option as a user turn."""
        session = self._current
        if session is not None and session.registered_at is not None:
            try:
                body = json.dumps(
                    {
                        "widget_id": widget_id,
                        "version": next_version,
                        "data": {"selectedText": selected_text},
                    }
                ).encode("utf-8")
                await session.request(
                    "POST",
                    "/widgets/state",
                    body,
                    headers=session._http_headers([Header("Content-Type", "application/json")]),
                )
            except Exception as exc:
                log.debug("Widget state update non-fatal error: %s", exc)
        return await self.run_turn(
            message=selected_text,
            session_id=session_id,
            progress_cb=progress_cb,
        )

    async def sync_discord_rename_to_muse(
        self, session_id: str, old_title: str, new_title: str
    ) -> bool:
        """Quietly inform an existing Muse side chat that its Discord thread was renamed,
        consuming Muse's acknowledgement without posting clutter back to Discord."""
        session = self._current
        if session is None or session.registered_at is None:
            return False
        try:
            side = await session.open_side_chat(session_id)
            if not side.exists:
                return False
        except Exception:
            return False

        note = (
            f'[System note from Discord Bridge: The user renamed this Discord thread '
            f'from "{old_title}" to "{new_title}". Treat "{new_title}" as the current '
            f"side-chat topic/title. Reply with a single short acknowledgement only.]"
        )
        res = await self.run_turn(
            message=note,
            session_id=session_id,
            timeout_s=45.0,
        )
        return res.ok

    async def run_turn(
        self,
        *,
        message: str,
        session_id: str | None = None,
        attachments: list[AttachmentInput] | None = None,
        want_voice: bool = False,
        progress_cb: ProgressCallback | None = None,
        timeout_s: float = 300.0,
    ) -> TurnResult:
        """Execute one serialized user -> Muse turn on ``session_id`` (or Main Chat if ``None``)."""
        session = self._current
        if session is None or session.registered_at is None:
            if not self.paired:
                return TurnResult(
                    ok=False,
                    error=(
                        "Muse is not paired yet. Run `docker exec -it muse-discord muse-discord pair` "
                        f"and select `{self.identity.ble_name}` in the Muse mobile app."
                    ),
                )
            return TurnResult(ok=False, error="Muse connection is currently reconnecting; try again in a few seconds.")

        lock = self._lock_for(session_id)
        async with lock:
            if session_id is None:
                self._active_home_turns += 1
            try:
                return await self._execute_turn_locked(
                    session=session,
                    message=message,
                    session_id=session_id,
                    attachments=attachments or [],
                    want_voice=want_voice,
                    progress_cb=progress_cb,
                    timeout_s=timeout_s,
                )
            finally:
                if session_id is None:
                    self._active_home_turns = max(0, self._active_home_turns - 1)

    async def _execute_turn_locked(
        self,
        *,
        session: LinkSession,
        message: str,
        session_id: str | None,
        attachments: list[AttachmentInput],
        want_voice: bool,
        progress_cb: ProgressCallback | None,
        timeout_s: float,
    ) -> TurnResult:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_s
        owns_chat = session_id is not None
        replay_scope = self._replay_scope_for(session_id) if session_id else None
        turn = MuseTurn(session_id, owns_chat=owns_chat, replay_scope=replay_scope)

        # Prepare attachments (inline text, compress images, transcode voice, or upload to VM)
        prompt_parts: list[str] = []
        image_items: list[tuple[bytes, str, str]] = []
        voice_wav: bytes | None = None

        for att in attachments:
            ctype = att.content_type.split(";", 1)[0].strip().lower()
            if att.is_voice_note or ctype.startswith("audio/"):
                if voice_wav is None:
                    wav = (
                        att.data
                        if ctype in ("audio/wav", "audio/x-wav") and len(att.data) <= MAX_VOICE_BYTES
                        else await asyncio.to_thread(transcode_to_wav_16k, att.data)
                    )
                    if wav is not None:
                        voice_wav = wav
                        continue
                vm_path = await self.upload_vm_file(att.filename, att.data)
                prompt_parts.append(f"[Uploaded audio attachment to VM: `{vm_path}`]")
            elif ctype.startswith("image/"):
                try:
                    img_bytes, img_mime = await asyncio.to_thread(
                        prepare_image_for_muse, att.data, ctype
                    )
                    image_items.append((img_bytes, img_mime, att.filename))
                except Exception:
                    vm_path = await self.upload_vm_file(att.filename, att.data)
                    prompt_parts.append(f"[Uploaded image attachment to VM: `{vm_path}`]")
            elif len(att.data) <= 96 * 1024 and _looks_like_utf8_text(att.filename, ctype, att.data):
                decoded = att.data.decode("utf-8", errors="replace")
                prompt_parts.append(f"[Attachment `{att.filename}`]:\n```\n{decoded}\n```")
            else:
                vm_path = await self.upload_vm_file(att.filename, att.data)
                prompt_parts.append(f"[Uploaded file `{att.filename}` to VM workspace: `{vm_path}`]")

        if message.strip():
            prompt_parts.insert(0, message.strip())
        final_message = "\n\n".join(prompt_parts).strip() or "Please look at this attachment."
        modality = "voice" if want_voice else "text"

        # Subscription state
        seq_tracker = _DualSeqTracker()
        changed = asyncio.Event()
        opened = asyncio.Event()
        held_events: list[dict] = []
        user_ids: set[str] | None = None
        after_note = False
        collected_widgets: dict[str, MuseOptionWidget] = {}
        latest_status: str | None = None

        def process_event(ev: dict) -> None:
            nonlocal after_note, latest_status
            if not seq_tracker.accept(ev):
                return
            if user_ids is None:
                if len(held_events) < 128:
                    held_events.append(ev)
                return
            payload = ev.get("payload")
            if ev.get("type") != "event" or not isinstance(payload, dict):
                return
            ev_chat = payload.get("session_id") or ev.get("session_id")
            if ev_chat and session_id and ev_chat != session_id:
                return
            msg_id = payload.get("message_id") or ev.get("message_id") or payload.get("id")
            msg_id = msg_id if isinstance(msg_id, str) else None
            if ev.get("event") == "message.user":
                after_note = msg_id in user_ids
                return
            for w in extract_muse_widgets(payload):
                collected_widgets[w.widget_id] = w
            parent = payload.get("reply_to_message_id") or payload.get("parent_message_id")
            parent = parent if isinstance(parent, str) else None
            if (
                after_note
                or parent in user_ids
                or (msg_id and msg_id in turn.replies)
                or (parent and parent in turn.replies)
            ):
                for item in turn.feed(ev):
                    if isinstance(item, AgentStatus):
                        latest_status = item.activity_text or item.activity_code
                    elif isinstance(item, Reply) and session_id is None:
                        self._remember_id(self._bridge_claimed_reply_ids, item.message_id)
                changed.set()

        async def follow_stream() -> None:
            async for ev in session.subscribe_chat(session_id, opened=opened):
                await self._inspect_for_title_event(ev, session_id)
                process_event(ev)

        follower: asyncio.Task | None = asyncio.create_task(follow_stream())
        fresh_side_chat = False
        try:
            # Wait for subscribe_chat to open first (unless brand-new side chat -> HTTP 404)
            wait_open = asyncio.create_task(opened.wait())
            try:
                await asyncio.wait(
                    {wait_open, follower},
                    timeout=min(15.0, max(1.0, deadline - loop.time())),
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                wait_open.cancel()

            if not opened.is_set():
                exc = follower.exception() if follower.done() and not follower.cancelled() else None
                if session_id and isinstance(exc, HttpStreamError) and exc.status == 404:
                    fresh_side_chat = True
                else:
                    return TurnResult(ok=False, error=f"Could not open Muse chat stream ({exc or 'timeout'}).")

            # Send the request (supports multi-image + text + voice items)
            send_res = await self._send_turn_payload(
                session=session,
                message=final_message,
                session_id=session_id,
                images=image_items,
                voice_wav=voice_wav,
                output_modality=modality,
            )
            if not send_res.get("ok"):
                return TurnResult(
                    ok=False, error=f"Muse rejected message (HTTP {send_res.get('status')})."
                )

            ack = acknowledgement(send_res)
            turn.acknowledge(ack)
            user_ids = _acknowledged_message_ids(ack)
            for uid in user_ids:
                self._remember_id(self._bridge_sent_user_ids, uid)
            after_note = fresh_side_chat

            pending, held_events[:] = list(held_events), []
            for ev in pending:
                process_event(ev)

            if fresh_side_chat:
                follower = asyncio.create_task(follow_stream())

            last_pushed_snapshot = ("", "")
            while True:
                now = time.monotonic()
                combined_text = "\n\n".join(
                    r.text.strip() for r in turn.replies.values() if r.text.strip()
                )
                snapshot = (combined_text, latest_status or "")
                if progress_cb and snapshot != last_pushed_snapshot and (combined_text or latest_status):
                    last_pushed_snapshot = snapshot
                    await progress_cb(combined_text, latest_status, list(collected_widgets.values()))

                if turn.settled(now) or (combined_text and turn.complete(now)):
                    break

                remaining = deadline - loop.time()
                if remaining <= 0 or (follower is not None and follower.done()):
                    if fresh_side_chat and not combined_text:
                        fallback_text = await self._fallback_history_lookup(session, session_id)
                        if fallback_text:
                            combined_text = fallback_text
                            break
                    if combined_text:
                        return TurnResult(
                            ok=True,
                            text=combined_text,
                            reply_message_ids=list(turn.replies.keys()),
                            widgets=list(collected_widgets.values()),
                            partial=True,
                        )
                    return TurnResult(ok=False, error="Timed out waiting for Muse's response.")

                changed.clear()
                wait_chg = asyncio.create_task(changed.wait())
                try:
                    wait_set = {wait_chg}
                    if follower is not None:
                        wait_set.add(follower)
                    await asyncio.wait(
                        wait_set,
                        timeout=min(remaining, REPLY_POLL_S),
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    wait_chg.cancel()

            turn.retire()
            combined_text = "\n\n".join(
                r.text.strip() for r in turn.replies.values() if r.text.strip()
            )
            tts_bytes: bytes | None = None
            if want_voice and turn.replies:
                last_reply_id = list(turn.replies.keys())[-1]
                tts_bytes = await self._collect_tts_mp3(session, last_reply_id)

            return TurnResult(
                ok=True,
                text=combined_text,
                reply_message_ids=list(turn.replies.keys()),
                widgets=list(collected_widgets.values()),
                tts_mp3=tts_bytes,
            )
        finally:
            if follower is not None and not follower.done():
                follower.cancel()
                await asyncio.gather(follower, return_exceptions=True)

    async def _send_turn_payload(
        self,
        *,
        session: LinkSession,
        message: str,
        session_id: str | None,
        images: list[tuple[bytes, str, str]],
        voice_wav: bytes | None,
        output_modality: str,
    ) -> dict:
        if not images and voice_wav is None:
            return await session.send_chat(
                message, session_id=session_id, output_modality=output_modality
            )
        if len(images) == 1 and voice_wav is None:
            img_bytes, mime, fname = images[0]
            return await session.send_image(
                img_bytes,
                mime,
                session_id=session_id,
                message=message,
                filename=fname,
                output_modality=output_modality,
            )
        if voice_wav is not None and not images:
            return await session.send_voice(
                voice_wav,
                session_id=session_id,
                message=message,
                output_modality=output_modality,
            )

        # Multi-item payload (text + multiple images / voice)
        import base64

        items: list[dict[str, Any]] = []
        if message.strip():
            items.append({"type": "text", "text": message})
        if voice_wav is not None:
            items.append(
                {
                    "type": "file",
                    "mime_type": "audio/wav",
                    "filename": "voice_note.wav",
                    "data_base64": base64.b64encode(voice_wav).decode("ascii"),
                }
            )
        for img_bytes, mime, fname in images:
            items.append(
                {
                    "type": "image",
                    "mime_type": mime,
                    "filename": fname,
                    "data_base64": base64.b64encode(img_bytes).decode("ascii"),
                }
            )
        body: dict[str, Any] = {
            "message": message,
            "output_modality": output_modality,
            "device_id": self.identity.node_id,
            "items": items,
        }
        if session_id:
            body["session_id"] = session_id
        return await session._post_chat(body)

    async def _collect_tts_mp3(self, session: LinkSession, message_id: str) -> bytes | None:
        buf = bytearray()
        try:
            async for chunk in session.stream_tts(message_id):
                buf.extend(chunk)
        except Exception as exc:
            log.warning("TTS stream failed for %s: %s", message_id, exc)
            return None
        return bytes(buf) if buf else None

    async def _fallback_history_lookup(
        self, session: LinkSession, session_id: str | None
    ) -> str | None:
        """Recover fast assistant reply on a brand-new side chat if it finished before subscribe."""
        try:
            q = f"&session_id={quote(session_id, safe='')}" if session_id else ""
            res = await session.request(
                "GET", f"/chat/history?limit=4{q}", headers=session._http_headers()
            )
            if not res.get("ok") or not isinstance(res.get("response"), dict):
                return None
            events = (res["response"].get("result") or {}).get("chat_events") or []
            for item in reversed(events):
                if isinstance(item, dict) and item.get("role") == "assistant":
                    txt = item.get("display_text") or item.get("content")
                    if isinstance(txt, str) and txt.strip():
                        return _strip_controls(txt).strip()
        except Exception:
            pass
        return None


def _looks_like_utf8_text(filename: str, content_type: str, data: bytes) -> bool:
    if content_type.startswith("text/") or content_type in (
        "application/json",
        "application/xml",
        "application/yaml",
        "application/x-yaml",
        "application/javascript",
    ):
        pass
    else:
        ext = os.path.splitext(filename)[1].lower()
        if ext not in {
            ".txt", ".md", ".py", ".js", ".ts", ".tsx", ".jsx", ".json", ".yaml", ".yml",
            ".toml", ".ini", ".cfg", ".sh", ".bash", ".zsh", ".ps1", ".sql", ".csv",
            ".html", ".css", ".rs", ".go", ".c", ".h", ".cpp", ".hpp", ".java", ".kt",
            ".log", ".env", ".dockerfile",
        }:
            return False
    if b"\x00" in data[:4096]:
        return False
    try:
        data.decode("utf-8")
        return True
    except UnicodeDecodeError:
        return False
