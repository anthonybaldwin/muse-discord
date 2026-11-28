from __future__ import annotations

import asyncio
import io
from pathlib import Path
from typing import AsyncIterator

import pytest
from PIL import Image
from musegadget.link_client import HttpStreamError, MAX_IMAGE_BYTES

from muse_discord.health import HealthReporter, check_health
from muse_discord.muse_client import (
    DiscordBridgeService,
    _DualSeqTracker,
    prepare_image_for_muse,
)


def test_device_description_is_hardened_and_protocol_compliant(tmp_path: Path) -> None:
    svc = DiscordBridgeService(state_dir=tmp_path / "mg", sdk_token=None)
    desc = svc.describe()
    params = desc.register_params()

    assert params["device_family"] == "gadget"
    assert params["model_id"] == "discord-bridge"
    assert not params["model_id"].startswith("muse-")

    # Host shell/filesystem commands MUST NOT be exposed to Muse!
    cmds = params["commands_v2"]
    assert "system.run" not in cmds
    assert "file.read" not in cmds
    assert "file.write" not in cmds
    assert "discord.rename_thread" in cmds
    assert "discord.send_file" in cmds
    assert "device.guide" in cmds


def test_dual_sequence_tracker_preserves_lower_row_seq() -> None:
    tracker = _DualSeqTracker()
    # Live delta events arrive with high seq numbers (e.g. 500, 501)
    assert tracker.accept({"event": "delta.message_start", "seq": 500}) is True
    assert tracker.accept({"event": "delta.text_append", "seq": 501}) is True
    assert tracker.accept({"event": "delta.text_append", "seq": 501}) is False

    # Persisted row event (message.assistant) arrives with chat row seq 12 (< 501)!
    assert tracker.accept({"event": "message.assistant", "seq": 12}) is True
    assert tracker.accept({"event": "message.assistant", "seq": 12}) is False
    assert tracker.accept({"event": "message.assistant", "seq": 13}) is True


def test_oversized_image_compression() -> None:
    # Generate a noisy RGB PNG > 2 MiB
    import os as _os

    raw_pixels = _os.urandom(1400 * 1400 * 3)
    img = Image.frombytes("RGB", (1400, 1400), raw_pixels)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    big_png = buf.getvalue()
    assert len(big_png) > MAX_IMAGE_BYTES

    compressed, mime = prepare_image_for_muse(big_png, "image/png")
    assert mime == "image/jpeg"
    assert len(compressed) <= MAX_IMAGE_BYTES


def test_health_reporter_and_probe(tmp_path: Path) -> None:
    hp = tmp_path / "health.json"
    ok, _ = check_health(hp)
    assert ok is False

    rep = HealthReporter(path=hp, discord_ready=True, discord_latency_s=0.042, muse_state="connected")
    rep.write()
    ok2, msg = check_health(hp)
    assert ok2 is True
    assert "muse=connected" in msg


class _FakeLinkSession:
    """Simulates a registered Muse ``LinkSession`` for brand-new (404 -> create) side chats."""

    def __init__(self) -> None:
        self.registered_at = 1.0
        self.created_sessions: set[str] = set()
        self.sent_messages: list[tuple[str | None, str]] = []

    def _http_headers(self, extra=()):
        return list(extra)

    async def send_chat(
        self, message: str, session_id: str | None = None, *, output_modality: str = "text", device=None
    ) -> dict:
        self.sent_messages.append((session_id, message))
        if session_id:
            self.created_sessions.add(session_id)
        return {
            "ok": True,
            "status": 200,
            "response": {
                "result": {
                    "message_id": "u_msg_1",
                    "session_id": session_id or "main",
                    "is_thread": bool(session_id),
                }
            },
        }

    async def subscribe_chat(
        self, session_id: str | None = None, *, opened: asyncio.Event | None = None
    ) -> AsyncIterator[dict]:
        if session_id and session_id not in self.created_sessions:
            raise HttpStreamError(404, "/chat/subscribe")
        if opened is not None:
            opened.set()
        yield {
            "type": "event",
            "seq": 100,
            "event": "agent.status",
            "payload": {
                "session_id": session_id,
                "reply_to_message_id": "u_msg_1",
                "activity_code": "thinking",
                "activity_text": "Thinking about Pi setup",
            },
        }
        yield {
            "type": "event",
            "seq": 101,
            "event": "delta.text_append",
            "payload": {
                "session_id": session_id,
                "message_id": "a_msg_1",
                "reply_to_message_id": "u_msg_1",
                "text": "Hello from ",
            },
        }
        yield {
            "type": "event",
            "seq": 5,  # Lower persisted row seq than live seq 101!
            "event": "message.assistant",
            "payload": {
                "session_id": session_id,
                "message_id": "a_msg_1",
                "reply_to_message_id": "u_msg_1",
                "role": "assistant",
                "display_text": "Hello from Muse side chat!",
                "display_text_ready": True,
            },
        }
        yield {
            "type": "event",
            "seq": 102,
            "event": "task.status",
            "payload": {
                "session_id": session_id,
                "task_id": "t_1",
                "reply_to_message_id": "u_msg_1",
                "status": "completed",
            },
        }


@pytest.mark.asyncio
async def test_run_turn_handles_fresh_side_chat_404_and_streams(tmp_path: Path) -> None:
    svc = DiscordBridgeService(state_dir=tmp_path / "mg", sdk_token=None)
    fake_session = _FakeLinkSession()
    svc._current = fake_session  # type: ignore[assignment]

    frames: list[tuple[str, str | None]] = []

    async def on_progress(text: str, status: str | None, _widgets: list) -> None:
        frames.append((text, status))

    res = await svc.run_turn(
        message="Test brand new side chat",
        session_id="dc-fresh123",
        progress_cb=on_progress,
        timeout_s=10.0,
    )
    assert res.ok is True
    assert res.text == "Hello from Muse side chat!"
    assert fake_session.sent_messages == [("dc-fresh123", "Test brand new side chat")]
    assert any("Thinking about Pi setup" == s for _, s in frames)
