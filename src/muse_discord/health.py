"""Zero-port container health status writer & CLI probe for Docker HEALTHCHECK.

Avoids binding any TCP socket inside the container (keeping container network
surfaces minimal) while verifying real Discord WebSocket readiness + event loop
heartbeat freshness.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from pathlib import Path

DEFAULT_HEALTH_FILE = Path("/tmp/muse-discord-health.json")
MAX_HEARTBEAT_AGE_S = 45.0


def health_file_path() -> Path:
    raw = os.environ.get("MUSE_DISCORD_HEALTH_FILE", "").strip()
    return Path(raw) if raw else DEFAULT_HEALTH_FILE


@dataclass
class HealthReporter:
    path: Path
    started_at: float = 0.0
    discord_ready: bool = False
    discord_latency_s: float | None = None
    muse_state: str = "starting"
    muse_name: str | None = None

    def write(self) -> None:
        now = time.time()
        if not self.started_at:
            self.started_at = now
        payload = {
            "pid": os.getpid(),
            "updated_at": now,
            "uptime_s": int(now - self.started_at),
            "discord_ready": self.discord_ready,
            "discord_latency_s": (
                round(self.discord_latency_s, 3)
                if self.discord_latency_s is not None and self.discord_latency_s < 999
                else None
            ),
            "muse_state": self.muse_state,
            "muse_name": self.muse_name,
        }
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps(payload), encoding="utf-8")
            os.replace(tmp, self.path)
        except OSError:
            pass

    def clear(self) -> None:
        try:
            self.path.unlink()
        except OSError:
            pass


def check_health(path: Path | None = None, *, max_age_s: float = MAX_HEARTBEAT_AGE_S) -> tuple[bool, str]:
    """Return ``(ok, reason)`` for ``muse-discord healthcheck``."""
    target = path or health_file_path()
    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except OSError as exc:
        return False, f"health file unreadable: {exc}"
    except ValueError:
        return False, "health file malformed"

    updated_at = data.get("updated_at")
    if not isinstance(updated_at, (int, float)):
        return False, "missing heartbeat timestamp"
    age = time.time() - float(updated_at)
    if age > max_age_s:
        return False, f"event loop heartbeat stale ({age:.1f}s > {max_age_s:.0f}s)"

    if not data.get("discord_ready"):
        uptime = float(data.get("uptime_s") or 0)
        if uptime < 30:
            return True, "starting (awaiting Discord READY)"
        return False, "Discord Gateway not ready"

    muse_state = data.get("muse_state", "unknown")
    return True, f"ok (discord=ready, muse={muse_state})"
