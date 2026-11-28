"""Discord Markdown formatting, GFM table conversion, widget stripping, and chunking."""

from __future__ import annotations

import re
from dataclasses import dataclass

MAX_DISCORD_MESSAGE_LEN = 2000
MAX_SPLIT_MESSAGES = 8
INDICATOR_RESERVE = 14  # Space for " (1/8)" + closing "\n```"

_MENTION_RE = re.compile(r"<(?:@!?|@&|#)\d+>")
_FENCE_OPEN_RE = re.compile(r"^(\s*)(`{3,}|~{3,})([^\n`~]*)$")
_TABLE_SEP_RE = re.compile(r"^\s*\|?(?:\s*:?-{2,}:?\s*\|)+\s*:?-{2,}:?\s*\|?\s*$")
_HATCH_WIDGET_RE = re.compile(r"\[\[hatch_widget:[^\]]*\]\]")


@dataclass(frozen=True)
class MuseOptionWidget:
    """Interactive multiple-choice widget sent by Muse."""

    widget_id: str
    title: str
    options: tuple[str, ...]
    version: int = 0


def extract_muse_widgets(payload: dict) -> list[MuseOptionWidget]:
    """Parse ``payload['widgets']`` from a ``message.assistant`` or ``delta.message_done`` event."""
    raw_widgets = payload.get("widgets")
    if not isinstance(raw_widgets, list):
        return []
    out: list[MuseOptionWidget] = []
    for item in raw_widgets:
        if not isinstance(item, dict) or item.get("kind") != "option":
            continue
        wid = item.get("widget_id") or item.get("id")
        if not isinstance(wid, str) or not wid:
            continue
        title = str(item.get("title") or "Choose an option").strip()
        data = item.get("data") if isinstance(item.get("data"), dict) else {}
        raw_opts = data.get("options") if isinstance(data.get("options"), list) else []
        opts: list[str] = []
        for opt in raw_opts:
            if isinstance(opt, str) and opt.strip():
                opts.append(opt.strip())
            elif isinstance(opt, dict):
                label = opt.get("label") or opt.get("text") or opt.get("value")
                if isinstance(label, str) and label.strip():
                    opts.append(label.strip())
        state = item.get("state") if isinstance(item.get("state"), dict) else {}
        version = state.get("version") if isinstance(state.get("version"), int) else 0
        if opts:
            out.append(MuseOptionWidget(wid, title[:100], tuple(opts[:25]), version))
    return out


def clean_muse_text(text: str) -> str:
    """Strip inline ``[[hatch_widget:...]]`` markers and normalize whitespace."""
    cleaned = _HATCH_WIDGET_RE.sub("", text)
    return re.sub(r"\n{3,}", "\n\n", cleaned).strip()


def convert_tables_to_bullets(text: str) -> str:
    """Convert GFM pipe tables (unsupported by Discord) into bulleted lists outside code fences."""
    lines = text.splitlines()
    out: list[str] = []
    in_fence: str | None = None
    i = 0

    while i < len(lines):
        line = lines[i]
        m = _FENCE_OPEN_RE.match(line)
        if m:
            marker = m.group(2)[0] * len(m.group(2))
            if in_fence is None:
                in_fence = marker
            elif line.strip().startswith(in_fence) and not m.group(3).strip():
                in_fence = None
            out.append(line)
            i += 1
            continue

        if (
            in_fence is None
            and "|" in line
            and i + 1 < len(lines)
            and _TABLE_SEP_RE.match(lines[i + 1])
        ):
            headers = _split_table_row(line)
            i += 2
            rows: list[list[str]] = []
            while i < len(lines) and "|" in lines[i] and lines[i].strip():
                if _FENCE_OPEN_RE.match(lines[i]):
                    break
                rows.append(_split_table_row(lines[i]))
                i += 1
            if headers and rows:
                out.extend(_render_table_bullets(headers, rows))
                continue

        out.append(line)
        i += 1

    return "\n".join(out)


def _split_table_row(line: str) -> list[str]:
    stripped = line.strip()
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|"):
        stripped = stripped[:-1]
    return [cell.strip() for cell in stripped.split("|")]


def _render_table_bullets(headers: list[str], rows: list[list[str]]) -> list[str]:
    rendered: list[str] = []
    for row in rows:
        if not any(row):
            continue
        lead = row[0] if row else ""
        if lead:
            rendered.append(f"**{lead}**")
        for idx in range(1, min(len(headers), len(row))):
            val = row[idx]
            if val:
                rendered.append(f"• {headers[idx]}: {val}")
    return rendered


def format_for_discord(text: str) -> str:
    """Clean Muse markers and adapt Markdown tables for Discord display."""
    return convert_tables_to_bullets(clean_muse_text(text))


def ensure_closed_code_fences(text: str) -> str:
    """Close an open triple-backtick/tilde block for live streaming previews."""
    open_fence: str | None = None
    for line in text.splitlines():
        m = _FENCE_OPEN_RE.match(line)
        if not m:
            continue
        marker = m.group(2)
        if open_fence is None:
            open_fence = marker
        elif marker[0] == open_fence[0] and len(marker) >= len(open_fence) and not m.group(3).strip():
            open_fence = None
    if open_fence is not None:
        return f"{text}\n{open_fence}"
    return text


def chunk_markdown(
    text: str,
    *,
    max_len: int = MAX_DISCORD_MESSAGE_LEN,
    number_chunks: bool = True,
) -> list[str]:
    """Split Markdown into ``<= max_len`` chunks while healing open code fences."""
    if not text:
        return []
    if len(text) <= max_len:
        return [text]

    budget = max_len - (INDICATOR_RESERVE if number_chunks else 6)
    remaining = text
    raw_chunks: list[str] = []
    reopen_prefix = ""

    while remaining:
        candidate_text = reopen_prefix + remaining
        if len(candidate_text) <= max_len - (10 if number_chunks else 0):
            raw_chunks.append(candidate_text)
            break

        avail = max(64, budget - len(reopen_prefix))
        window = remaining[:avail]
        split_at = _choose_split_point(window)
        piece = reopen_prefix + remaining[:split_at]
        remaining = remaining[split_at:].lstrip("\n")

        open_marker, open_lang = _active_fence_state(piece)
        if open_marker is not None:
            piece = f"{piece}\n{open_marker}"
            reopen_prefix = f"{open_marker}{open_lang}\n"
        else:
            reopen_prefix = ""

        raw_chunks.append(piece)

    if number_chunks and len(raw_chunks) > 1:
        total = len(raw_chunks)
        return [f"{chunk} ({idx}/{total})" for idx, chunk in enumerate(raw_chunks, 1)]
    return raw_chunks


def _choose_split_point(window: str) -> int:
    half = len(window) // 2
    nl = window.rfind("\n")
    if nl >= half:
        cut = nl
    else:
        sp = window.rfind(" ")
        cut = sp if sp >= half else len(window)

    # Avoid cutting inside an unclosed [label](url) markdown link
    last_open = window.rfind("[", 0, cut)
    if last_open != -1 and "]" not in window[last_open:cut]:
        if last_open >= half // 2:
            cut = last_open
    return max(1, cut)


def _active_fence_state(text: str) -> tuple[str | None, str]:
    open_marker: str | None = None
    open_lang = ""
    for line in text.splitlines():
        m = _FENCE_OPEN_RE.match(line)
        if not m:
            continue
        marker = m.group(2)
        info = m.group(3).strip()
        if open_marker is None:
            open_marker = marker
            open_lang = info
        elif marker[0] == open_marker[0] and len(marker) >= len(open_marker) and not info:
            open_marker = None
            open_lang = ""
    return open_marker, open_lang


def utf16_len(text: str) -> int:
    """Discord measures thread & component titles in UTF-16 code units."""
    return len(text.encode("utf-16-le")) // 2


def truncate_utf16(text: str, max_units: int = 80) -> str:
    cleaned = " ".join(text.split()).strip()
    if utf16_len(cleaned) <= max_units:
        return cleaned
    ellipsis = "…"
    target = max(1, max_units - 1)
    acc: list[str] = []
    units = 0
    for ch in cleaned:
        ch_units = 2 if ord(ch) > 0xFFFF else 1
        if units + ch_units > target:
            break
        acc.append(ch)
        units += ch_units
    return "".join(acc).rstrip() + ellipsis


def derive_thread_title(raw_text: str, *, fallback: str = "Side Chat", max_units: int = 80) -> str:
    """Derive a clean initial Discord thread or forum post title from message text."""
    stripped = _MENTION_RE.sub("", raw_text or "")
    first_line = ""
    for line in stripped.splitlines():
        candidate = line.lstrip("#>-* ").strip()
        if candidate:
            first_line = candidate
            break
    if not first_line:
        return fallback
    return truncate_utf16(first_line, max_units=max_units)


def sanitize_display_name(name: str) -> str:
    """Prevent prompt-injection delimiter spoofing in backfilled channel history."""
    cleaned = re.sub(r"[\[\]|\r\n\t]+", " ", name or "User")
    return " ".join(cleaned.split())[:64] or "User"
