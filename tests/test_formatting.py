from __future__ import annotations

from muse_discord.formatting import (
    chunk_markdown,
    convert_tables_to_bullets,
    derive_thread_title,
    ensure_closed_code_fences,
    extract_muse_widgets,
    format_for_discord,
    truncate_utf16,
    utf16_len,
)


def test_table_conversion_skips_code_fences() -> None:
    md = (
        "Here is a summary:\n\n"
        "| Service | Status | Port |\n"
        "| --- | --- | --- |\n"
        "| Caddy | Running | 443 |\n"
        "| Muse | Paired | N/A |\n\n"
        "```markdown\n"
        "| Raw | Table |\n"
        "| --- | --- |\n"
        "| Keep | Intact |\n"
        "```"
    )
    out = convert_tables_to_bullets(md)
    assert "**Caddy**" in out
    assert "• Status: Running" in out
    assert "• Port: 443" in out
    assert "| Raw | Table |" in out


def test_hatch_widget_stripping_and_extraction() -> None:
    raw = "Pick a deployment target:\n[[hatch_widget:opt_123]]\nLet me know!"
    cleaned = format_for_discord(raw)
    assert "hatch_widget" not in cleaned
    assert "Pick a deployment target:" in cleaned

    widgets = extract_muse_widgets(
        {
            "widgets": [
                {
                    "kind": "option",
                    "widget_id": "opt_123",
                    "title": "Target",
                    "data": {"options": ["Raspberry Pi", {"label": "Staging VM"}]},
                    "state": {"version": 2},
                }
            ]
        }
    )
    assert len(widgets) == 1
    assert widgets[0].widget_id == "opt_123"
    assert widgets[0].options == ("Raspberry Pi", "Staging VM")
    assert widgets[0].version == 2


def test_chunk_markdown_heals_code_fences() -> None:
    code_lines = "\n".join(f"print('line {i:04d}')" for i in range(150))
    doc = f"Intro paragraph.\n```python\n{code_lines}\n```\nDone!"
    chunks = chunk_markdown(doc, max_len=600)
    assert len(chunks) > 3
    for idx, ch in enumerate(chunks, 1):
        assert len(ch) <= 600
        assert ch.endswith(f"({idx}/{len(chunks)})")
        # Every chunk must have balanced triple backticks!
        body_without_counter = ch.rsplit(" (", 1)[0]
        assert body_without_counter.count("```") % 2 == 0


def test_ensure_closed_code_fences_mid_stream() -> None:
    partial = "Streaming code:\n```rust\nfn main() {"
    closed = ensure_closed_code_fences(partial)
    assert closed.endswith("\n```")


def test_utf16_truncation_and_thread_title_derivation() -> None:
    # Astral emoji '🚀' uses 2 UTF-16 code units
    rocket_spam = "🚀" * 50
    assert utf16_len(rocket_spam) == 100
    truncated = truncate_utf16(rocket_spam, max_units=20)
    assert utf16_len(truncated) <= 20

    title = derive_thread_title("<@123456789>   # Fix Home Assistant MQTT bridge\nDetails here")
    assert title == "Fix Home Assistant MQTT bridge"
