# muse-discord

A Hermes-inspired Discord Gateway bridge for **Meta Muse**, built directly on the official Python [`muse-gadget-sdk`](https://github.com/facebookincubator/muse-gadget-sdk) (`musegadget`) and `discord.py`.

## Key Features

- **Home Channel + Side Channels**:
  - **Home channel** (`home_channel_id`): Maps inline messages directly to **Muse's Main Chat** (`session_id = None`), sharing live history with your Muse mobile/web app and streaming proactive Muse updates (plus optional mirroring of messages sent from your phone/gadgets).
  - **Everything else** (threads, Forum posts, other guild channels, DMs): Automatically maps to isolated **Muse side chats** (`session_id = "dc-..."`) persisted in SQLite (`routing.db`), with `/new` and `/resume` session rotation.
- **Hermes-Style Thread & Forum Modes (Including Optional No-Threads)**:
  - `threading: auto_thread`: Top-level `@mention`s in text channels spawn a dedicated conversation thread (skipping DMs, existing threads, and quote-replies; deduplicating starter message echoes; and failing closed if thread permissions are missing).
  - `threading: none`: Inline replies with no threads—set globally (`defaults.threading: none`) or per-channel!
  - **Forum Channels (`discord.ForumChannel`)**: Forum posts inherit their parent Forum channel's rules & guidelines (`topic`), so setting a Forum channel ID to `trigger: free_response` makes Muse automatically answer every new Forum post and follow-up without needing `@mention`. Proactive sends to a Forum channel automatically create new Forum posts (with optional `forum_tags`).
- **Bidirectional Naming (Muse <-> Discord)**:
  - **Persona Name**: Automatically reads your Muse's name (`GET /api/gadget/me`) on connect and syncs the bot's Discord guild nickname.
  - **Muse -> Discord**: Exposes a safe `discord.rename_thread` gadget tool (and listens for stream title events) so Muse names/updates side-chat threads automatically while respecting manual user renames (`protect_manual_thread_names: true`).
  - **Discord -> Muse**: Listens to Discord `on_thread_update`, `on_guild_channel_update`, and `/rename`, immediately syncing your updated thread title to the Muse side chat (`discord_rename_sync: quiet_push` or `next_message`).
- **Per-Channel Rules & Reply Types**:
  - Configure any channel or Forum ID in `config.yaml` (hot-reloaded on save without reconnecting!) with `trigger` (`mention` | `free_response` | `ignore`), `threading` (`auto_thread` | `none`), `reply_type` (`text` | `voice` | `text_and_voice` using Muse TTS + native Discord voice notes), `reply_to_mode` (`first` | `all` | `off`), `streaming`, `reactions` (`👀` -> `✅`/`❌`), `history_backfill`, and `prompt_prefix`.
- **Hardened by Design**:
  - Subclasses `musegadget.service.Service` with custom safe commands only (`discord.rename_thread`, `discord.send_file`, `discord.get_channel_context`, `device.health`) — **never** exposing host `system.run`, `file.read`, or `file.write`.
  - Runs on Raspberry Pi (`linux/arm64`) as non-root `1000:1000` with `read_only: true` rootfs, zero listening ports, and native `/run/secrets/*` support.

## Slash Commands

| Command | Description |
|---|---|
| `/status` | Display Muse connection status, `muse_name`, BLE name, active `session_id`, and channel rules |
| `/new` | Rotate the current side channel or thread to a fresh Muse side-chat `session_id` |
| `/resume` | Autocomplete & switch back to an earlier Muse side-chat `session_id` in the same room |
| `/thread <name> [message]` | Spawn a named Discord thread backed by a new Muse side chat |
| `/rename <title>` | Rename the current thread/post and sync the title to Muse |
| `/rules` | Inspect the resolved `ChannelRule` JSON for the current channel/thread/forum |

## Quick Start (Local Development)

```bash
uv venv
uv pip install -e ".[dev]"
pytest
```

Copy [`config.example.yaml`](./config.example.yaml) to `./data/config.yaml`, set `DISCORD_TOKEN` and `MUSEGADGET_SDK_TOKEN`, pair once (`muse-discord pair`), and run:

```bash
MUSE_DISCORD_STATE_DIR=./data muse-discord run
```

## Raspberry Pi & Container Deployment

See [`docs/RASPBERRY_PI.md`](./docs/RASPBERRY_PI.md) and [`compose.yaml`](./compose.yaml) for hardened `linux/arm64` container setup and one-time BLE pairing instructions.
