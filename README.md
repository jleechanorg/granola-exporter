# granola-exporter

Hourly launchd pipeline that exports **every** Granola meeting on the
connected account to Google Docs, emails a report to
`jleechan@worldarchitect.ai`, and posts a summary to Slack
(`#ai-general`).

Repo: https://github.com/jleechanorg/granola-exporter

## What it does

1. Sweeps Granola via MCP `https://mcp.granola.ai/mcp` using OAuth
   creds from `~/.mcporter/credentials.json`.
2. Lists every meeting Granola exposes across:
   - `list_meetings` × 3 windows (`last_30_days`, `last_week`, `this_week`)
   - `query_granola_meetings` × 11 semantic probes (per-year 2022-2026,
     one-on-ones, team meetings, customer meetings, standups, retros)
3. Creates one Google Doc per **new** meeting via
   `gws drive files create` (skipping already-uploaded IDs via the
   idempotency ledger at `~/.hermes/state/granola-uploaded.json`).
4. Sends an email report via `gog gmail send` to
   `jleechan@worldarchitect.ai` (sender `jleechan@gmail.com`).
5. Posts a summary message to the Slack channel `C0AJQ5M0A0Y`.

## Schedule

Runs every hour via launchd:

```bash
launchctl print gui/$UID/ai.hermes.schedule.granola-to-drive
```

Healthy state:
```
state = spawn scheduled
runs = N
last exit code = 0
```

## Quickstart

```bash
# Install
cp scripts/granola-to-drive.py /Users/jleechan/.hermes/scripts/
cp launchd/ai.hermes.schedule.granola-to-drive.plist /Users/jleechan/Library/LaunchAgents/

# Inject your Slack bot token into the plist
python3 -c "import os,pathlib;p=pathlib.Path('$HOME/Library/LaunchAgents/ai.hermes.schedule.granola-to-drive.plist');p.write_text(p.read_text().replace('REPLACE_AT_INSTALL', os.environ['SLACK_BOT_TOKEN']))"

# Load
launchctl bootstrap gui/$UID ~/Library/LaunchAgents/ai.hermes.schedule.granola-to-drive.plist

# Kickstart a run
launchctl kickstart gui/$UID/ai.hermes.schedule.granola-to-drive
```

## Configuration

All knobs are environment variables, settable in the plist or overridden
at invocation time:

| Var | Default | Purpose |
|---|---|---|
| `GRANOLA_RECIPIENT_EMAIL` | `jleechan@worldarchitect.ai` | Email recipient. |
| `GRANOLA_SENDER_ACCOUNT` | `jleechan@gmail.com` | Gmail account to send from. |
| `GRANOLA_SLACK_CHANNEL` | `C0AJQ5M0A0Y` | Slack channel for summaries. |
| `GRANOLA_DRIVE_FOLDER_ID` | _(root)_ | Optional Drive folder for new docs. |
| `GRANOLA_LOOKBACK_DAYS` | `1` | Reserved; pipeline sweeps all-time. |

CLI flags:
- `--limit N` — cap on **new** uploads per run (default 25).
- `--dry-run` — log intent without writing.

## Known limitations

- **Workspace `jleechan@worldarchitect.ai` is not authenticated for Gmail.**
  Email goes through `jleechan@gmail.com`. To switch senders, run
  `gog auth add jleechan@worldarchitect.ai --services gmail` interactively,
  or enable Workspace DWD for service-account `client_id 115856862775645064959`.
- **Granola has 0 meetings on this account as of 2026-07-02.** The pipeline
  works correctly — it just has nothing to export yet. Once Granola syncs
  recordings (or you connect a different OAuth account), it will pick them
  up on the next hourly tick.
- **OAuth access_token expires every 6h.** The script auto-refreshes
  against `https://mcp-auth.granola.ai/oauth2/token` (not Google).
  If the refresh_token itself rotates, re-auth via `granola auth`.

## Files

| Path | Purpose |
|---|---|
| `scripts/granola-to-drive.py` | Pipeline source. Python 3 stdlib only. |
| `launchd/ai.hermes.schedule.granola-to-drive.plist` | LaunchAgent (hourly). |
| `SKILL.md` | Operational runbook for `/granola-export` slash command. |

See `SKILL.md` for the diagnose/refresh/runbook.