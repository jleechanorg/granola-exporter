---
name: granola-exporter
description: Granola MCP → Google Docs + Gmail + Slack pipeline that runs hourly via launchd as `ai.hermes.schedule.granola-to-drive`. Use when you need to (a) verify or reload the granola export job, (b) troubleshoot why a meeting didn't get exported, (c) re-run the pipeline on demand, (d) extend the pipeline with new sinks (Notion, Linear, etc.), or (e) refresh the Granola OAuth access_token when it expires.
trigger:
  - /granola-export
  - granola export not running
  - granola meetings not exporting
  - granola oauth expired
  - granola-to-drive
  - re-run granola export
  - granola pipeline
---

# granola-exporter

Hourly launchd pipeline that pulls every Granola meeting the connected
account has access to, creates one Google Doc per meeting with the AI
summary + full transcript, then emails a report to
`jleechan@worldarchitect.ai` (default) and posts a summary to the
configured Slack channel.

Repo: https://github.com/jleechanorg/granola-exporter

## When to use

- Verifying the launchd job is running and on schedule.
- Re-running the pipeline on demand after a token refresh or new meetings.
- Adding new sinks (Notion, Linear, etc.).
- Diagnosing why a meeting wasn't exported.

## Files

| Path | Purpose |
|---|---|
| `scripts/granola-to-drive.py` | The actual pipeline. Standalone Python 3 stdlib. |
| `launchd/ai.hermes.schedule.granola-to-drive.plist` | LaunchAgent definition (hourly). |
| `~/.hermes/scripts/granola-to-drive.py` | Deployed copy, loaded by launchd. |
| `~/Library/LaunchAgents/ai.hermes.schedule.granola-to-drive.plist` | Installed plist (token-substituted). |
| `~/.hermes/state/granola-uploaded.json` | Idempotency ledger — already-exported meeting IDs. |
| `~/.hermes/logs/granola-to-drive.launchd.{out,err}.log` | launchd-captured stdout/stderr. |

## Operate

### Verify the job is loaded
```bash
launchctl print gui/$UID/ai.hermes.schedule.granola-to-drive | grep -E 'state|runs|last exit'
```
Healthy = `state = spawn scheduled`, `runs` increasing, `last exit code = 0`.

### Run on demand (foreground)
```bash
/Users/jleechan/.hermes/scripts/granola-to-drive.py --limit 25
```
`--limit` caps **new uploads per run**; already-exported meetings are
skipped via `~/.hermes/state/granola-uploaded.json`.

### Force-re-export a meeting
```bash
python3 -c "import json,pathlib;p=pathlib.Path('/Users/jleechan/.hermes/state/granola-uploaded.json');d=json.loads(p.read_text());d['uploaded'].pop('<meeting-id>',None);p.write_text(json.dumps(d,indent=2))"
/Users/jleechan/.hermes/scripts/granola-to-drive.py --limit 1
```

### Refresh Granola OAuth (token expires every 6h)
```bash
python3 - <<'PY'
import json, urllib.request as r
from datetime import datetime, timezone
d = json.load(open('/Users/jleechan/.mcporter/credentials.json'))
e = next(iter(d['entries'].values()))
body = json.dumps({
  'client_id': e['clientInfo']['client_id'],
  'grant_type': 'refresh_token',
  'refresh_token': e['tokens']['refresh_token'],
}).encode()
req = r.Request('https://mcp-auth.granola.ai/oauth2/token',
                data=body, headers={'Content-Type':'application/json'},
                method='POST')
new = json.loads(r.urlopen(req, timeout=30).read())
e['tokens']['access_token'] = new['access_token']
if new.get('refresh_token'):
    e['tokens']['refresh_token'] = new['refresh_token']
e['tokens']['expires_in'] = new.get('expires_in', 21600)
e['updatedAt'] = datetime.now(timezone.utc).isoformat().replace('+00:00','Z')
json.dump(d, open('/Users/jleechan/.mcporter/credentials.json','w'), indent=2)
PY
```
The script auto-refreshes on next run if the access_token is past
`expires_in`; manual refresh above is only needed if the refresh
itself fails (rotated refresh token).

## Pitfalls

- **`granola meetings` returning 0 doesn't mean the MCP is broken.**
  Granola's desktop app is at `/Users/jleechan/Library/Application Support/Granola/granola.db`
  but the OAuth account it talks to (jleechan@gmail.com) genuinely has 0
  meetings indexed. The pipeline sweeps 3 list windows + 11 semantic
  probes before declaring empty — that's the right answer, not a bug.
- **Gmail `jleechan@worldarchitect.ai` is NOT authenticated.** The
  Firebase service account at `/Users/jleechan/serviceAccountKey.json`
  (client_id `115856862775645064959`) has no Workspace domain-wide
  delegation, so `gog gmail` impersonation fails with `401
  unauthorized_client`. The pipeline sends via `jleechan@gmail.com` to
  `jleechan@worldarchitect.ai`. To send AS worldarchitect.ai an admin
  must run `gog auth add jleechan@worldarchitect.ai --services gmail`
  interactively OR enable DWD for that service-account client_id.
- **`launchctl kickstart -k` is blocked from inside the Hermes gateway.**
  Use `launchctl kickstart gui/$UID/<label>` (no `-k`) instead, or
  trigger via `cron`/separate shell.
- **The plist references `/Users/jleechan/.hermes/scripts/launchd-env-wrapper.sh`**
  to source `~/.bash_profile`/`~/.bashrc` and pull `SLACK_BOT_TOKEN` from
  there. If the wrapper changes or its source order breaks, Slack posts
  silently fail. Verify with `launchctl print gui/$UID/ai.hermes.schedule.granola-to-drive | grep SLACK`.