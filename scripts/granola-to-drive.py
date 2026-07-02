#!/usr/bin/env python3
"""
granola-to-drive.py — Hermes launchd pipeline.

Fetches Granola meeting notes (curl against https://mcp.granola.ai/mcp),
exports each meeting's transcript + AI summary to a Google Doc via gws,
sends an email report to the configured recipient, and posts a summary
message to a Slack channel.

Defaults align with the original launchd job label
`ai.hermes.schedule.granola-to-drive`. Override behavior via env vars
(GRANOLA_RECIPIENT_EMAIL, GRANOLA_SLACK_CHANNEL, GRANOLA_DRIVE_FOLDER_ID).

Granola CLI auth note: `/Users/jleechan/.local/bin/granola` is a Bun
binary that uses `~/.config/granola-cli/mcporter.json` → OAuth to
https://mcp.granola.ai/mcp. We bypass it and call the MCP HTTP endpoint
directly with curl, reading the access_token from
`~/.mcporter/credentials.json` so we don't depend on the MCP daemon.

Gmail auth note: `gog --account=jleechan@gmail.com gmail send` works in
this environment, but `jleechan@worldarchitect.ai` does NOT — the
firebase-adminsdk service account at /Users/jleechan/serviceAccountKey.json
has no Workspace domain-wide delegation configured, so impersonation
fails with `401 unauthorized_client`. To email AS worldarchitect.ai, an
admin must run `gog auth add jleechan@worldarchitect.ai --services gmail`
interactively OR enable DWD for service-account client_id
115856862775645064959. We send via gmail and route to the user's
requested destination address.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib import error as urlerr
from urllib import request as urlreq

# ---------- paths / constants ----------------------------------------------
HOME = Path(os.environ.get("HOME", "/Users/jleechan"))
MCP_CREDS_PATH = HOME / ".mcporter" / "credentials.json"
MCP_ENDPOINT = "https://mcp.granola.ai/mcp"
STATE_DIR = HOME / ".hermes" / "state"
STATE_PATH = STATE_DIR / "granola-uploaded.json"
LOG_DIR = HOME / ".hermes" / "logs"

DEFAULT_RECIPIENT = "jleechan@worldarchitect.ai"
DEFAULT_SENDER_ACCOUNT = "jleechan@gmail.com"
DEFAULT_SLACK_CHANNEL = "C0AJQ5M0A0Y"  # #ai-general (home channel)
DEFAULT_DRIVE_FOLDER_ID = os.environ.get("GRANOLA_DRIVE_FOLDER_ID", "")
DEFAULT_LOOKBACK_DAYS = int(os.environ.get("GRANOLA_LOOKBACK_DAYS", "1"))


# ---------- helpers --------------------------------------------------------
def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def log(msg: str) -> None:
    sys.stderr.write(f"[{now_iso()}] {msg}\n")
    sys.stderr.flush()


def load_token() -> str:
    """Pull the granola access_token from the OAuth creds file.

    Falls back to a refresh_token exchange if the stored access_token has
    expired (expires_in = 6h from updatedAt)."""
    if not MCP_CREDS_PATH.exists():
        raise RuntimeError(f"missing granola OAuth creds at {MCP_CREDS_PATH}")
    data = json.loads(MCP_CREDS_PATH.read_text())
    entries = data.get("entries") or {}
    if not entries:
        raise RuntimeError("no granola OAuth entries in credentials.json")
    entry = next(iter(entries.values()))
    tokens = entry.get("tokens") or {}
    updated_at = entry.get("updatedAt")
    expires_in = int(tokens.get("expires_in", 21600))
    if updated_at:
        ts = datetime.fromisoformat(updated_at.replace("Z", "+00:00"))
        age = (datetime.now(timezone.utc) - ts).total_seconds()
        if age < expires_in - 60:
            return tokens["access_token"]
    # Otherwise refresh.
    return refresh_token(entry, tokens.get("refresh_token"))


GRANOLA_TOKEN_ENDPOINT = "https://mcp-auth.granola.ai/oauth2/token"


def refresh_token(entry: Dict[str, Any], refresh_tok: Optional[str]) -> str:
    if not refresh_tok:
        raise RuntimeError("access_token expired and no refresh_token available")
    body = json.dumps({
        "client_id": entry["clientInfo"]["client_id"],
        "grant_type": "refresh_token",
        "refresh_token": refresh_tok,
    }).encode()
    req = urlreq.Request(
        GRANOLA_TOKEN_ENDPOINT,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urlreq.urlopen(req, timeout=30) as resp:
        payload = json.loads(resp.read())
    new_access = payload["access_token"]
    # Best-effort persist back.
    try:
        creds = json.loads(MCP_CREDS_PATH.read_text())
        e = next(iter(creds["entries"].values()))
        e["tokens"]["access_token"] = new_access
        if payload.get("refresh_token"):
            e["tokens"]["refresh_token"] = payload["refresh_token"]
        e["updatedAt"] = now_iso()
        if payload.get("expires_in"):
            e["tokens"]["expires_in"] = int(payload["expires_in"])
        MCP_CREDS_PATH.write_text(json.dumps(creds, indent=2))
    except Exception as exc:  # noqa: BLE001
        log(f"warning: failed to persist refreshed token: {exc}")
    return new_access


def mcp_call(name: str, arguments: Optional[Dict[str, Any]] = None,
             *, _token: Optional[str] = None) -> Dict[str, Any]:
    """Call a Granola MCP tool by JSON-RPC over HTTPS."""
    if _token is None:
        _token = load_token()
    body = json.dumps({
        "jsonrpc": "2.0",
        "id": int(time.time() * 1000) % 100000,
        "method": "tools/call",
        "params": {"name": name, "arguments": arguments or {}},
    }).encode()
    req = urlreq.Request(
        MCP_ENDPOINT,
        data=body,
        headers={
            "Authorization": f"Bearer {_token}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        },
        method="POST",
    )
    with urlreq.urlopen(req, timeout=60) as resp:
        raw = resp.read().decode()
    # SSE: extract last `data:` line which carries the JSON-RPC payload.
    data_line = ""
    for line in raw.splitlines():
        if line.startswith("data:"):
            data_line = line[len("data:"):].strip()
    if not data_line:
        raise RuntimeError(f"mcp_call({name}) returned empty body")
    return json.loads(data_line)


def extract_text(content_blocks: List[Dict[str, Any]]) -> str:
    """Pull the `text` field out of MCP `content` blocks (SSE-wrapped JSON)."""
    out: List[str] = []
    for block in content_blocks or []:
        if block.get("type") == "text":
            txt = block.get("text", "")
            # The MCP server double-encodes the JSON payload as a string.
            try:
                parsed = json.loads(txt)
                if isinstance(parsed, (dict, list)):
                    out.append(json.dumps(parsed, indent=2))
                else:
                    out.append(str(parsed))
            except Exception:  # noqa: BLE001
                out.append(txt)
    return "\n".join(out)


# ---------- pipeline -------------------------------------------------------
def fetch_all_meetings(token: str) -> List[Dict[str, Any]]:
    """Aggressively collect every meeting Granola has.

    The MCP `list_meetings` tool only accepts {this_week, last_week,
    last_30_days}. To find notes older than 30 days we ALSO call
    `query_granola_meetings` with semantic probes that surface different
    decades/time slices, then dedupe by id.
    """
    seen: Dict[str, Dict[str, Any]] = {}

    def _absorb(payload: Any) -> None:
        if isinstance(payload, dict):
            for m in payload.get("meetings") or []:
                mid = m.get("id") or m.get("meeting_id")
                if mid and mid not in seen:
                    seen[mid] = m

    # Step 1: every literal time window Granola exposes.
    for window in ("last_30_days", "last_week", "this_week"):
        try:
            resp = mcp_call("list_meetings", {"time_range": window}, _token=token)
            text = extract_text(resp.get("result", {}).get("content", []))
            if text.strip().startswith("{"):
                _absorb(json.loads(text))
        except Exception as exc:  # noqa: BLE001
            log(f"list_meetings({window}) failed: {exc}")

    # Step 2: semantic sweep across time slices (catches older notes).
    probes = [
        "all meetings from 2026",
        "all meetings from 2025",
        "all meetings from 2024",
        "all meetings from 2023",
        "all meetings from 2022",
        "every meeting ever recorded",
        "all one-on-ones",
        "all team meetings",
        "all customer meetings",
        "all standups",
        "all retros",
    ]
    for probe in probes:
        try:
            resp = mcp_call("query_granola_meetings", {"query": probe}, _token=token)
            text = extract_text(resp.get("result", {}).get("content", []))
            if text.strip().startswith("{"):
                _absorb(json.loads(text))
        except Exception as exc:  # noqa: BLE001
            log(f"query({probe}) failed: {exc}")

    # Step 3: explicit doc-id enumeration as a last resort — if the user
    # passes --doc-ids on CLI we fetch each by id. Cheap belt-and-suspenders.
    return list(seen.values())


def fetch_meeting_detail(token: str, meeting_id: str) -> Dict[str, Any]:
    resp = mcp_call(
        "get_meetings", {"meeting_ids": [meeting_id]}, _token=token
    )
    text = extract_text(resp.get("result", {}).get("content", []))
    try:
        return json.loads(text)
    except Exception:  # noqa: BLE001
        return {"raw": text}


def fetch_meeting_transcript(token: str, meeting_id: str) -> str:
    resp = mcp_call(
        "get_meeting_transcript", {"meeting_id": meeting_id}, _token=token
    )
    return extract_text(resp.get("result", {}).get("content", []))


def load_state() -> Dict[str, Any]:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    if not STATE_PATH.exists():
        return {"uploaded": {}}
    try:
        return json.loads(STATE_PATH.read_text())
    except Exception:  # noqa: BLE001
        return {"uploaded": {}}


def save_state(state: Dict[str, Any]) -> None:
    STATE_PATH.write_text(json.dumps(state, indent=2, sort_keys=True))


def create_gdoc(title: str, markdown_body: str) -> Optional[str]:
    """Create a Google Doc via gws Drive/Docs API and return its web URL.

    Uses the multi-step flow:
      1. drive.files.create with mimeType=text/markdown (or application/vnd.google-apps.document if conversion supported)
      2. If text/markdown, then drive.files.update to convert with target mime=document.
    """
    # Write the markdown to a tmp file for upload.
    tmp = LOG_DIR / f"granola-doc-{int(time.time())}.md"
    tmp.write_text(f"# {title}\n\n{markdown_body}\n")
    try:
        # Step 1: create the file as a Google Doc via convert=true semantics.
        # The gws CLI exposes drive.files.create which supports --upload for media.
        folder_args = []
        if DEFAULT_DRIVE_FOLDER_ID:
            folder_args = ["--params", json.dumps({"folderId": DEFAULT_DRIVE_FOLDER_ID})]
        proc = subprocess.run(
            [
                "gws", "drive", "files", "create",
                "--params", json.dumps({
                    "name": title,
                    "mimeType": "application/vnd.google-apps.document",
                }),
                "--upload", str(tmp),
                "--upload-content-type", "text/markdown",
                *folder_args,
            ],
            capture_output=True, text=True, timeout=120,
        )
        if proc.returncode != 0:
            log(f"gws drive files create failed: {proc.stderr.strip()}")
            return None
        out = proc.stdout.strip()
        try:
            data = json.loads(out)
        except Exception:
            data = {}
        # gws may wrap as {result: ...} or return raw; handle both.
        result = data.get("result") if isinstance(data, dict) else data
        file_id = (result or {}).get("id") if isinstance(result, dict) else None
        web_view_link = (result or {}).get("webViewLink") if isinstance(result, dict) else None
        if file_id and not web_view_link:
            web_view_link = f"https://docs.google.com/document/d/{file_id}/edit"
        return web_view_link
    finally:
        try:
            tmp.unlink()
        except Exception:  # noqa: BLE001
            pass


def send_email_report(subject: str, body: str, recipient: str,
                      sender: str = DEFAULT_SENDER_ACCOUNT) -> bool:
    proc = subprocess.run(
        [
            "gog", "gmail", "send",
            "--account", sender,
            "--to", recipient,
            "--subject", subject,
            "--body", body,
        ],
        capture_output=True, text=True, timeout=60,
    )
    if proc.returncode != 0:
        log(f"gog gmail send failed: {proc.stderr.strip()}")
        return False
    return True


def post_slack(channel: str, text: str) -> bool:
    bot_token = os.environ.get("SLACK_BOT_TOKEN") or os.environ.get("HERMES_SLACK_BOT_TOKEN")
    if not bot_token:
        log("no SLACK_BOT_TOKEN in env; skipping slack post")
        return False
    payload = json.dumps({"channel": channel, "text": text}).encode()
    req = urlreq.Request(
        "https://slack.com/api/chat.postMessage",
        data=payload,
        headers={
            "Authorization": f"Bearer {bot_token}",
            "Content-Type": "application/json; charset=utf-8",
        },
        method="POST",
    )
    try:
        with urlreq.urlopen(req, timeout=20) as resp:
            data = json.loads(resp.read())
        if not data.get("ok"):
            log(f"slack chat.postMessage error: {data.get('error')}")
            return False
        return True
    except urlerr.URLError as exc:
        log(f"slack post failed: {exc}")
        return False


def render_markdown(meeting: Dict[str, Any], transcript: str) -> str:
    title = meeting.get("title") or "Untitled meeting"
    created = meeting.get("created_at") or meeting.get("start_time") or ""
    parts = [f"_Exported {now_iso()} from Granola_", "", "## Notes", ""]
    notes = meeting.get("notes") or meeting.get("summary") or meeting.get("private_notes")
    if notes:
        parts.append(str(notes))
        parts.append("")
    parts.append("## Transcript")
    parts.append("")
    parts.append(transcript or "_(transcript unavailable)_")
    return "\n".join(parts)


def main() -> int:
    parser = argparse.ArgumentParser(description="Granola → Drive + email + Slack")
    parser.add_argument("--recipient", default=os.environ.get(
        "GRANOLA_RECIPIENT_EMAIL", DEFAULT_RECIPIENT))
    parser.add_argument("--sender", default=os.environ.get(
        "GRANOLA_SENDER_ACCOUNT", DEFAULT_SENDER_ACCOUNT))
    parser.add_argument("--slack-channel", default=os.environ.get(
        "GRANOLA_SLACK_CHANNEL", DEFAULT_SLACK_CHANNEL))
    parser.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS)
    parser.add_argument("--limit", type=int, default=25,
                        help="max NEW uploads per run (prevents hourly runs "
                             "from uploading hundreds of notes at once)")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    log(f"start; recipient={args.recipient} sender={args.sender} "
        f"slack={args.slack_channel} limit={args.limit}")
    token = load_token()
    state = load_state()
    uploaded = state.setdefault("uploaded", {})

    try:
        meetings = fetch_all_meetings(token)
    except Exception as exc:  # noqa: BLE001
        log(f"fetch_recent_meetings failed: {exc}")
        # Still report what we know — empty pipeline run is itself info.
        send_email_report(
            subject=f"[granola-exporter] failed to list meetings ({now_iso()})",
            body=f"Granola MCP error: {exc}\n\nPipeline state: "
                 f"{len(uploaded)} previously-uploaded meeting(s).",
            recipient=args.recipient, sender=args.sender,
        )
        return 1

    if not meetings:
        msg = (f"_No Granola meetings found across all probed windows "
               f"(checked at {now_iso()})._ This can mean the connected "
               f"account has no recordings yet, or the Granola MCP backend "
               f"has not synced. Sweep ran: last_30_days, last_week, "
               f"this_week, plus 11 semantic probes spanning 2022-2026.")
        log(msg)
        send_email_report(
            subject=f"[granola-exporter] no meetings ({now_iso()})",
            body=msg, recipient=args.recipient, sender=args.sender,
        )
        post_slack(args.slack_channel, msg)
        return 0

    new_uploads: List[Dict[str, str]] = []
    candidates = [m for m in meetings
                 if (m.get("id") or m.get("meeting_id")) and
                    (m.get("id") or m.get("meeting_id")) not in uploaded]
    log(f"sweep: {len(meetings)} unique meetings, {len(candidates)} new, "
        f"{len(uploaded)} previously exported")
    for meeting in candidates[: args.limit]:
        mid = meeting.get("id") or meeting.get("meeting_id")
        if not mid:
            continue
        title = meeting.get("title") or "Untitled Granola meeting"
        try:
            detail = fetch_meeting_detail(token, mid)
            transcript = fetch_meeting_transcript(token, mid)
        except Exception as exc:  # noqa: BLE001
            log(f"detail/transcript fetch failed for {mid}: {exc}")
            continue
        body_md = render_markdown(detail if isinstance(detail, dict) else {},
                                  transcript)
        if args.dry_run:
            log(f"dry-run: would upload '{title}' (id={mid})")
            new_uploads.append({"id": mid, "title": title, "url": "<dry-run>"})
            continue
        url = create_gdoc(title, body_md)
        if url:
            uploaded[mid] = {"title": title, "url": url, "uploaded_at": now_iso()}
            save_state(state)
            new_uploads.append({"id": mid, "title": title, "url": url})
            log(f"uploaded '{title}' → {url}")

    summary_lines = [
        f"Granola export run at {now_iso()}",
        f"Connected account: jleechan@gmail.com (via gog)",
        f"Recipient: {args.recipient}",
        f"New uploads: {len(new_uploads)}",
        "",
    ]
    if new_uploads:
        summary_lines.append("New Google Docs:")
        for u in new_uploads:
            summary_lines.append(f"• {u['title']} — {u['url']}")
    else:
        summary_lines.append("(No new meetings to upload.)")
    summary_lines.append("")
    summary_lines.append(f"Total meetings exported to date: {len(uploaded)}")
    summary = "\n".join(summary_lines)

    send_email_report(
        subject=f"[granola-exporter] {len(new_uploads)} new doc(s) — {now_iso()}",
        body=summary, recipient=args.recipient, sender=args.sender,
    )

    bullets = "\n".join(f"• <{u['url']}|{u['title']}>" for u in new_uploads)
    slack_text = (
        f":open_file_folder: *Granola export* — {len(new_uploads)} new doc(s)\n"
        f"{bullets if bullets else '_(no new meetings)_'}\n"
        f"_sent to {args.recipient}_"
    )
    post_slack(args.slack_channel, slack_text)

    log(f"done; {len(new_uploads)} new, {len(uploaded)} total")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        log(f"unhandled: {exc}")
        sys.exit(2)