#!/usr/bin/env python3
"""
granola-to-drive.py — Hermes launchd pipeline (email-only).

Fetches Granola meeting notes (HTTPS against https://mcp.granola.ai/mcp),
and emails AI notes for any newly-exported meetings to the configured
recipient. Silent (exit 0) when there is nothing new to send.

Defaults align with the original launchd job label
`ai.hermes.schedule.granola-to-drive`. Override behavior via env vars
(GRANOLA_RECIPIENT_EMAIL, GRANOLA_SENDER_ACCOUNT, GRANOLA_LOOKBACK_DAYS).

Granola CLI auth note: `/Users/jleechan/.local/bin/granola` is a Bun
binary that uses `~/.config/granola-cli/mcporter.json` → OAuth to
https://mcp.granola.ai/mcp. We bypass it and call the MCP HTTP endpoint
directly with urllib, reading the access_token from
`~/.mcporter/credentials.json` so we don't depend on the MCP daemon.

Granola account note: the connected Granola workspace is whichever Google
account the user authorized in `granola auth` / the local browser OAuth
flow. The user requested `jleechan@worldarchitect.ai`. If the stored
token resolves to a different account (e.g. jleechan@gmail.com), re-run
`granola auth` once interactively and the browser will open
worldarchitect.ai OAuth.

Gmail auth note: `gog --account=jleechan@gmail.com gmail send` works in
this environment, but `jleechan@worldarchitect.ai` does NOT — the
firebase-adminsdk service account at /Users/jleechan/serviceAccountKey.json
has no Workspace domain-wide delegation configured, so impersonation
fails with `401 unauthorized_client`. To email AS worldarchitect.ai an
admin must enable DWD for service-account client_id
115856862775645064959. We send via gmail and route to the user's
requested destination address.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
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

DEFAULT_RECIPIENT = "jleechan@gmail.com"
DEFAULT_SENDER_ACCOUNT = "jleechan@gmail.com"
DEFAULT_LOOKBACK_DAYS = int(os.environ.get("GRANOLA_LOOKBACK_DAYS", "7"))
MAX_BODY_BYTES = 50 * 1024  # keep email body under ~50KB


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

    def _absorb_json(payload: Any) -> None:
        if isinstance(payload, dict):
            for m in payload.get("meetings") or []:
                mid = m.get("id") or m.get("meeting_id")
                if mid and mid not in seen:
                    seen[mid] = m

    def _absorb_xml(text: str) -> None:
        """Parse Granola's XML response into meeting dicts.

        The XML can contain unescaped `<email@domain>` inside text
        content (e.g. "<jleechan@worldarchitect.ai>") — escape those
        before passing to ElementTree or it raises ParseError.
        """
        # Escape bare `<...@...>` email patterns inside text content
        safe = re.sub(r"<([^\s<>]+@[^\s<>]+)>", r"&lt;\1&gt;", text)
        try:
            root = ET.fromstring(safe)
        except Exception:
            return
        for meeting_el in root.findall("meeting"):
            mid = meeting_el.get("id")
            if mid and mid not in seen:
                title = meeting_el.get("title", "")
                date = meeting_el.get("date", "")
                participants_el = meeting_el.find("known_participants")
                participants_text = (participants_el.text or "").strip() if participants_el is not None else ""
                seen[mid] = {
                    "id": mid,
                    "title": title,
                    "date": date,
                    "participants": participants_text,
                }

    def _absorb(text: str) -> None:
        stripped = text.strip()
        if stripped.startswith("{"):
            try:
                _absorb_json(json.loads(stripped))
            except Exception:
                pass
        elif stripped.startswith("<"):
            _absorb_xml(stripped)

    # Step 1: every literal time window Granola exposes.
    for window in ("last_30_days", "last_week", "this_week"):
        try:
            resp = mcp_call("list_meetings", {"time_range": window}, _token=token)
            text = extract_text(resp.get("result", {}).get("content", []))
            _absorb(text)
        except Exception as exc:  # noqa: BLE001
            log(f"list_meetings({window}) failed: {exc}")

    # Step 2: semantic sweep across time slices (catches older notes).
    # Skipped by default — `list_meetings` already covers last 30 days
    # which is the only window the user wants emailed. Enable with
    # `--include-semantic-probes` if older notes are needed.
    if os.environ.get("GRANOLA_INCLUDE_PROBES") == "1":
        probes = [
            "all meetings from 2025",
            "all meetings from 2024",
            "all one-on-ones",
            "all team meetings",
        ]
        for probe in probes:
            try:
                resp = mcp_call("query_granola_meetings", {"query": probe}, _token=token)
                text = extract_text(resp.get("result", {}).get("content", []))
                _absorb(text)
            except Exception as exc:  # noqa: BLE001
                log(f"query({probe}) failed: {exc}")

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


def _extract_xml_text(meeting: Dict[str, Any]) -> str:
    """Pull a notes/summary string out of either a dict or a raw XML blob.

    Granola's `get_meetings` returns XML (not JSON) as of mid-2026; the
    `<summary>` element carries the AI notes. The wrapper is
    `<meetings_data><meeting><summary>...</summary></meeting></meetings_data>`
    so we need to walk one level deeper. List response stays as a plain
    dict so we still check the usual keys too.
    """
    raw = meeting.get("raw")
    if isinstance(raw, str) and raw.strip().startswith("<"):
        safe = re.sub(r"<([^\s<>]+@[^\s<>]+)>", r"&lt;\1&gt;", raw)
        try:
            root = ET.fromstring(safe)
        except Exception:
            return ""
        # Walk: any <meeting> descendant may carry <summary>/<notes>
        containers = [root] + list(root.iter("meeting"))
        for container in containers:
            for tag in ("summary", "notes", "private_notes"):
                el = container.find(tag)
                if el is not None and (el.text or "").strip():
                    return (el.text or "").strip()
    for key in ("notes", "summary", "private_notes", "ai_notes"):
        val = meeting.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
        if isinstance(val, (dict, list)) and val:
            return json.dumps(val, indent=2)
    return ""


def meeting_has_notes(meeting: Dict[str, Any]) -> bool:
    """Return True only when the meeting has actual AI notes content.

    Granola's list_meetings surfaces both recorded-and-transcribed
    meetings AND empty placeholder rows. We only treat a meeting as
    "new to email" if its detail payload carries a real notes/summary
    element — not just a title.

    Rate-limit responses ("Rate limit exceeded") are explicitly NOT
    treated as "empty notes" — instead `detail_rate_limited(meeting)`
    returns True so the caller can skip+retry-later without writing
    an empty-meeting record to the state file.
    """
    if detail_rate_limited(meeting):
        return False  # caller path: handle rate-limit separately
    return bool(_extract_xml_text(meeting))


def detail_rate_limited(meeting: Dict[str, Any]) -> bool:
    """Return True when get_meetings returned a rate-limit error."""
    raw = meeting.get("raw")
    return isinstance(raw, str) and raw.startswith("Rate limit exceeded")


def extract_notes(meeting: Dict[str, Any]) -> str:
    """Pick the best available notes payload, preferring 'notes'."""
    return _extract_xml_text(meeting)


# Path for "rate-limited, will retry later" state entries
RL_PATH = STATE_DIR / "granola-rate-limited.json"


def load_state() -> Dict[str, Any]:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    if not STATE_PATH.exists():
        return {"emailed": {}}
    try:
        return json.loads(STATE_PATH.read_text())
    except Exception:  # noqa: BLE001
        return {"emailed": {}}


def save_state(state: Dict[str, Any]) -> None:
    STATE_PATH.write_text(json.dumps(state, indent=2, sort_keys=True))


def load_rl_state() -> Dict[str, Any]:
    if not RL_PATH.exists():
        return {"pending": []}
    try:
        return json.loads(RL_PATH.read_text())
    except Exception:  # noqa: BLE001
        return {"pending": []}


def save_rl_state(state: Dict[str, Any]) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    RL_PATH.write_text(json.dumps(state, indent=2, sort_keys=True))


def clear_rl_state(ids: set) -> None:
    """Drop ids from the RL retry-state once they successfully email."""
    if not ids:
        return
    state = load_rl_state()
    pending = [m for m in state.get("pending", []) if m not in ids]
    state["pending"] = pending
    if pending:
        save_rl_state(state)
    elif RL_PATH.exists():
        RL_PATH.unlink()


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


def render_email_body(meetings: List[Dict[str, Any]]) -> str:
    """Build the email body for the given meetings.

    Keeps the body under MAX_BODY_BYTES. Each meeting contributes:
      title, date, AI notes (from meeting['notes'] / ['summary']),
      a one-liner pointing the reader at Granola for the transcript.
    """
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    parts: List[str] = [
        f"{len(meetings)} new Granola note(s) for {today}",
        "",
    ]
    for m in meetings:
        title = m.get("title") or "Untitled meeting"
        when = (
            m.get("created_at")
            or m.get("start_time")
            or m.get("date")
            or ""
        )
        parts.append(f"### {title}")
        if when:
            parts.append(f"_Date: {when}_")
        parts.append("")
        notes = extract_notes(m)
        if notes:
            parts.append(notes)
        else:
            parts.append("_(no AI notes captured)_")
        parts.append("")
        parts.append("_(transcript available via Granola app)_")
        parts.append("")
    body = "\n".join(parts).rstrip() + "\n"
    if len(body.encode("utf-8")) > MAX_BODY_BYTES:
        body = body.encode("utf-8")[:MAX_BODY_BYTES].decode("utf-8", errors="ignore")
        body += "\n\n_(body truncated at 50KB — open Granola app for full text)_\n"
    return body


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Granola → email-only export (silent when nothing new)"
    )
    parser.add_argument("--recipient", default=os.environ.get(
        "GRANOLA_RECIPIENT_EMAIL", DEFAULT_RECIPIENT))
    parser.add_argument("--sender", default=os.environ.get(
        "GRANOLA_SENDER_ACCOUNT", DEFAULT_SENDER_ACCOUNT))
    parser.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS)
    parser.add_argument("--limit", type=int, default=25,
                        help="max NEW notes per run (prevents hourly runs "
                             "from emailing hundreds at once)")
    parser.add_argument("--dry-run", action="store_true",
                        help="do not send email and do not write state file")
    parser.add_argument("--preview", action="store_true",
                        help="print the would-be email body to stdout and exit")
    parser.add_argument("--force", action="store_true",
                        help="ignore state file — re-emit every meeting with notes")
    args = parser.parse_args()

    log(f"start; recipient={args.recipient} sender={args.sender} "
        f"lookback={args.lookback_days} limit={args.limit} "
        f"dry_run={args.dry_run} preview={args.preview} force={args.force}")
    token = load_token()
    state = load_state()
    emailed = state.setdefault("emailed", {})

    try:
        meetings = fetch_all_meetings(token)
    except Exception as exc:  # noqa: BLE001
        log(f"fetch_all_meetings failed: {exc}")
        return 1

    # Track meetings that hit "Rate limit exceeded" on detail fetch.
    # They are NOT marked as "no notes" (so they'll retry next run),
    # and they are NOT marked as "emailed" so they remain candidates.
    rate_limited_ids: set = set()

    # Apply dedupe against state unless --force. We start from ALL
    # meetings with an id+title (not just those that list_meetings
    # tagged with notes content) because the XML list response does
    # NOT carry a notes field; only get_meetings() does. So we always
    # try the detail fetch and let that filter out empty meetings.
    if args.force:
        candidates = meetings
    else:
        candidates = [
            m for m in meetings
            if (m.get("id") or m.get("meeting_id")) not in emailed
        ]
    log(f"sweep: {len(meetings)} meetings total, {len(candidates)} new candidates, "
        f"{len(emailed)} previously emailed")
    # Fetch full detail for each candidate (cheap when list summary already
    # has notes; safe when only the summary field is present in the detail).
    detailed: List[Dict[str, Any]] = []
    import time as _time
    for idx, meeting in enumerate(candidates[: args.limit]):
        mid = meeting.get("id") or meeting.get("meeting_id")
        if not mid:
            continue
        # Pause between detail fetches so we don't trip Granola's rate
        # limiter (verified at ~3 req/s sustained = fine; 21 in 2s = blocked).
        if idx > 0:
            _time.sleep(2.0)
        try:
            detail = fetch_meeting_detail(token, mid)
        except Exception as exc:  # noqa: BLE001
            log(f"detail fetch failed for {mid}: {exc}")
            detail = meeting
        merged = dict(meeting)
        if isinstance(detail, dict):
            # get_meetings may return {"meetings":[...]} — unwrap if so.
            inner = detail.get("meetings")
            if isinstance(inner, list) and inner:
                merged.update(inner[0] or {})
            else:
                merged.update(detail)
        merged["id"] = mid
        if detail_rate_limited(merged):
            log(f"skipping {mid} — rate limited (will retry next hourly tick)")
            rate_limited_ids.add(mid)
            continue
        if not meeting_has_notes(merged):
            log(f"skipping {mid} — no notes after detail fetch")
            continue
        detailed.append(merged)

    if rate_limited_ids:
        save_rl_state({"pending": sorted(rate_limited_ids), "updated_at": now_iso()})
        log(f"recorded {len(rate_limited_ids)} rate-limited meeting(s) for retry")

    if not detailed:
        log("no candidates survived detail fetch; exiting silently")
        return 0

    body = render_email_body(detailed)
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    subject = f"[Granola] {len(detailed)} new note(s) — {today}"

    if args.preview:
        sys.stdout.write(f"Subject: {subject}\n")
        sys.stdout.write(f"To: {args.recipient}\n")
        sys.stdout.write(f"From (sender account): {args.sender}\n")
        sys.stdout.write("\n")
        sys.stdout.write(body)
        return 0

    if args.dry_run:
        log(f"dry-run: would email {len(detailed)} note(s) to {args.recipient}")
        log(f"dry-run subject: {subject}")
        return 0

    if not send_email_report(subject, body, args.recipient, args.sender):
        log("email send failed")
        return 2

    # Only mark as emailed after a successful send.
    emailed_now = {m["id"] for m in detailed}
    for m in detailed:
        mid = m["id"]
        emailed[mid] = {
            "title": m.get("title") or "Untitled",
            "emailed_at": now_iso(),
        }
    save_state(state)
    # Anything that successfully emailed can be cleared from the
    # retry queue (it might still be in RL pending from a prior run).
    clear_rl_state(emailed_now)
    log(f"emailed {len(detailed)} note(s) to {args.recipient}; "
        f"{len(emailed)} total")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        log(f"unhandled: {exc}")
        sys.exit(2)