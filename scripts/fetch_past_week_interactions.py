#!/usr/bin/env python3
"""
Fetch interactions (follows, likes, recasts, mentions) from the Hypersnap/Farcaster
node for the past day, chunked by hour, and append to a local CSV.

Uses the /v1/events stream (newest-first) when available so we do NOT iterate over
each FID—only active users in the time window appear. Falls back to FID iteration
if the events API is unavailable.

Columns: from, to, type, timestamp.
Rate-limited to under 10 requests per second.
"""
from __future__ import annotations

import csv
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.parse import urljoin, urlencode

import requests

# Project root and constants
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from constants import (
    NODE_URL,
    INTERACTIONS_CSV,
    MAX_REQUESTS_PER_SECOND,
    MAX_FIDS,
    PAST_DAYS,
)

# Farcaster epoch: 2021-01-01 00:00:00 UTC
FARCASTER_EPOCH = datetime(2021, 1, 1, tzinfo=timezone.utc)
MIN_INTERVAL = 1.0 / MAX_REQUESTS_PER_SECOND


def farcaster_now() -> int:
    """Current time as Farcaster timestamp (seconds since epoch)."""
    return int(datetime.now(timezone.utc).timestamp() - FARCASTER_EPOCH.timestamp())


def farcaster_timestamp_cutoff(days_ago: float) -> int:
    """Farcaster timestamp for N days ago (only interactions after this are kept)."""
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(days=days_ago)
    return int(cutoff.timestamp() - FARCASTER_EPOCH.timestamp())


def rate_limited_get(
    session: requests.Session, url: str, last_request_time: list[float]
) -> requests.Response:
    """GET with rate limiting (max MAX_REQUESTS_PER_SECOND)."""
    now = time.monotonic()
    elapsed = now - last_request_time[0]
    if elapsed < MIN_INTERVAL:
        time.sleep(MIN_INTERVAL - elapsed)
    last_request_time[0] = time.monotonic()
    return session.get(url, timeout=30)


def fetch_json(
    session: requests.Session,
    path: str,
    params: dict | None = None,
    last_ts: list[float] | None = None,
) -> dict:
    """GET JSON from node; optional rate-limit state."""
    if last_ts is None:
        last_ts = [0.0]
    url = urljoin(NODE_URL + "/", path)
    if params:
        url = url + "?" + urlencode(params)
    r = rate_limited_get(session, url, last_ts)
    r.raise_for_status()
    return r.json()


# ---- Event-stream fetch: no FID iteration ----

def _rows_from_merge_message(msg: dict, cutoff_ts: int, now_ts: int) -> list[tuple[int, int, str, int]]:
    """Convert a merge-message event body into interaction rows. Returns only rows in [cutoff_ts, now_ts]."""
    rows: list[tuple[int, int, str, int]] = []
    data = (msg.get("data") or {}) if isinstance(msg, dict) else {}
    msg_type = data.get("type") or ""
    ts = data.get("timestamp") or 0
    if ts < cutoff_ts or ts > now_ts:
        return rows
    from_fid = data.get("fid")
    if from_fid is None:
        return rows
    from_fid = int(from_fid)

    if msg_type == "MESSAGE_TYPE_LINK_ADD":
        body = data.get("linkBody") or {}
        if (body.get("type") or "").lower() == "follow":
            to_fid = body.get("targetFid")
            if to_fid is not None:
                rows.append((from_fid, int(to_fid), "follow", ts))
    elif msg_type == "MESSAGE_TYPE_REACTION_ADD":
        body = data.get("reactionBody") or {}
        target = body.get("targetCastId") or {}
        to_fid = target.get("fid")
        if to_fid is not None:
            rtype = (body.get("type") or "").upper()
            if "LIKE" in rtype:
                rows.append((from_fid, int(to_fid), "like", ts))
            elif "RECAST" in rtype:
                rows.append((from_fid, int(to_fid), "recast", ts))
    elif msg_type == "MESSAGE_TYPE_CAST_ADD":
        body = data.get("castAddBody") or {}
        for to_fid in body.get("mentions") or []:
            if to_fid is not None:
                rows.append((from_fid, int(to_fid), "mention", ts))
    return rows


def fetch_interactions_via_events(
    session: requests.Session,
    cutoff_ts: int,
    now_ts: int,
    last_ts: list[float],
) -> list[tuple[int, int, str, int]]:
    """
    Fetch interactions by streaming /v1/events in reverse (newest first).
    No FID iteration—only users who had activity in the window appear.
    """
    all_rows: list[tuple[int, int, str, int]] = []
    page_token: str | None = None
    page = 0
    while True:
        params = {"from_event_id": 0, "pageSize": 500, "reverse": "true"}
        if page_token:
            params["pageToken"] = page_token
        data = fetch_json(session, "/v1/events", params, last_ts)
        events = data.get("events") or []
        page += 1
        if not events and page == 1:
            return []
        # Events can be interleaved from multiple shards; stop only when a full page has no in-window messages
        page_has_in_window = False
        for ev in events:
            ev_type = ev.get("type") or ev.get("hub_event_type") or ""
            if ev_type != "HUB_EVENT_TYPE_MERGE_MESSAGE":
                continue
            body = ev.get("mergeMessageBody") or ev.get("merge_message_body") or {}
            msg = body.get("message")
            if not msg:
                continue
            data_inner = (msg.get("data") or {}) if isinstance(msg, dict) else {}
            ts = data_inner.get("timestamp") or 0
            if cutoff_ts <= ts <= now_ts:
                page_has_in_window = True
            for row in _rows_from_merge_message(msg, cutoff_ts, now_ts):
                all_rows.append(row)
        if not page_has_in_window and any(
            (ev.get("type") or ev.get("hub_event_type") or "") == "HUB_EVENT_TYPE_MERGE_MESSAGE"
            for ev in events
        ):
            # This page had merge messages but none in our window; we've passed the window
            break
        page_token = data.get("nextPageToken") or data.get("next_page_token")
        if not page_token:
            break
    return all_rows


def try_fetch_via_events(
    session: requests.Session,
    cutoff_ts: int,
    now_ts: int,
    last_ts: list[float],
) -> list[tuple[int, int, str, int]] | None:
    """Try event-stream fetch; return None if the API fails or returns no events."""
    try:
        rows = fetch_interactions_via_events(session, cutoff_ts, now_ts, last_ts)
        return rows
    except Exception as e:
        print(f"Events API not used ({e}). Falling back to FID iteration.")
        return None


# ---- FID-iteration fallback ----

def fetch_all_fids(
    session: requests.Session, last_ts: list[float], max_fids: int | None = None
) -> list[int]:
    """Paginate /v1/fids for each shard that has FIDs (shards 1 and 2; shard 0 has none)."""
    fids_set: set[int] = set()
    for shard_id in (1, 2):
        if max_fids is not None and len(fids_set) >= max_fids:
            break
        page_token: str | None = None
        while True:
            params = {"shard_id": shard_id, "pageSize": 500}
            if page_token:
                params["pageToken"] = page_token
            data = fetch_json(session, "/v1/fids", params, last_ts)
            for fid in data.get("fids") or []:
                fids_set.add(int(fid))
                if max_fids is not None and len(fids_set) >= max_fids:
                    break
            if max_fids is not None and len(fids_set) >= max_fids:
                break
            page_token = data.get("nextPageToken") or data.get("next_page_token")
            if not page_token:
                break
    return sorted(fids_set)[:max_fids] if max_fids is not None else sorted(fids_set)


def fetch_links_by_fid(
    session: requests.Session,
    fid: int,
    min_ts: int,
    max_ts: int,
    last_ts: list[float],
) -> list[tuple[int, int, str, int]]:
    """Fetch follow links for fid; return rows (from, to, type, timestamp) in [min_ts, max_ts]."""
    rows: list[tuple[int, int, str, int]] = []
    page_token: str | None = None
    while True:
        params = {"fid": fid, "link_type": "follow", "pageSize": 100}
        if page_token:
            params["pageToken"] = page_token
        data = fetch_json(session, "/v1/linksByFid", params, last_ts)
        for msg in data.get("messages") or []:
            d = msg.get("data") or {}
            ts = d.get("timestamp") or 0
            if ts < min_ts or ts > max_ts:
                continue
            body = d.get("linkBody") or {}
            target = body.get("targetFid")
            if target is not None:
                rows.append((int(d.get("fid", fid)), int(target), "follow", ts))
        page_token = data.get("nextPageToken") or data.get("next_page_token")
        if not page_token:
            break
    return rows


def fetch_reactions_by_fid(
    session: requests.Session,
    fid: int,
    reaction_type: str,
    min_ts: int,
    max_ts: int,
    last_ts: list[float],
) -> list[tuple[int, int, str, int]]:
    """Fetch reactions; return rows in [min_ts, max_ts]."""
    rows: list[tuple[int, int, str, int]] = []
    page_token: str | None = None
    while True:
        params = {"fid": fid, "reaction_type": reaction_type, "pageSize": 100}
        if page_token:
            params["pageToken"] = page_token
        data = fetch_json(session, "/v1/reactionsByFid", params, last_ts)
        for msg in data.get("messages") or []:
            d = msg.get("data") or {}
            ts = d.get("timestamp") or 0
            if ts < min_ts or ts > max_ts:
                continue
            body = d.get("reactionBody") or {}
            target_cast = body.get("targetCastId") or {}
            to_fid = target_cast.get("fid")
            if to_fid is not None:
                type_name = "like" if reaction_type.lower() == "like" else "recast"
                rows.append((int(d.get("fid", fid)), int(to_fid), type_name, ts))
        page_token = data.get("nextPageToken") or data.get("next_page_token")
        if not page_token:
            break
    return rows


def fetch_mentions_for_fid(
    session: requests.Session,
    fid: int,
    min_ts: int,
    max_ts: int,
    last_ts: list[float],
) -> list[tuple[int, int, str, int]]:
    """Fetch casts that mention this fid; return rows in [min_ts, max_ts]."""
    rows: list[tuple[int, int, str, int]] = []
    page_token: str | None = None
    while True:
        params = {"fid": fid, "pageSize": 100}
        if page_token:
            params["pageToken"] = page_token
        data = fetch_json(session, "/v1/castsByMention", params, last_ts)
        for msg in data.get("messages") or []:
            d = msg.get("data") or {}
            ts = d.get("timestamp") or 0
            if ts < min_ts or ts > max_ts:
                continue
            from_fid = d.get("fid")
            if from_fid is not None:
                rows.append((int(from_fid), int(fid), "mention", ts))
        page_token = data.get("nextPageToken") or data.get("next_page_token")
        if not page_token:
            break
    return rows


def fetch_interactions_via_fids(
    session: requests.Session,
    cutoff_ts: int,
    now_ts: int,
    last_ts: list[float],
    max_fids: int | None,
) -> list[tuple[int, int, str, int]]:
    """Fallback: iterate FIDs and fetch links/reactions/mentions (filters by timestamp)."""
    fids = fetch_all_fids(session, last_ts, max_fids=max_fids)
    print(f"Using {len(fids)} FIDs (fallback; no event stream).")
    all_rows: list[tuple[int, int, str, int]] = []
    for i, fid in enumerate(fids):
        if (i + 1) % 100 == 0:
            print(f"  FID {i + 1}/{len(fids)}...")
        for row in fetch_links_by_fid(session, fid, cutoff_ts, now_ts, last_ts):
            all_rows.append(row)
        for row in fetch_reactions_by_fid(session, fid, "Like", cutoff_ts, now_ts, last_ts):
            all_rows.append(row)
        for row in fetch_reactions_by_fid(session, fid, "Recast", cutoff_ts, now_ts, last_ts):
            all_rows.append(row)
        for row in fetch_mentions_for_fid(session, fid, cutoff_ts, now_ts, last_ts):
            all_rows.append(row)
    return all_rows


def main() -> None:
    out_path = PROJECT_ROOT / INTERACTIONS_CSV
    out_path.parent.mkdir(parents=True, exist_ok=True)

    cutoff_ts = farcaster_timestamp_cutoff(PAST_DAYS)
    now_ts = farcaster_now()
    last_ts: list[float] = [0.0]
    session = requests.Session()
    session.headers["Accept"] = "application/json"

    # Prefer event stream (no FID iteration)
    print(f"Fetching interactions (past {PAST_DAYS} day(s)) via /v1/events stream...")
    all_rows = try_fetch_via_events(session, cutoff_ts, now_ts, last_ts)
    if all_rows is None:
        print("Falling back to FID iteration...")
        all_rows = fetch_interactions_via_fids(
            session, cutoff_ts, now_ts, last_ts, max_fids=MAX_FIDS
        )
    else:
        print(f"Collected {len(all_rows)} interactions from event stream (no FID iteration).")

    # Bucket by hour and write
    num_hours = max(1, int(PAST_DAYS * 24))
    buckets: list[list[tuple[int, int, str, int]]] = [[] for _ in range(num_hours)]
    hour_duration = (now_ts - cutoff_ts) // num_hours if (now_ts - cutoff_ts) else 1
    for row in all_rows:
        _, _, _, ts = row
        h = min(num_hours - 1, (ts - cutoff_ts) // hour_duration) if hour_duration else 0
        buckets[h].append(row)

    total = 0
    with open(out_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["from", "to", "type", "timestamp"])
        for hour_idx, rows in enumerate(buckets):
            w.writerows(rows)
            total += len(rows)
            if rows:
                print(f"  Hour {hour_idx + 1}/{num_hours}: {len(rows)} interactions")
    print(f"Wrote {total} interactions to {out_path}")


if __name__ == "__main__":
    main()
