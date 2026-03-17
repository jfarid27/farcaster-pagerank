#!/usr/bin/env python3
"""
Fetch interactions (follows, likes, recasts, mentions) from the Hypersnap/Farcaster
HTTP API for the past week. Uses binary search on block height to find the block at
"7 days ago", then fetches events from that block onward. No FID iteration.

- GET /v1/info → current max block height per shard
- Binary search via /v1/eventById?event_id=<height<<14>&shard_index=N to get block timestamp
- GET /v1/events?from_event_id=<start>&stop_id=<end>&shard_index=N&reverse=false to fetch events in range (paginate by advancing from_event_id to last id+1; HTTP API does not return nextPageToken)
- Extract MERGE_MESSAGE events → interactions, filter by timestamp, write CSV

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
    PAST_DAYS,
    MAX_EVENT_PAGES,
)

# Farcaster epoch: 2021-01-01 00:00:00 UTC
FARCASTER_EPOCH = datetime(2021, 1, 1, tzinfo=timezone.utc)
MIN_INTERVAL = 1.0 / MAX_REQUESTS_PER_SECOND
# Event ID for block height H is H << 14 (BLOCK_CONFIRMED at sequence 0)
EVENT_ID_BLOCK_SHIFT = 14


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


def block_height_to_event_id(height: int) -> int:
    """Event ID for the BLOCK_CONFIRMED event at the start of block height."""
    return height << EVENT_ID_BLOCK_SHIFT


def get_max_heights(session: requests.Session, last_ts: list[float]) -> dict[int, int]:
    """
    GET /v1/info and return {shard_index: max_height} for shards that have FID data.
    Shard 0 has numFidRegistrations=0 and returns 400 for eventById/events; only shards 1,2 (etc.) are used.
    """
    data = fetch_json(session, "/v1/info", last_ts=last_ts)
    out: dict[int, int] = {}
    for info in data.get("shardInfos") or []:
        shard_id = info.get("shardId")
        max_h = info.get("maxHeight")
        num_fids = info.get("numFidRegistrations", 0) or 0
        if (
            shard_id is not None
            and max_h is not None
            and max_h > 0
            and num_fids > 0
        ):
            out[int(shard_id)] = int(max_h)
    return out


def assert_api_ok(
    session: requests.Session,
    max_heights: dict[int, int],
    last_ts: list[float],
) -> None:
    """
    Light smoke test: assert /v1/eventById works for at least one shard.
    Call after get_max_heights so we fail fast if the node returns 400 or unexpected format.
    """
    if not max_heights:
        return
    shard_index = next(iter(max_heights))
    max_height = max_heights[shard_index]
    event_id = block_height_to_event_id(max_height)
    url = urljoin(NODE_URL + "/", "/v1/eventById") + "?" + urlencode(
        {"event_id": event_id, "shard_index": shard_index}
    )
    r = rate_limited_get(session, url, last_ts)
    if r.status_code != 200:
        raise RuntimeError(
            f"API smoke test failed: GET /v1/eventById (shard={shard_index}, event_id={event_id}) "
            f"returned {r.status_code} instead of 200. Only use shards with numFidRegistrations>0."
        )
    data = r.json()
    if not (data.get("blockConfirmedBody") or data.get("block_confirmed_body")):
        raise RuntimeError(
            f"API smoke test failed: /v1/eventById response missing blockConfirmedBody. Got keys: {list(data.keys())}"
        )


def get_block_timestamp(
    session: requests.Session,
    shard_index: int,
    block_height: int,
    last_ts: list[float],
) -> int | None:
    """
    Get the Farcaster timestamp of the block at the given height.
    Uses /v1/eventById with event_id = block_height << 14 (BLOCK_CONFIRMED event).
    Returns None if the block is pruned or not found.
    """
    event_id = block_height_to_event_id(block_height)
    try:
        data = fetch_json(
            session,
            "/v1/eventById",
            params={"event_id": event_id, "shard_index": shard_index},
            last_ts=last_ts,
        )
    except requests.HTTPError as e:
        if e.response is not None and e.response.status_code in (400, 404):
            return None
        raise
    # BLOCK_CONFIRMED has blockConfirmedBody.timestamp (Farcaster timestamp)
    body = data.get("blockConfirmedBody") or data.get("block_confirmed_body") or {}
    ts = body.get("timestamp")
    return int(ts) if ts is not None else None


def binary_search_block_at_timestamp(
    session: requests.Session,
    shard_index: int,
    max_height: int,
    target_farcaster_ts: int,
    last_ts: list[float],
) -> int | None:
    """
    Binary search to find the smallest block height H such that block H's timestamp >= target_farcaster_ts.
    Returns that height, or None if not found (e.g. target is before chain start or after prune).
    """
    lo, hi = 0, max_height
    best: int | None = None
    while lo <= hi:
        mid = (lo + hi) // 2
        ts = get_block_timestamp(session, shard_index, mid, last_ts)
        if ts is None:
            # Block pruned or missing; try higher block
            lo = mid + 1
            continue
        if ts >= target_farcaster_ts:
            best = mid
            hi = mid - 1
        else:
            lo = mid + 1
    return best


def _rows_from_merge_message(
    msg: dict, cutoff_ts: int, now_ts: int
) -> list[tuple[int, int, str, int]]:
    """Convert a merge-message event body into interaction rows in [cutoff_ts, now_ts]."""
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


PAGE_SIZE = 500


def fetch_events_from_block_range(
    session: requests.Session,
    shard_index: int,
    start_event_id: int,
    stop_event_id: int,
    cutoff_ts: int,
    now_ts: int,
    last_ts: list[float],
) -> list[tuple[int, int, str, int]]:
    """
    Fetch events for one shard from start_event_id to stop_event_id (inclusive range).
    Uses /v1/events with from_event_id, stop_id, reverse=false.
    Paginates by advancing from_event_id to last_event_id+1 each page (the HTTP API does not
    return nextPageToken, so we only ever receive the first page per request).
    """
    all_rows: list[tuple[int, int, str, int]] = []
    from_eid = start_event_id
    page = 0
    while page < MAX_EVENT_PAGES:
        params = {
            "from_event_id": from_eid,
            "stop_id": stop_event_id,
            "shard_index": shard_index,
            "pageSize": PAGE_SIZE,
            "reverse": "false",
        }
        data = fetch_json(session, "/v1/events", params, last_ts)
        events = data.get("events") or []
        page += 1
        for ev in events:
            ev_type = ev.get("type") or ev.get("hub_event_type") or ""
            if ev_type != "HUB_EVENT_TYPE_MERGE_MESSAGE":
                continue
            body = ev.get("mergeMessageBody") or ev.get("merge_message_body") or {}
            msg = body.get("message")
            if not msg:
                continue
            for row in _rows_from_merge_message(msg, cutoff_ts, now_ts):
                all_rows.append(row)
        if page % 50 == 0:
            print(
                f"  Shard {shard_index}: {page} pages, {len(events)} events this page, "
                f"{len(all_rows)} in-window interactions so far..."
            )
        if not events:
            break
        last_id = events[-1].get("id")
        if last_id is None:
            break
        from_eid = int(last_id) + 1
        if from_eid > stop_event_id:
            break
    if page > 0:
        print(f"  Shard {shard_index}: done after {page} pages, {len(all_rows)} in-window interactions.")
    return all_rows


def main() -> None:
    out_path = PROJECT_ROOT / INTERACTIONS_CSV
    out_path.parent.mkdir(parents=True, exist_ok=True)

    cutoff_ts = farcaster_timestamp_cutoff(PAST_DAYS)
    now_ts = farcaster_now()
    last_ts: list[float] = [0.0]
    session = requests.Session()
    session.headers["Accept"] = "application/json"

    # 1) Current block heights from /v1/info (only shards with FID data)
    print("Fetching /v1/info for current block heights...")
    max_heights = get_max_heights(session, last_ts)
    if not max_heights:
        print("No shard heights from /v1/info (or no shards with numFidRegistrations>0). Cannot continue.")
        sys.exit(1)
    print(f"  Shard max heights: {max_heights}")
    print("Smoke test: asserting /v1/eventById works for first shard...")
    assert_api_ok(session, max_heights, last_ts)
    print("  OK.")

    # 2) Binary search per shard to find block height at 7 days ago
    print(f"Binary search for block height at {PAST_DAYS} day(s) ago (Farcaster ts >= {cutoff_ts})...")
    start_heights: dict[int, int] = {}
    for shard_index, max_height in max_heights.items():
        if max_height <= 0:
            continue
        h = binary_search_block_at_timestamp(
            session, shard_index, max_height, cutoff_ts, last_ts
        )
        if h is not None:
            start_heights[shard_index] = h
            print(f"  Shard {shard_index}: start height = {h} (max = {max_height})")
        else:
            start_heights[shard_index] = 0
            print(f"  Shard {shard_index}: no block >= cutoff (may be pruned); using height 0")

    if not start_heights:
        print("No start height found for any shard. Node may prune events older than 3 days.")
        print("Writing empty interactions file.")
        with open(out_path, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["from", "to", "type", "timestamp"])
        return

    # 3) Fetch events from start block to current for each shard
    print("Fetching events from start block to current...")
    all_rows: list[tuple[int, int, str, int]] = []
    for shard_index, start_h in start_heights.items():
        max_h = max_heights.get(shard_index, 0)
        if max_h <= start_h:
            continue
        start_eid = block_height_to_event_id(start_h)
        stop_eid = block_height_to_event_id(max_h + 1) - 1  # inclusive end of last block
        rows = fetch_events_from_block_range(
            session, shard_index, start_eid, stop_eid, cutoff_ts, now_ts, last_ts
        )
        all_rows.extend(rows)
        print(f"  Shard {shard_index}: {len(rows)} interactions")

    # 4) Bucket by hour and write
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
