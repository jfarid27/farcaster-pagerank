# q-data

Farcaster/Hypersnap interaction pipeline: fetch recent interactions, build a weighted directed graph, and run PageRank by FID.

## Setup

```bash
poetry install
```

## Run full pipeline (one step)

```bash
poetry run python main.py
```

This runs, in order: fetch interactions → build weighted edges → run PageRank. Outputs are written to `data/`.

## Data flow (individual steps)

You can also run each step separately. Each step reads from the previous step’s output.

1. **Fetch interactions** → `data/interactions_past_week.csv`  
   - Columns: `from`, `to`, `type`, `timestamp` (follows, likes, recasts, mentions).  
   - **No FID iteration.** Uses the public HTTP API only (no changes to hypersnap):  
     - **`/v1/info`** → current max block height per shard.  
     - **Binary search** via **`/v1/eventById`** (event_id = height × 2¹⁴) to find the block height at 7 days ago.  
     - **`/v1/events`** with `from_event_id` and `stop_id` (and `shard_index`) to fetch events from that block to current; paginates if the server returns `nextPageToken`.  
   - Output is chunked by hour. Rate-limited to &lt; 10 requests/second.  
   - Note: many nodes prune events older than ~3 days; for a full week you may need a node that retains 7 days of events.

   ```bash
   poetry run python scripts/fetch_past_week_interactions.py
   ```

2. **Build weighted edges** → `data/weighted_edges.csv`  
   - Each interaction has weight 1; edges are grouped by `(from, to)` and weights summed.  
   - Columns: `from_fid`, `to_fid`, `weight`.

   ```bash
   poetry run python scripts/build_weighted_edges.py
   ```

3. **Run PageRank** → `data/pagerank_by_fid.csv`  
   - Builds a directed graph from the edge list, runs PageRank (weighted), outputs score per `fid` sorted descending.  
   - Columns: `fid`, `pagerank`.

   ```bash
   poetry run python scripts/run_pagerank.py
   ```

## Configuration

Edit `constants.py`:

| Variable | Description |
|----------|-------------|
| `NODE_URL` | Hypersnap/Farcaster node base URL (no trailing slash). |
| `INTERACTIONS_CSV` | Path for raw interactions (step 1). |
| `EDGES_CSV` | Path for weighted edges (step 2). |
| `PAGERANK_CSV` | Path for PageRank output (step 3). |
| `PAST_DAYS` | Time window in days (e.g. `7` = past week). |
| `MAX_REQUESTS_PER_SECOND` | Rate limit for the live node. |
| `MAX_EVENT_PAGES` | Max pages to fetch from `/v1/events` per shard (500 events/page). Stops when token empty or this limit. |

## Dependencies

- Python 3.10+
- poetry
- jupyter, scikit-learn, networkx, pandas, requests (see `pyproject.toml`)
