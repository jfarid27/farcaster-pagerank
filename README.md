# q-data

Farcaster/Hypersnap interaction pipeline: fetch recent interactions, build a weighted directed graph, and run PageRank by FID.

## Setup

```bash
poetry install
```

## Data flow

Run in order. Each step reads from the previous step’s output.

1. **Fetch interactions** → `data/interactions_past_day.csv`  
   - Columns: `from`, `to`, `type`, `timestamp` (follows, likes, recasts, mentions).  
   - Uses **`/v1/events`** in reverse (newest-first); **no FID iteration**—only users with activity in the time window.  
   - Falls back to FID iteration if the events API is unavailable.  
   - Output is chunked by hour (oldest to newest). Rate-limited to &lt; 10 requests/second.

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
| `PAST_DAYS` | Time window in days (e.g. `1` = past 24 hours). |
| `MAX_REQUESTS_PER_SECOND` | Rate limit for the live node. |
| `MAX_FIDS` | Max FIDs when using FID-iteration fallback (`None` = no limit). |

## Dependencies

- Python 3.10+
- poetry
- jupyter, scikit-learn, networkx, pandas, requests (see `pyproject.toml`)
