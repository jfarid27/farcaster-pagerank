"""Node and output paths for Farcaster/Hypersnap RPC."""

# Live node base URL (no trailing slash for consistent path joining)
NODE_URL = "https://haatz.quilibrium.com"

# Output paths (relative to project root)
INTERACTIONS_CSV = "data/interactions_past_day.csv"

# Time window: fetch interactions from the past N days (1 = past 24 hours)
PAST_DAYS = 1
EDGES_CSV = "data/weighted_edges.csv"
PAGERANK_CSV = "data/pagerank_by_fid.csv"

# Rate limit: max requests per second to the live node
MAX_REQUESTS_PER_SECOND = 10

# Limit FIDs to process (None = all). Use a number for faster runs; ~3M FIDs takes days at 10 req/s.
MAX_FIDS = 800
