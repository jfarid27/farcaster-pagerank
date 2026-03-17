#!/usr/bin/env python3
"""
Read the past-week interactions CSV, weight each interaction type evenly,
aggregate by (from, to) to get edge weights, and save the weighted edge list to CSV.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from constants import INTERACTIONS_CSV, EDGES_CSV


def main() -> None:
    in_path = PROJECT_ROOT / INTERACTIONS_CSV
    if not in_path.exists():
        print(f"Missing {in_path}. Run scripts/fetch_past_week_interactions.py first.")
        sys.exit(1)

    df = pd.read_csv(in_path, dtype={"from": int, "to": int, "type": str, "timestamp": int})
    # Equal weight per interaction (1.0)
    df["weight"] = 1.0
    edges = df.groupby(["from", "to"], as_index=False)["weight"].sum()
    edges = edges.rename(columns={"from": "from_fid", "to": "to_fid"})

    out_path = PROJECT_ROOT / EDGES_CSV
    out_path.parent.mkdir(parents=True, exist_ok=True)
    edges.to_csv(out_path, index=False)
    print(f"Wrote {len(edges)} weighted edges to {out_path}")


if __name__ == "__main__":
    main()
