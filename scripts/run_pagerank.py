#!/usr/bin/env python3
"""
Build a directed weighted graph from the weighted edges CSV, run PageRank,
and save PageRank scores by fid to CSV.
"""
from __future__ import annotations

import sys
from pathlib import Path

import networkx as nx
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from constants import EDGES_CSV, PAGERANK_CSV


def main() -> None:
    in_path = PROJECT_ROOT / EDGES_CSV
    if not in_path.exists():
        print(f"Missing {in_path}. Run scripts/build_weighted_edges.py first.")
        sys.exit(1)

    edges = pd.read_csv(in_path, dtype={"from_fid": int, "to_fid": int, "weight": float})
    G = nx.DiGraph()
    for _, row in edges.iterrows():
        G.add_edge(row["from_fid"], row["to_fid"], weight=row["weight"])

    # PageRank with edge weights (weight attr used by default in recent NetworkX)
    scores = nx.pagerank(G, weight="weight")

    out_df = pd.DataFrame([
        {"fid": int(fid), "pagerank": score}
        for fid, score in sorted(scores.items(), key=lambda x: -x[1])
    ])

    out_path = PROJECT_ROOT / PAGERANK_CSV
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_df.to_csv(out_path, index=False)
    print(f"Wrote PageRank for {len(out_df)} nodes to {out_path}")


if __name__ == "__main__":
    main()
