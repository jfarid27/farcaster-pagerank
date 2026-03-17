#!/usr/bin/env python3
"""
Run the full pipeline in one step:
  1. Fetch interactions (past week) → data/interactions_past_week.csv
  2. Build weighted edges → data/weighted_edges.csv
  3. Run PageRank → data/pagerank_by_fid.csv
"""
from __future__ import annotations

import runpy
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
SCRIPTS = PROJECT_ROOT / "scripts"


def main() -> None:
    if not SCRIPTS.is_dir():
        print("scripts/ directory not found.", file=sys.stderr)
        sys.exit(1)

    steps = [
        "fetch_past_week_interactions.py",
        "build_weighted_edges.py",
        "run_pagerank.py",
    ]
    for name in steps:
        path = SCRIPTS / name
        if not path.exists():
            print(f"Missing {path}", file=sys.stderr)
            sys.exit(1)
        print(f"\n--- {name} ---")
        runpy.run_path(str(path), run_name="__main__")

    print("\nDone. Outputs: data/interactions_past_week.csv, data/weighted_edges.csv, data/pagerank_by_fid.csv")


if __name__ == "__main__":
    main()
