"""Entry point: collect Reddit trending artists for the last 24h and produce a ranking.

Usage:
    python scripts/run_reddit_trending_24h.py [--limit-subreddits N]

Steps executed:
    1. Fetch top 1000 artists from Last.fm chart.
    2. Scan music subreddits for posts from the last 24h via PullPush archive.
    3. Match artist names in post titles using regex.
    4. Run Spark ETL to count mentions and build ranked leaderboard.
    5. Save ranking CSV to data/output/reddit_artist_ranking_24h.csv.
    6. Save ranking to MongoDB collection reddit_artist_ranking_24h.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.collectors.reddit_trending_24h_collector import collect_reddit_trending_24h
from src.spark_jobs.reddit_trending_etl import run_reddit_trending_etl


def main() -> None:
    parser = argparse.ArgumentParser(description="Reddit trending artists — last 24h ranking.")
    parser.add_argument(
        "--limit-subreddits",
        type=int,
        default=0,
        help="Limit number of subreddits scanned (0 = all). Useful for quick tests.",
    )
    parser.add_argument(
        "--n-artists",
        type=int,
        default=1000,
        help="Number of top Last.fm artists to match against (default: 1000).",
    )
    parser.add_argument(
        "--days-back",
        type=int,
        default=30,
        help="How many days back from PullPush's latest data to scan (default: 30).",
    )
    args = parser.parse_args()

    limit = args.limit_subreddits if args.limit_subreddits > 0 else None

    print("=== Reddit Trending Artists ===")
    print()

    print("Step 1/2: Collecting Reddit posts and matching artists...")
    raw_csv = collect_reddit_trending_24h(
        n_artists=args.n_artists,
        days_back=args.days_back,
        limit_subreddits=limit,
    )

    print()
    print("Step 2/2: Running Spark ETL — counting mentions and building ranking...")
    run_reddit_trending_etl(raw_csv=raw_csv)

    print()
    print("Done.")
    print("  Ranking CSV : data/output/reddit_artist_ranking_24h.csv")
    print("  MongoDB     : collection reddit_artist_ranking_24h")


if __name__ == "__main__":
    main()
