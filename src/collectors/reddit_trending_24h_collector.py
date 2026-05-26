"""Collect Reddit artist mentions to produce a trending ranking.

Pipeline:
1. Fetch top N artists from Last.fm chart (default 1000, paginated).
2. Auto-detect PullPush's most recent available timestamp (it lags behind real-time).
3. Read music subreddits from data/input/music_subreddits_top200.txt.
4. Download submissions from [latest - days_back .. latest] via PullPush archive.
5. Count artist mentions in titles.
6. Save raw match rows to data/raw/reddit_trending_24h_raw.csv.
"""
from __future__ import annotations

import csv
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional

import requests

from src.collectors.reddit_title_mentions_collector import (
    DEFAULT_BASE_URL,
    MatchRow,
    compile_artist_patterns,
    extract_items,
    fetch_submissions_for_window,
    find_artists_in_title,
    read_lines,
)
from src.config import (
    LASTFM_API_KEY,
    LASTFM_API_ROOT,
    LASTFM_SLEEP_SECONDS,
    LASTFM_TOP_ARTISTS_FOR_REDDIT,
    MUSIC_SUBREDDITS_FILE,
    REDDIT_MAX_PAGES_PER_WINDOW,
    REDDIT_PAGE_SIZE,
    REDDIT_SLEEP_SECONDS,
    REDDIT_TRENDING_24H_RAW_CSV,
)


def fetch_lastfm_top_artists(n: int = LASTFM_TOP_ARTISTS_FOR_REDDIT) -> List[str]:
    """Return up to n artist names from Last.fm chart, paginated."""
    if not LASTFM_API_KEY:
        raise RuntimeError(
            "LASTFM_API_KEY is not set. Add it to .env to fetch the artist list."
        )

    artists: List[str] = []
    page_size = 200
    page = 1

    session = requests.Session()

    while len(artists) < n:
        params = {
            "method": "chart.gettopartists",
            "api_key": LASTFM_API_KEY,
            "format": "json",
            "limit": page_size,
            "page": page,
        }
        resp = session.get(LASTFM_API_ROOT, params=params, timeout=30)
        resp.raise_for_status()
        page_artists = resp.json().get("artists", {}).get("artist", [])

        for a in page_artists:
            name = a.get("name")
            if name:
                artists.append(name)

        if len(page_artists) < page_size:
            break

        page += 1
        time.sleep(LASTFM_SLEEP_SECONDS)

    return artists[:n]


def detect_pullpush_latest_timestamp(
    base_url: str = DEFAULT_BASE_URL,
    probe_subreddit: str = "Music",
) -> int:
    """Return the most recent created_utc available in PullPush.

    PullPush typically lags behind real-time by days to months. Querying
    with timestamps in the future (from PullPush's perspective) returns zero
    results. This probe fetches the single newest post PullPush has so we
    can anchor the collection window to data that actually exists.
    """
    session = requests.Session()
    params = {
        "subreddit": probe_subreddit,
        "size": 1,
        "sort": "desc",
        "sort_type": "created_utc",
    }
    resp = session.get(base_url, params=params, timeout=30)
    resp.raise_for_status()
    items = extract_items(resp.json())
    if items:
        ts = items[0].get("created_utc") or items[0].get("created")
        if ts:
            return int(ts)
    return int(datetime.now(timezone.utc).timestamp())


def write_raw_csv(output_path: Path, rows: List[MatchRow]) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["artist", "subreddit", "title", "created_utc", "submission_id", "permalink"],
        )
        writer.writeheader()
        for row in rows:
            writer.writerow({
                "artist": row.artist,
                "subreddit": row.subreddit,
                "title": row.title,
                "created_utc": row.created_utc,
                "submission_id": row.submission_id,
                "permalink": row.permalink,
            })


def collect_reddit_trending_24h(
    *,
    output_raw_csv: Path = REDDIT_TRENDING_24H_RAW_CSV,
    subreddits_file: Path = MUSIC_SUBREDDITS_FILE,
    n_artists: int = LASTFM_TOP_ARTISTS_FOR_REDDIT,
    days_back: int = 7,
    base_url: str = DEFAULT_BASE_URL,
    page_size: int = REDDIT_PAGE_SIZE,
    sleep_seconds: float = REDDIT_SLEEP_SECONDS,
    max_pages: int = REDDIT_MAX_PAGES_PER_WINDOW,
    limit_subreddits: Optional[int] = None,
) -> Path:
    print("[Reddit Trending] Detecting PullPush latest available data...")
    latest_ts = detect_pullpush_latest_timestamp(base_url=base_url)
    after_ts = latest_ts - days_back * 86400
    before_ts = latest_ts

    latest_dt = datetime.fromtimestamp(latest_ts, tz=timezone.utc)
    after_dt = datetime.fromtimestamp(after_ts, tz=timezone.utc)
    print(f"[Reddit Trending] PullPush latest: {latest_dt.strftime('%Y-%m-%d %H:%M UTC')}")
    print(f"[Reddit Trending] Window: {after_dt.strftime('%Y-%m-%d')} → {latest_dt.strftime('%Y-%m-%d')} ({days_back} days)")

    print(f"[Reddit Trending] Fetching top {n_artists} artists from Last.fm...")
    artists = fetch_lastfm_top_artists(n_artists)
    print(f"[Reddit Trending] Got {len(artists)} artists.")

    subreddits = read_lines(subreddits_file)
    if limit_subreddits:
        subreddits = subreddits[:limit_subreddits]

    patterns = compile_artist_patterns(artists)

    print(f"[Reddit Trending] Scanning {len(subreddits)} subreddits...")

    raw_rows: List[MatchRow] = []

    for i, subreddit in enumerate(subreddits):
        scanned = 0
        matched = 0
        retries = 3
        for attempt in range(retries):
            try:
                for submission in fetch_submissions_for_window(
                    subreddit,
                    after_ts,
                    before_ts,
                    base_url=base_url,
                    page_size=page_size,
                    sleep_seconds=sleep_seconds,
                    max_pages=max_pages,
                ):
                    scanned += 1
                    for artist in find_artists_in_title(submission.title, patterns):
                        matched += 1
                        raw_rows.append(MatchRow(
                            artist=artist,
                            subreddit=submission.subreddit,
                            month="",
                            title=submission.title,
                            created_utc=submission.created_utc,
                            submission_id=submission.submission_id,
                            permalink=submission.permalink,
                        ))
                print(f"  r/{subreddit}: scanned={scanned}, matches={matched}")
                break
            except Exception as exc:  # noqa: BLE001
                if "429" in str(exc) and attempt < retries - 1:
                    wait = 10 * (attempt + 1)
                    print(f"  r/{subreddit}: rate limited, retrying in {wait}s...")
                    time.sleep(wait)
                else:
                    print(f"  r/{subreddit}: ERROR - {exc}")
                    break

        # Extra pause every 5 subreddits to avoid rate limiting
        if (i + 1) % 5 == 0:
            time.sleep(3)

    write_raw_csv(output_raw_csv, raw_rows)
    print(f"[Reddit Trending] Raw CSV saved to {output_raw_csv} ({len(raw_rows)} rows)")
    return output_raw_csv
