"""Collect artist mentions from Reddit submission titles.

Pipeline:
1. Read 50 artists from data/input/artists_50.txt.
2. Read music subreddits from data/input/music_subreddits_top200.txt.
3. Download submissions from a PullPush/Pushshift-compatible archive endpoint.
4. Count artist mentions in titles by artist, subreddit and month.
5. Save monthly counts, raw matches and a collection log as CSV files.
"""
from __future__ import annotations

import argparse
import csv
import os
import re
import time
import unicodedata
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Sequence, Tuple

import requests

DEFAULT_BASE_URL = os.getenv(
    "REDDIT_ARCHIVE_BASE_URL",
    "https://api.pullpush.io/reddit/search/submission/",
)
DEFAULT_USER_AGENT = os.getenv(
    "REDDIT_USER_AGENT",
    "music-trends-spark-mongo-reddit/1.0",
)


@dataclass(frozen=True)
class Submission:
    subreddit: str
    title: str
    created_utc: int
    submission_id: str = ""
    permalink: str = ""


@dataclass(frozen=True)
class MatchRow:
    artist: str
    subreddit: str
    month: str
    title: str
    created_utc: int
    submission_id: str
    permalink: str


def strip_accents(text: str) -> str:
    return "".join(
        ch
        for ch in unicodedata.normalize("NFKD", text)
        if not unicodedata.combining(ch)
    )


def normalise_text(text: str) -> str:
    text = strip_accents(text).lower()
    text = text.replace("&", " and ")
    text = re.sub(r"[^a-z0-9]+", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def artist_variants(artist: str) -> List[str]:
    """Generate conservative artist spelling variants for title matching."""
    base = normalise_text(artist)
    variants = {base}

    variants.add(base.replace(" and ", " "))

    manual = {
        "ac dc": ["acdc", "ac dc"],
        "beyonce": ["beyonce", "beyoncé"],
        "charli xcx": ["charli xcx", "charli x c x"],
        "creedence clearwater revival": ["creedence clearwater revival", "ccr"],
        "bedoes 2115": ["bedoes 2115", "bedoes"],
        "adolescent s orquesta": ["adolescents orquesta", "adolescent s orquesta"],
        "dj snake": ["dj snake", "djsnake"],
        "bob sinclar": ["bob sinclar", "bob sinclair"],
    }
    for extra in manual.get(base, []):
        variants.add(normalise_text(extra))

    return sorted(v for v in variants if v)


def compile_artist_patterns(artists: Sequence[str]) -> Dict[str, List[re.Pattern[str]]]:
    patterns: Dict[str, List[re.Pattern[str]]] = {}
    for artist in artists:
        compiled: List[re.Pattern[str]] = []
        for variant in artist_variants(artist):
            parts = [re.escape(part) for part in variant.split()]
            expression = r"(?<![a-z0-9])" + r"\s+".join(parts) + r"(?![a-z0-9])"
            compiled.append(re.compile(expression, re.IGNORECASE))
        patterns[artist] = compiled
    return patterns


def read_lines(path: Path) -> List[str]:
    return [
        line.strip()
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]


def month_floor(dt: datetime) -> datetime:
    return datetime(dt.year, dt.month, 1, tzinfo=timezone.utc)


def add_months(dt: datetime, months: int) -> datetime:
    year = dt.year + (dt.month - 1 + months) // 12
    month = (dt.month - 1 + months) % 12 + 1
    return datetime(year, month, 1, tzinfo=timezone.utc)


def monthly_windows(months_back: int, end_date: Optional[datetime] = None) -> List[Tuple[str, int, int]]:
    if end_date is None:
        end_date = datetime.now(timezone.utc)
    end_month = month_floor(end_date)
    start_month = add_months(end_month, -months_back + 1)

    windows: List[Tuple[str, int, int]] = []
    current = start_month
    for _ in range(months_back):
        next_month = add_months(current, 1)
        windows.append((current.strftime("%Y-%m"), int(current.timestamp()), int(next_month.timestamp())))
        current = next_month
    return windows


def parse_submission(item: dict, fallback_subreddit: str) -> Optional[Submission]:
    title = item.get("title") or ""
    created = item.get("created_utc") or item.get("created")
    if not title or created is None:
        return None

    try:
        created_utc = int(created)
    except (TypeError, ValueError):
        return None

    permalink = item.get("permalink") or ""
    if permalink and permalink.startswith("/"):
        permalink = "https://www.reddit.com" + permalink

    return Submission(
        subreddit=(item.get("subreddit") or fallback_subreddit).strip(),
        title=title,
        created_utc=created_utc,
        submission_id=item.get("id") or item.get("submission_id") or "",
        permalink=permalink,
    )


def extract_items(payload: dict) -> List[dict]:
    data = payload.get("data", payload)
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        children = data.get("children")
        if isinstance(children, list):
            return [child.get("data", child) for child in children]
        items = data.get("items")
        if isinstance(items, list):
            return items
    return []


def fetch_submissions_for_window(
    subreddit: str,
    after_ts: int,
    before_ts: int,
    *,
    base_url: str = DEFAULT_BASE_URL,
    page_size: int = 100,
    sleep_seconds: float = 0.5,
    max_pages: int = 200,
    timeout: int = 30,
) -> Iterator[Submission]:
    """Fetch submissions from PullPush/Pushshift-compatible archive endpoint."""
    current_after = after_ts
    session = requests.Session()
    session.headers.update({"User-Agent": DEFAULT_USER_AGENT})

    for _ in range(max_pages):
        params = {
            "subreddit": subreddit,
            "after": current_after,
            "before": before_ts,
            "size": page_size,
            "sort": "asc",
            "sort_type": "created_utc",
            "filter": "id,subreddit,title,created_utc,permalink",
        }
        response = session.get(base_url, params=params, timeout=timeout)
        response.raise_for_status()
        items = extract_items(response.json())
        parsed = [s for item in items if (s := parse_submission(item, subreddit)) is not None]

        if not parsed:
            break

        max_created = current_after
        for submission in parsed:
            if after_ts <= submission.created_utc < before_ts:
                yield submission
            max_created = max(max_created, submission.created_utc)

        if len(parsed) < page_size or max_created <= current_after:
            break

        current_after = max_created + 1
        time.sleep(sleep_seconds)


def find_artists_in_title(title: str, patterns: Dict[str, List[re.Pattern[str]]]) -> List[str]:
    title_norm = normalise_text(title)
    matched: List[str] = []
    for artist, artist_patterns in patterns.items():
        if any(pattern.search(title_norm) for pattern in artist_patterns):
            matched.append(artist)
    return matched


def write_counts_csv(output_path: Path, counter: Counter[Tuple[str, str, str]]) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["artist", "subreddit", "month", "mentions_count"])
        writer.writeheader()
        for (artist, subreddit, month), value in sorted(counter.items()):
            writer.writerow({
                "artist": artist,
                "subreddit": subreddit,
                "month": month,
                "mentions_count": value,
            })


def write_raw_csv(output_path: Path, rows: Sequence[MatchRow]) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["artist", "subreddit", "month", "title", "created_utc", "submission_id", "permalink"],
        )
        writer.writeheader()
        for row in rows:
            writer.writerow(row.__dict__)


def write_log_csv(output_path: Path, rows: Sequence[dict]) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["subreddit", "month", "scanned_posts", "matched_artist_mentions", "status", "error"],
        )
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def collect_reddit_title_mentions(
    *,
    artists_file: Path,
    subreddits_file: Path,
    output_counts_csv: Path,
    output_raw_csv: Path,
    output_log_csv: Path,
    months_back: int = 24,
    base_url: str = DEFAULT_BASE_URL,
    page_size: int = 100,
    sleep_seconds: float = 0.5,
    max_pages: int = 200,
    limit_subreddits: int = 0,
) -> None:
    artists = read_lines(artists_file)
    subreddits = read_lines(subreddits_file)
    if limit_subreddits > 0:
        subreddits = subreddits[:limit_subreddits]

    patterns = compile_artist_patterns(artists)
    windows = monthly_windows(months_back)

    counts: Counter[Tuple[str, str, str]] = Counter()
    raw_rows: List[MatchRow] = []
    log_rows: List[dict] = []

    print(f"Artists: {len(artists)}")
    print(f"Subreddits: {len(subreddits)}")
    print(f"Months: {months_back}")
    print(f"Archive endpoint: {base_url}")

    for subreddit in subreddits:
        print(f"\n=== r/{subreddit} ===")
        for month, after_ts, before_ts in windows:
            scanned = 0
            matched_mentions = 0
            status = "ok"
            error = ""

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
                    matched_artists = find_artists_in_title(submission.title, patterns)
                    for artist in matched_artists:
                        counts[(artist, submission.subreddit, month)] += 1
                        matched_mentions += 1
                        raw_rows.append(MatchRow(
                            artist=artist,
                            subreddit=submission.subreddit,
                            month=month,
                            title=submission.title,
                            created_utc=submission.created_utc,
                            submission_id=submission.submission_id,
                            permalink=submission.permalink,
                        ))
            except Exception as exc:  # noqa: BLE001 - log and continue with next window
                status = "error"
                error = str(exc)[:500]
                print(f"  {month}: ERROR - {error}")
            else:
                print(f"  {month}: scanned={scanned}, matches={matched_mentions}")

            log_rows.append({
                "subreddit": subreddit,
                "month": month,
                "scanned_posts": scanned,
                "matched_artist_mentions": matched_mentions,
                "status": status,
                "error": error,
            })

            time.sleep(sleep_seconds)

    write_counts_csv(output_counts_csv, counts)
    write_raw_csv(output_raw_csv, raw_rows)
    write_log_csv(output_log_csv, log_rows)

    print("\nDone.")
    print(f"Counts CSV: {output_counts_csv}")
    print(f"Raw matches CSV: {output_raw_csv}")
    print(f"Log CSV: {output_log_csv}")


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Collect Reddit artist title mentions.")
    parser.add_argument("--artists", type=Path, required=True)
    parser.add_argument("--subreddits", type=Path, required=True)
    parser.add_argument("--out-counts", type=Path, required=True)
    parser.add_argument("--out-raw", type=Path, required=True)
    parser.add_argument("--out-log", type=Path, required=True)
    parser.add_argument("--months-back", type=int, default=24)
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    parser.add_argument("--page-size", type=int, default=100)
    parser.add_argument("--sleep-seconds", type=float, default=0.5)
    parser.add_argument("--max-pages", type=int, default=200)
    parser.add_argument("--limit-subreddits", type=int, default=0)
    return parser


def main() -> None:
    args = build_arg_parser().parse_args()
    collect_reddit_title_mentions(
        artists_file=args.artists,
        subreddits_file=args.subreddits,
        output_counts_csv=args.out_counts,
        output_raw_csv=args.out_raw,
        output_log_csv=args.out_log,
        months_back=args.months_back,
        base_url=args.base_url,
        page_size=args.page_size,
        sleep_seconds=args.sleep_seconds,
        max_pages=args.max_pages,
        limit_subreddits=args.limit_subreddits,
    )


if __name__ == "__main__":
    main()
