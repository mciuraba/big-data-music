from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.config import (  # noqa: E402
    ARTISTS_FILE,
    MUSIC_SUBREDDITS_FILE,
    REDDIT_ARCHIVE_BASE_URL,
    REDDIT_LIMIT_SUBREDDITS,
    REDDIT_LOOKBACK_MONTHS,
    REDDIT_MAX_PAGES_PER_WINDOW,
    REDDIT_MONTHLY_COUNTS_CSV,
    REDDIT_PAGE_SIZE,
    REDDIT_RAW_MATCHES_CSV,
    REDDIT_RUN_LOG_CSV,
    REDDIT_SLEEP_SECONDS,
)
from src.collectors.reddit_title_mentions_collector import collect_reddit_title_mentions  # noqa: E402


if __name__ == "__main__":
    collect_reddit_title_mentions(
        artists_file=ARTISTS_FILE,
        subreddits_file=MUSIC_SUBREDDITS_FILE,
        output_counts_csv=REDDIT_MONTHLY_COUNTS_CSV,
        output_raw_csv=REDDIT_RAW_MATCHES_CSV,
        output_log_csv=REDDIT_RUN_LOG_CSV,
        months_back=REDDIT_LOOKBACK_MONTHS,
        base_url=REDDIT_ARCHIVE_BASE_URL,
        page_size=REDDIT_PAGE_SIZE,
        sleep_seconds=REDDIT_SLEEP_SECONDS,
        max_pages=REDDIT_MAX_PAGES_PER_WINDOW,
        limit_subreddits=REDDIT_LIMIT_SUBREDDITS,
    )
