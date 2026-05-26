import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parents[1]
OUTPUT_DIR = BASE_DIR / 'output'
OUTPUT_DIR.mkdir(exist_ok=True)

DATA_DIR = BASE_DIR / 'data'
INPUT_DIR = DATA_DIR / 'input'
RAW_DIR = DATA_DIR / 'raw'
PROCESSED_DIR = DATA_DIR / 'processed'

DATA_OUTPUT_DIR = DATA_DIR / 'output'

for directory in (DATA_DIR, INPUT_DIR, RAW_DIR, PROCESSED_DIR, OUTPUT_DIR, DATA_OUTPUT_DIR):
    directory.mkdir(parents=True, exist_ok=True)

MONGO_URI = os.getenv('MONGO_URI', 'mongodb://localhost:27017')
MONGO_DB = os.getenv('MONGO_DB', 'music_trends')
SPARK_MASTER = os.getenv('SPARK_MASTER', 'local[*]')
REGION = os.getenv('REGION', 'PL')

# Deezer API (publiczne, bez klucza)
DEEZER_API_ROOT = os.getenv('DEEZER_API_ROOT', 'https://api.deezer.com')
DEEZER_SLEEP_SECONDS = float(os.getenv('DEEZER_SLEEP_SECONDS', '0.3'))
DEEZER_CHART_TRACKS_LIMIT = int(os.getenv('DEEZER_CHART_TRACKS_LIMIT', '50'))

# Last.fm API
LASTFM_API_KEY = os.getenv('LASTFM_API_KEY', '')
LASTFM_API_ROOT = os.getenv('LASTFM_API_ROOT', 'https://ws.audioscrobbler.com/2.0/')
LASTFM_TOP_ARTISTS_LIMIT = int(os.getenv('LASTFM_TOP_ARTISTS_LIMIT', '50'))
LASTFM_TOP_TRACKS_PER_ARTIST = int(os.getenv('LASTFM_TOP_TRACKS_PER_ARTIST', '5'))
LASTFM_SLEEP_SECONDS = float(os.getenv('LASTFM_SLEEP_SECONDS', '0.25'))

# Reddit / PullPush-compatible Reddit archive
ARTISTS_FILE = INPUT_DIR / 'artists_50.txt'
MUSIC_SUBREDDITS_FILE = INPUT_DIR / 'music_subreddits_top200.txt'
REDDIT_MONTHLY_COUNTS_CSV = RAW_DIR / 'reddit_artist_title_mentions_monthly.csv'
REDDIT_RAW_MATCHES_CSV = RAW_DIR / 'reddit_artist_title_mentions_raw.csv'
REDDIT_RUN_LOG_CSV = RAW_DIR / 'reddit_collection_log.csv'
REDDIT_ARCHIVE_BASE_URL = os.getenv('REDDIT_ARCHIVE_BASE_URL', 'https://api.pullpush.io/reddit/search/submission/')
REDDIT_LOOKBACK_MONTHS = int(os.getenv('REDDIT_LOOKBACK_MONTHS', '24'))
REDDIT_SLEEP_SECONDS = float(os.getenv('REDDIT_SLEEP_SECONDS', '0.5'))
REDDIT_PAGE_SIZE = int(os.getenv('REDDIT_PAGE_SIZE', '100'))
REDDIT_MAX_PAGES_PER_WINDOW = int(os.getenv('REDDIT_MAX_PAGES_PER_WINDOW', '200'))
# Empty or 0 = all subreddits from file. Useful for quick tests.
REDDIT_LIMIT_SUBREDDITS = int(os.getenv('REDDIT_LIMIT_SUBREDDITS', '0') or '0')

# Reddit trending 24h
REDDIT_TRENDING_24H_RAW_CSV = RAW_DIR / 'reddit_trending_24h_raw.csv'
REDDIT_TRENDING_24H_OUTPUT_CSV = DATA_OUTPUT_DIR / 'reddit_artist_ranking_24h.csv'
LASTFM_TOP_ARTISTS_FOR_REDDIT = int(os.getenv('LASTFM_TOP_ARTISTS_FOR_REDDIT', '3000'))

SPARK_MONGO_CONNECTOR = 'org.mongodb.spark:mongo-spark-connector_2.12:10.3.0'
