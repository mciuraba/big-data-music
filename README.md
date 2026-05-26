# Music Trends Spark Mongo - gotowy projekt z Redditem

Projekt pobiera i analizuje dane z:

- Deezer - publiczne chart tracks,
- Last.fm - top artists i top tracks, jeśli podasz `LASTFM_API_KEY`,
- Reddit - wzmianki o 50 artystach w tytułach postów z 200 subredditów muzycznych z ostatnich 24 miesięcy.

## Najważniejsze pliki Reddita

```text
data/input/artists_50.txt
data/input/music_subreddits_top200.txt
scripts/collect_reddit_title_mentions.py
src/collectors/reddit_title_mentions_collector.py
src/spark_jobs/reddit_etl.py
```

Główny plik wynikowy Reddita:

```text
data/raw/reddit_artist_title_mentions_monthly.csv
```

Kolumny:

```text
artist,subreddit,month,mentions_count
```

## Uruchomienie lokalnie

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
python scripts/collect_reddit_title_mentions.py
python src/run_pipeline.py
```

Na Linux/Mac:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python scripts/collect_reddit_title_mentions.py
python src/run_pipeline.py
```

## Uruchomienie przez Docker

```bash
docker compose up -d --build
```

Collector Reddita:

```bash
docker compose exec dashboard python scripts/collect_reddit_title_mentions.py
```

Cały pipeline:

```bash
docker compose exec dashboard python src/run_pipeline.py
```

Albo Reddit + pipeline po kolei:

```bash
docker compose exec dashboard python scripts/run_pipeline_with_reddit.py
```

Dashboard:

```text
http://localhost:8501
```

## Szybki test Reddita

Pełne 200 subredditów x 24 miesiące może trwać długo, więc najpierw możesz odpalić mały test.

PowerShell:

```powershell
$env:REDDIT_LOOKBACK_MONTHS="2"
$env:REDDIT_LIMIT_SUBREDDITS="5"
python scripts/collect_reddit_title_mentions.py
```

CMD:

```cmd
set REDDIT_LOOKBACK_MONTHS=2
set REDDIT_LIMIT_SUBREDDITS=5
python scripts/collect_reddit_title_mentions.py
```

Docker:

```bash
docker compose exec -e REDDIT_LOOKBACK_MONTHS=2 -e REDDIT_LIMIT_SUBREDDITS=5 dashboard python scripts/collect_reddit_title_mentions.py
```

## Last.fm

Jeżeli nie ustawisz `LASTFM_API_KEY`, etap Last.fm zostanie pominięty, a projekt nadal przejdzie dalej.

W `.env` możesz dodać:

```text
LASTFM_API_KEY=twoj_klucz
```

## Wyniki

```text
output/artist_summary.csv
output/top_artists_score.png
output/reddit_mentions.png
output/popularity_vs_listeners.png
data/processed/artist_monthly_summary/
```
