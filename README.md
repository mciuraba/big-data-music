# Music Trends: Deezer + Last.fm → Spark → MongoDB

Projekt buduje potok analityczny dla danych muzycznych pobieranych z API Deezer
oraz Last.fm.

```text
Deezer API + Last.fm API
        ↓
Python collectors
        ↓
MongoDB raw collections
        ↓
Apache Spark ETL + analytics
        ↓
MongoDB cleaned / merged / analytics collections
        ↓
Matplotlib output + Streamlit dashboard
```

## Dlaczego Deezer zamiast Spotify?

Deezer udostępnia **publiczne REST API** bez rejestracji aplikacji ani OAuth
dla endpointów chartu i katalogu. Nie wymaga żadnych credentials – wystarczy
dostęp do sieci. Dla porównania, Spotify zamknęło w 2024 r. dostęp do danych
chartu i funkcji audio features dla nowych aplikacji.

## Kolekcje MongoDB

```text
deezer_raw         – surowe dane z Deezer chart API
lastfm_raw         – statystyki Last.fm dla artystów z Deezer
deezer_cleaned     – dane Deezer po ETL (normalizacja, dedup, typy)
lastfm_cleaned     – dane Last.fm po ETL
merged_trends      – złączone dane po artyście i dacie
analytics_results  – wyniki z cross_platform_score i is_viral_candidate
```

## Pola deezer_raw

| Pole           | Opis                                              |
|----------------|---------------------------------------------------|
| track_id       | ID utworu w Deezer                                |
| track_name     | Tytuł utworu                                      |
| artist         | Nazwa artysty                                     |
| genre          | Gatunek (z profilu artysty)                       |
| chart_genre    | Gatunek chartu, z którego pochodzi wpis           |
| deezer_rank    | Pozycja w charcie Deezer (niższa = popularniejsza)|
| nb_fan         | Liczba fanów artysty na Deezer                    |
| nb_album       | Liczba albumów artysty na Deezer                  |
| duration_s     | Czas trwania w sekundach                          |
| bpm            | Tempo (BPM) – dostępne z /track/{id}              |
| gain           | Wzmocnienie audio (dB)                            |
| explicit       | Czy utwór zawiera treści dla dorosłych            |
| preview_url    | URL 30-sekundowego podglądu                       |
| deezer_url     | Link do strony Deezer                             |
| timestamp      | Data pobrania (YYYY-MM-DD)                        |

## Konfiguracja

W pliku `.env` ustaw:

```env
MONGO_URI=mongodb://mongodb:27017
MONGO_DB=music_trends
SPARK_MASTER=local[*]
REGION=PL

# Deezer – brak klucza API, pole zostawić puste lub pominąć
DEEZER_CHART_TRACKS_LIMIT=50
DEEZER_SLEEP_SECONDS=0.3

# Last.fm
LASTFM_API_KEY=twój_klucz_lastfm
LASTFM_TOP_ARTISTS_LIMIT=50
LASTFM_TOP_TRACKS_PER_ARTIST=5
LASTFM_SLEEP_SECONDS=0.25
```

Klucz Last.fm można uzyskać bezpłatnie na https://www.last.fm/api/account/create

## Uruchomienie

```bash
docker compose build
docker compose up -d mongodb
docker compose run --rm app
docker compose up -d dashboard
```

Dashboard będzie dostępny pod:

```text
http://localhost:8501
```

## Szybki test Reddita

Pełne 200 subredditów x 24 miesiące może trwać długo — odpal mały test:

```powershell
$env:REDDIT_LOOKBACK_MONTHS="2"
$env:REDDIT_LIMIT_SUBREDDITS="5"
python scripts/collect_reddit_title_mentions.py
```

```bash
docker compose exec dashboard python scripts/run_reddit_trending_24h.py --limit-subreddits 10 --days-back 7 --n-artists 500
```

## Co robi pipeline?

1. Kolektor Deezer pobiera top tracks dla 9 gatunków z chartu Deezer.
2. Deduplikuje po track_id i wzbogaca każdy utwór o BPM, gain i szczegóły artysty.
3. Kolektor Last.fm pobiera statystyki dla artystów znalezionych w Deezer.
4. Dane surowe są zapisywane w MongoDB (deezer_raw, lastfm_raw).
5. Spark czyści dane i zapisuje deezer_cleaned oraz lastfm_cleaned.
6. Spark łączy źródła po znormalizowanej nazwie artysty i dacie.
7. Spark wylicza cross_platform_score (Deezer 40% + Last.fm listeners 30% + engagement 20% + fans 10%) oraz flagę is_viral_candidate.
8. Wyniki trafiają do analytics_results.
9. Billboard kolektor pobiera dane historyczne Hot 100.
10. Streamlit pokazuje dashboard z rankingiem, metrykami, Reddit trending i Billboard.

## Podgląd wyników

```bash
docker exec -it music_mongodb mongosh
```

```javascript
use music_trends
show collections
db.analytics_results.find().limit(5).pretty()
db.analytics_results.find({is_viral_candidate: true}).limit(5).pretty()
db.deezer_raw.find().limit(3).pretty()
```
