import os
import time
from datetime import date
from typing import Any

import requests
from pymongo import ASCENDING, MongoClient

DEEZER_API_ROOT = os.getenv('DEEZER_API_ROOT', 'https://api.deezer.com')
MONGO_URI = os.getenv('MONGO_URI', 'mongodb://localhost:27017')
MONGO_DB = os.getenv('MONGO_DB', 'music_trends')
REGION = os.getenv('REGION', 'PL')
DEEZER_SLEEP_SECONDS = float(os.getenv('DEEZER_SLEEP_SECONDS', '0.3'))

GENRE_IDS = {
    'all':         0,
    'pop':         132,
    'rap_hip_hop': 116,
    'dance':       113,
    'electro':     106,
    'rock':        152,
    'r_b':         165,
    'latin':       67,
    'indie':       85,
}

CHART_TRACKS_LIMIT = int(os.getenv('DEEZER_CHART_TRACKS_LIMIT', '50'))

USER_AGENT = 'music-trends-spark-mongo/1.0 student-project'

SESSION = requests.Session()
SESSION.headers.update({'User-Agent': USER_AGENT})


def _get(path: str, params: dict | None = None) -> Any:
    url = f'{DEEZER_API_ROOT}{path}'
    resp = SESSION.get(url, params=params or {}, timeout=20)
    resp.raise_for_status()
    data = resp.json()
    if isinstance(data, dict) and 'error' in data:
        err = data['error']
        raise RuntimeError(f"Deezer API error {err.get('code')}: {err.get('message')}")
    time.sleep(DEEZER_SLEEP_SECONDS)
    return data


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _safe_float(value: Any, default: float | None = None) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _fetch_chart_tracks(genre_id: int = 0, limit: int = CHART_TRACKS_LIMIT) -> list[dict]:
    data = _get(f'/chart/{genre_id}/tracks', params={'limit': limit})
    return data.get('data', []) or []


def _fetch_chart_artists(limit: int = 25) -> list[dict]:
    data = _get('/chart/0/artists', params={'limit': limit})
    return data.get('data', []) or []


def _fetch_track_details(track_id: int) -> dict:
    try:
        return _get(f'/track/{track_id}') or {}
    except Exception as exc:
        print(f'  Track details unavailable for id={track_id}: {exc}')
        return {}


def _fetch_artist_details(artist_id: int, cache: dict) -> dict:
    if artist_id in cache:
        return cache[artist_id]
    try:
        details = _get(f'/artist/{artist_id}') or {}
        cache[artist_id] = details
    except Exception as exc:
        print(f'  Artist details unavailable for id={artist_id}: {exc}')
        cache[artist_id] = {}
    return cache[artist_id]


def collect_deezer_data(reset: bool = True) -> int:
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]

    if reset:
        for col in [
            'deezer_raw', 'lastfm_raw', 'deezer_cleaned', 'lastfm_cleaned',
            'merged_trends', 'analytics_results',
        ]:
            db[col].drop()
        print('  Dropped existing collections.')

    today = str(date.today())
    seen_ids: set[int] = set()
    artist_cache: dict[int, dict] = {}
    docs: list[dict] = []

    raw_tracks: list[tuple[dict, str]] = []
    for genre_label, genre_id in GENRE_IDS.items():
        print(f'  Fetching Deezer chart for genre={genre_label} (id={genre_id})...')
        try:
            tracks = _fetch_chart_tracks(genre_id, limit=CHART_TRACKS_LIMIT)
            print(f'    Got {len(tracks)} tracks')
            for t in tracks:
                raw_tracks.append((t, genre_label))
        except Exception as exc:
            print(f'    Skipped genre {genre_label}: {exc}')

    unique_tracks: list[tuple[dict, str]] = []
    for track, genre_label in raw_tracks:
        tid = track.get('id')
        if tid and tid not in seen_ids:
            seen_ids.add(tid)
            unique_tracks.append((track, genre_label))

    print(f'  Unique tracks after dedup: {len(unique_tracks)}')

    for i, (track, genre_label) in enumerate(unique_tracks, start=1):
        track_id = track.get('id')
        artist_obj = track.get('artist', {}) or {}
        album_obj = track.get('album', {}) or {}
        artist_id = artist_obj.get('id')

        details = _fetch_track_details(track_id)

        artist_details = {}
        if artist_id:
            artist_details = _fetch_artist_details(artist_id, artist_cache)

        artist_genres = artist_details.get('genres', {})
        genre_data = artist_genres.get('data', []) if isinstance(artist_genres, dict) else []
        primary_genre = genre_data[0].get('name', genre_label) if genre_data else genre_label

        doc = {
            'source': 'deezer_api',
            'track_id': track_id,
            'track_name': track.get('title') or details.get('title'),
            'artist': artist_obj.get('name') or artist_details.get('name'),
            'artist_id': artist_id,
            'album': album_obj.get('title') or details.get('album', {}).get('title') if isinstance(details.get('album'), dict) else None,
            'genre': primary_genre,
            'chart_genre': genre_label,
            'deezer_rank': _safe_int(details.get('rank') or track.get('rank')),
            'nb_fan': _safe_int(artist_details.get('nb_fan')),
            'nb_album': _safe_int(artist_details.get('nb_album')),
            'duration_s': _safe_int(details.get('duration') or track.get('duration')),
            'bpm': _safe_float(details.get('bpm')),
            'gain': _safe_float(details.get('gain')),
            'explicit': bool(details.get('explicit_lyrics') or track.get('explicit_lyrics')),
            'preview_url': track.get('preview') or details.get('preview'),
            'deezer_url': track.get('link') or details.get('link'),
            'timestamp': today,
        }
        docs.append(doc)

        if i % 20 == 0:
            print(f'  Processed {i}/{len(unique_tracks)} tracks...')

    if not docs:
        raise RuntimeError(
            'Deezer API nie zwróciło żadnych danych. '
            'Sprawdź połączenie sieciowe i dostępność api.deezer.com.'
        )

    db.deezer_raw.insert_many(docs)
    db.deezer_raw.create_index([('track_id', ASCENDING), ('timestamp', ASCENDING)])
    db.deezer_raw.create_index([('artist', ASCENDING), ('timestamp', ASCENDING)])
    db.deezer_raw.create_index([('deezer_rank', ASCENDING)])

    ranks = [d['deezer_rank'] for d in docs if d['deezer_rank'] > 0]
    print(f'Inserted {len(docs)} Deezer records into deezer_raw')
    if ranks:
        print(f'  deezer_rank range: {min(ranks)} – {max(ranks)}, avg: {sum(ranks)/len(ranks):.0f}')

    return len(docs)


if __name__ == '__main__':
    collect_deezer_data(reset=True)
