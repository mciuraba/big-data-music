import time
from datetime import date
from typing import Any

import requests
from pymongo import ASCENDING, MongoClient

from src.config import (
    LASTFM_API_KEY,
    LASTFM_API_ROOT,
    LASTFM_SLEEP_SECONDS,
    LASTFM_TOP_ARTISTS_LIMIT,
    LASTFM_TOP_TRACKS_PER_ARTIST,
    MONGO_DB,
    MONGO_URI,
)

USER_AGENT = 'music-trends-spark-mongo/1.0 student-project'


def _require_api_key() -> None:
    if not LASTFM_API_KEY:
        raise RuntimeError('LASTFM_API_KEY is not set in .env')


def _lastfm_get(method: str, **params: Any) -> dict[str, Any]:
    _require_api_key()
    query = {
        'method': method,
        'api_key': LASTFM_API_KEY,
        'format': 'json',
        **params,
    }
    response = requests.get(
        LASTFM_API_ROOT,
        params=query,
        headers={'User-Agent': USER_AGENT},
        timeout=20,
    )
    response.raise_for_status()
    data = response.json()
    if 'error' in data:
        raise RuntimeError(f"Last.fm API error {data.get('error')}: {data.get('message')}")
    time.sleep(LASTFM_SLEEP_SECONDS)
    return data


def _as_int(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def fetch_top_artists(limit: int = LASTFM_TOP_ARTISTS_LIMIT) -> list[dict[str, Any]]:
    data = _lastfm_get('chart.getTopArtists', limit=limit, page=1)
    artists = data.get('artists', {}).get('artist', []) or []
    result = []
    for rank, artist in enumerate(artists, start=1):
        result.append({
            'artist_rank': rank,
            'artist': artist.get('name'),
            'artist_mbid': artist.get('mbid'),
            'artist_url': artist.get('url'),
            'artist_listeners': _as_int(artist.get('listeners')),
            'artist_playcount': _as_int(artist.get('playcount')),
        })
    return result


def fetch_artist_info(artist_name: str, rank: int | None = None) -> dict[str, Any]:
    data = _lastfm_get('artist.getInfo', artist=artist_name)
    artist = data.get('artist', {}) or {}
    stats = artist.get('stats', {}) or {}
    return {
        'artist_rank': rank,
        'artist': artist.get('name') or artist_name,
        'artist_mbid': artist.get('mbid'),
        'artist_url': artist.get('url'),
        'artist_listeners': _as_int(stats.get('listeners')),
        'artist_playcount': _as_int(stats.get('playcount')),
    }


def fetch_artist_top_tracks(artist_name: str, limit: int = LASTFM_TOP_TRACKS_PER_ARTIST) -> list[dict[str, Any]]:
    data = _lastfm_get('artist.getTopTracks', artist=artist_name, limit=limit, page=1)
    tracks = data.get('toptracks', {}).get('track', []) or []
    result = []
    for rank, track in enumerate(tracks, start=1):
        result.append({
            'track_rank': rank,
            'track_name': track.get('name'),
            'track_mbid': track.get('mbid'),
            'track_url': track.get('url'),
            'lastfm_listeners': _as_int(track.get('listeners')),
            'lastfm_playcount': _as_int(track.get('playcount')),
        })
    return result


def _deezer_artists_from_mongo(db) -> list[str]:
    artists = db.deezer_raw.distinct('artist')
    return sorted({artist for artist in artists if artist})


def collect_lastfm_data(reset: bool = True, use_deezer_artists: bool = True) -> int:
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]

    if reset:
        for col in [
            'lastfm_raw', 'deezer_raw', 'deezer_cleaned', 'lastfm_cleaned',
            'merged_trends', 'analytics_results'
        ]:
            db[col].drop()

    collected_at = str(date.today())
    docs = []
    if use_deezer_artists:
        artist_names = _deezer_artists_from_mongo(db)[:LASTFM_TOP_ARTISTS_LIMIT]
        artists = []
        for rank, artist_name in enumerate(artist_names, start=1):
            try:
                artists.append(fetch_artist_info(artist_name, rank=rank))
            except Exception as exc:
                print(f'  Last.fm artist info skipped for "{artist_name}": {exc}')
    else:
        artists = fetch_top_artists(LASTFM_TOP_ARTISTS_LIMIT)

    for artist in artists:
        artist_name = artist['artist']
        if not artist_name:
            continue
        print(f"  Last.fm artist {artist['artist_rank']:02d}: {artist_name}")
        try:
            tracks = fetch_artist_top_tracks(artist_name, LASTFM_TOP_TRACKS_PER_ARTIST)
        except Exception as exc:
            print(f'    skipped top tracks: {exc}')
            tracks = []

        for track in tracks:
            docs.append({
                'source': 'lastfm_api',
                'timestamp': collected_at,
                **artist,
                **track,
            })

    if docs:
        db.lastfm_raw.insert_many(docs)

    db.lastfm_raw.create_index([('artist', ASCENDING), ('track_name', ASCENDING)])
    db.lastfm_raw.create_index([('artist_rank', ASCENDING), ('track_rank', ASCENDING)])
    db.lastfm_raw.create_index([('timestamp', ASCENDING)])

    print(f'Inserted {len(docs)} Last.fm records into lastfm_raw')
    return len(docs)


if __name__ == '__main__':
    collect_lastfm_data(reset=True)
