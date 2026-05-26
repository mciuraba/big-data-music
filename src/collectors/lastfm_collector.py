from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any, Dict, List

import requests
from pymongo import MongoClient, UpdateOne

from src.config import (
    LASTFM_API_KEY,
    LASTFM_API_ROOT,
    LASTFM_SLEEP_SECONDS,
    LASTFM_TOP_ARTISTS_LIMIT,
    LASTFM_TOP_TRACKS_PER_ARTIST,
    MONGO_DB,
    MONGO_URI,
)


def _call_lastfm(method: str, **params: Any) -> dict:
    if not LASTFM_API_KEY:
        raise RuntimeError("LASTFM_API_KEY is empty. Add it to .env to collect Last.fm data.")

    request_params = {
        "method": method,
        "api_key": LASTFM_API_KEY,
        "format": "json",
        **params,
    }
    response = requests.get(LASTFM_API_ROOT, params=request_params, timeout=30)
    response.raise_for_status()
    time.sleep(LASTFM_SLEEP_SECONDS)
    return response.json()


def fetch_top_artists(limit: int = LASTFM_TOP_ARTISTS_LIMIT) -> List[Dict[str, Any]]:
    payload = _call_lastfm("chart.gettopartists", limit=limit)
    artists = payload.get("artists", {}).get("artist", [])
    collected_at = datetime.now(timezone.utc).isoformat()
    rows = []
    for rank, artist in enumerate(artists, start=1):
        rows.append(
            {
                "source": "lastfm",
                "rank": rank,
                "artist": artist.get("name"),
                "mbid": artist.get("mbid"),
                "listeners": int(artist.get("listeners", 0) or 0),
                "playcount": int(artist.get("playcount", 0) or 0),
                "url": artist.get("url"),
                "collected_at": collected_at,
            }
        )
    return rows


def fetch_top_tracks_for_artist(artist_name: str, limit: int = LASTFM_TOP_TRACKS_PER_ARTIST) -> List[Dict[str, Any]]:
    payload = _call_lastfm("artist.gettoptracks", artist=artist_name, limit=limit)
    tracks = payload.get("toptracks", {}).get("track", [])
    collected_at = datetime.now(timezone.utc).isoformat()
    rows = []
    for rank, track in enumerate(tracks, start=1):
        rows.append(
            {
                "source": "lastfm",
                "artist": artist_name,
                "rank": rank,
                "track": track.get("name"),
                "listeners": int(track.get("listeners", 0) or 0),
                "playcount": int(track.get("playcount", 0) or 0),
                "url": track.get("url"),
                "collected_at": collected_at,
            }
        )
    return rows


def collect_lastfm() -> List[Dict[str, Any]]:
    """Collect Last.fm top artists and their top tracks into MongoDB."""
    try:
        artists = fetch_top_artists()
    except RuntimeError as exc:
        print(f"[Last.fm] Skipped: {exc}")
        return []

    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]

    if artists:
        db.lastfm_artists.bulk_write(
            [UpdateOne({"artist": row["artist"], "collected_at": row["collected_at"]}, {"$set": row}, upsert=True) for row in artists]
        )

    tracks: List[Dict[str, Any]] = []
    for artist in artists:
        name = artist.get("artist")
        if not name:
            continue
        try:
            tracks.extend(fetch_top_tracks_for_artist(name))
        except Exception as exc:  # noqa: BLE001
            print(f"[Last.fm] Could not fetch tracks for {name}: {exc}")

    if tracks:
        db.lastfm_tracks.bulk_write(
            [UpdateOne({"artist": row["artist"], "track": row["track"], "collected_at": row["collected_at"]}, {"$set": row}, upsert=True) for row in tracks]
        )

    print(f"[Last.fm] Saved {len(artists)} artists and {len(tracks)} tracks.")
    return artists


if __name__ == "__main__":
    collect_lastfm()
