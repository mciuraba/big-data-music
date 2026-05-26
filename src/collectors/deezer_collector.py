from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import requests
from pymongo import MongoClient, UpdateOne

from src.config import (
    DEEZER_API_ROOT,
    DEEZER_CHART_TRACKS_LIMIT,
    DEEZER_SLEEP_SECONDS,
    MONGO_DB,
    MONGO_URI,
    REGION,
)


def _get_json(url: str, params: Optional[dict] = None) -> dict:
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    return response.json()


def fetch_deezer_chart_tracks(region: str = REGION, limit: int = DEEZER_CHART_TRACKS_LIMIT) -> List[Dict[str, Any]]:
    """Download chart tracks from Deezer public API."""
    url = f"{DEEZER_API_ROOT}/chart/0/tracks"
    payload = _get_json(url, params={"limit": limit})
    tracks = payload.get("data", [])
    collected_at = datetime.now(timezone.utc).isoformat()

    rows: List[Dict[str, Any]] = []
    for rank, item in enumerate(tracks, start=1):
        artist = item.get("artist") or {}
        album = item.get("album") or {}
        rows.append(
            {
                "source": "deezer",
                "region": region,
                "chart_rank": rank,
                "track_id": item.get("id"),
                "track_title": item.get("title"),
                "track_title_short": item.get("title_short"),
                "artist_id": artist.get("id"),
                "artist": artist.get("name"),
                "album_id": album.get("id"),
                "album_title": album.get("title"),
                "duration": item.get("duration"),
                "explicit_lyrics": item.get("explicit_lyrics"),
                "link": item.get("link"),
                "preview": item.get("preview"),
                "collected_at": collected_at,
            }
        )
    return rows


def fetch_artist_details(artist_id: int) -> Dict[str, Any]:
    url = f"{DEEZER_API_ROOT}/artist/{artist_id}"
    data = _get_json(url)
    time.sleep(DEEZER_SLEEP_SECONDS)
    return data


def collect_deezer() -> List[Dict[str, Any]]:
    """Collect Deezer chart data and upsert it into MongoDB."""
    tracks = fetch_deezer_chart_tracks()

    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]

    if tracks:
        operations = [
            UpdateOne(
                {"track_id": row["track_id"], "collected_at": row["collected_at"]},
                {"$set": row},
                upsert=True,
            )
            for row in tracks
        ]
        db.deezer_tracks.bulk_write(operations)

    artist_ids = sorted({row.get("artist_id") for row in tracks if row.get("artist_id")})
    artist_docs = []
    for artist_id in artist_ids:
        try:
            details = fetch_artist_details(int(artist_id))
            if details:
                details["source"] = "deezer"
                details["collected_at"] = datetime.now(timezone.utc).isoformat()
                artist_docs.append(details)
        except Exception as exc:  # noqa: BLE001
            print(f"[Deezer] Could not fetch artist {artist_id}: {exc}")

    if artist_docs:
        db.deezer_artists.bulk_write(
            [UpdateOne({"id": doc.get("id")}, {"$set": doc}, upsert=True) for doc in artist_docs]
        )

    print(f"[Deezer] Saved {len(tracks)} chart tracks and {len(artist_docs)} artist profiles.")
    return tracks


if __name__ == "__main__":
    collect_deezer()
