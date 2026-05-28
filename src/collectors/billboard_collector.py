"""
billboard_collector.py
----------------------
Pobiera dane historyczne Billboard Hot 100 z GitHub i zapisuje do MongoDB.
Dane są statyczne (historyczne), więc domyślnie pomija pobieranie jeśli
kolekcja już istnieje (chyba że reset=True).
"""

import os

import requests
from pymongo import MongoClient, ASCENDING

BILLBOARD_URL = "https://raw.githubusercontent.com/mhollingshead/billboard-hot-100/main/all.json"

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "music_trends")
COLLECTION = "billboard_raw"


def collect_billboard_data(reset: bool = False) -> None:
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    col = db[COLLECTION]

    if not reset and col.estimated_document_count() > 0:
        print(f"  billboard_raw already populated ({col.estimated_document_count()} docs). Skipping. Use reset=True to re-fetch.")
        client.close()
        return

    if reset:
        col.drop()
        print("  Dropped existing billboard_raw collection.")

    print(f"  Fetching Billboard Hot 100 data from GitHub...")
    response = requests.get(BILLBOARD_URL, timeout=120)
    response.raise_for_status()
    weeks = response.json()
    print(f"  Downloaded {len(weeks)} weeks of chart data.")

    docs = []
    for week in weeks:
        date = week["date"]
        year = int(date[:4])
        month = int(date[5:7])
        decade = (year // 10) * 10

        for entry in week["data"]:
            docs.append({
                "date": date,
                "year": year,
                "month": month,
                "decade": decade,
                "song": entry.get("song"),
                "artist": entry.get("artist"),
                "this_week": entry.get("this_week"),
                "last_week": entry.get("last_week"),
                "peak_position": entry.get("peak_position"),
                "weeks_on_chart": entry.get("weeks_on_chart"),
            })

    # Batch insert
    BATCH = 10_000
    for i in range(0, len(docs), BATCH):
        col.insert_many(docs[i : i + BATCH])

    col.create_index([("date", ASCENDING)])
    col.create_index([("artist", ASCENDING)])
    col.create_index([("year", ASCENDING)])

    print(f"  Inserted {len(docs)} records into billboard_raw.")
    client.close()


if __name__ == "__main__":
    collect_billboard_data(reset=True)