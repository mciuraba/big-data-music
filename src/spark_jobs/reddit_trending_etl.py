"""Spark ETL: aggregate Reddit 24h raw mentions into a ranked artist leaderboard.

Steps:
1. Read data/raw/reddit_trending_24h_raw.csv produced by the collector.
2. Count mentions per artist across all subreddits.
3. Sort descending, assign rank (1 = most mentioned).
4. Write ranking CSV to data/output/reddit_artist_ranking_24h.csv.
5. Upsert ranking into MongoDB collection reddit_artist_ranking_24h.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, count, lit, row_number
from pymongo import MongoClient

from src.config import (
    MONGO_DB,
    MONGO_URI,
    REDDIT_TRENDING_24H_OUTPUT_CSV,
    REDDIT_TRENDING_24H_RAW_CSV,
    SPARK_MASTER,
)


def run_reddit_trending_etl(
    raw_csv: Path = REDDIT_TRENDING_24H_RAW_CSV,
    output_csv: Path = REDDIT_TRENDING_24H_OUTPUT_CSV,
) -> None:
    if not raw_csv.exists():
        raise FileNotFoundError(
            f"Raw CSV not found: {raw_csv}. Run the collector first."
        )

    spark = (
        SparkSession.builder
        .appName("reddit-trending-24h-etl")
        .master(SPARK_MASTER)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(raw_csv))
    )

    # coalesce(1) before the window avoids the "no partition defined" Spark warning.
    # The aggregated result is at most N_artists rows so single-partition is fine.
    window = Window.orderBy(col("mention_count").desc())

    ranking = (
        df.groupBy("artist")
        .agg(count("*").alias("mention_count"))
        .coalesce(1)
        .withColumn("rank", row_number().over(window))
        .withColumn("collected_at", lit(datetime.now(timezone.utc).isoformat()))
        .select("rank", "artist", "mention_count", "collected_at")
        .orderBy("rank")
    )

    output_csv.parent.mkdir(parents=True, exist_ok=True)
    pdf = ranking.toPandas()
    pdf["mention_count"] = pdf["mention_count"].astype(int)
    pdf["rank"] = pdf["rank"].astype(int)

    pdf.to_csv(output_csv, index=False)
    print(f"[Spark] Ranking CSV saved to {output_csv} ({len(pdf)} artists)")

    docs = pdf.to_dict("records")
    try:
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
        client.server_info()  # force connection check
        db = client[MONGO_DB]
        db.reddit_artist_ranking_24h.drop()
        if docs:
            db.reddit_artist_ranking_24h.insert_many(docs)
            db.reddit_artist_ranking_24h.create_index("rank")
            db.reddit_artist_ranking_24h.create_index("artist")
        print(f"[MongoDB] Saved {len(docs)} documents to reddit_artist_ranking_24h")
    except Exception as exc:  # noqa: BLE001
        print(f"[MongoDB] WARNING: Could not save to MongoDB ({exc})")
        print(f"[MongoDB] CSV output is still available at {output_csv}")

    spark.stop()


if __name__ == "__main__":
    run_reddit_trending_etl()
