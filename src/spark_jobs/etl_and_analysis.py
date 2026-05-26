from __future__ import annotations

from pathlib import Path
from typing import List

import pandas as pd
from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, coalesce, lit, sum as spark_sum, to_date, date_format

from src.config import MONGO_DB, MONGO_URI, OUTPUT_DIR, PROCESSED_DIR, SPARK_MASTER
from src.spark_jobs.reddit_etl import aggregate_artist_monthly, load_reddit_mentions


def create_spark(app_name: str = "music-trends-etl") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .master(SPARK_MASTER)
        .getOrCreate()
    )


def _mongo_collection_to_pandas(collection_name: str) -> pd.DataFrame:
    client = MongoClient(MONGO_URI)
    docs: List[dict] = list(client[MONGO_DB][collection_name].find({}))
    for doc in docs:
        doc.pop("_id", None)
    return pd.DataFrame(docs)


def _safe_spark_df(spark: SparkSession, pdf: pd.DataFrame, schema_cols: list[str]):
    if pdf.empty:
        pdf = pd.DataFrame(columns=schema_cols)
    return spark.createDataFrame(pdf.astype(str))


def run_etl_and_analysis() -> None:
    spark = create_spark()

    deezer_pdf = _mongo_collection_to_pandas("deezer_tracks")
    lastfm_pdf = _mongo_collection_to_pandas("lastfm_artists")

    deezer = _safe_spark_df(
        spark,
        deezer_pdf,
        ["artist", "track_title", "chart_rank", "duration", "collected_at"],
    )
    lastfm = _safe_spark_df(
        spark,
        lastfm_pdf,
        ["artist", "listeners", "playcount", "rank", "collected_at"],
    )

    deezer_clean = (
        deezer
        .withColumn("chart_rank", col("chart_rank").cast("int"))
        .withColumn("duration", col("duration").cast("int"))
        .withColumn("month", date_format(to_date(col("collected_at")), "yyyy-MM"))
        .select("artist", "track_title", "chart_rank", "duration", "month")
    )

    lastfm_clean = (
        lastfm
        .withColumn("listeners", col("listeners").cast("long"))
        .withColumn("playcount", col("playcount").cast("long"))
        .withColumn("lastfm_rank", col("rank").cast("int"))
        .select("artist", "listeners", "playcount", "lastfm_rank")
    )

    artist_summary = (
        deezer_clean
        .groupBy("artist", "month")
        .agg(
            spark_sum(lit(1)).alias("deezer_chart_tracks"),
            spark_sum(coalesce(col("duration"), lit(0))).alias("total_chart_duration"),
        )
    )

    lastfm_artist = (
        lastfm_clean
        .groupBy("artist")
        .agg(
            spark_sum(coalesce(col("listeners"), lit(0))).alias("lastfm_listeners"),
            spark_sum(coalesce(col("playcount"), lit(0))).alias("lastfm_playcount"),
        )
    )

    final_df = artist_summary.join(lastfm_artist, on="artist", how="left")

    reddit_csv = Path("data/raw/reddit_artist_title_mentions_monthly.csv")
    if reddit_csv.exists():
        reddit_raw = load_reddit_mentions(spark, str(reddit_csv))
        reddit_artist_monthly = aggregate_artist_monthly(reddit_raw)
        final_df = (
            final_df.join(reddit_artist_monthly, on=["artist", "month"], how="left")
            .withColumn("reddit_title_mentions", coalesce(col("reddit_title_mentions"), lit(0)))
        )
    else:
        final_df = final_df.withColumn("reddit_title_mentions", lit(0))

    final_df = final_df.fillna({"lastfm_listeners": 0, "lastfm_playcount": 0})
    final_df = final_df.withColumn(
        "engagement_score",
        coalesce(col("lastfm_playcount"), lit(0))
        + coalesce(col("reddit_title_mentions"), lit(0)) * lit(100)
        + coalesce(col("deezer_chart_tracks"), lit(0)) * lit(1000),
    )

    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    final_path = PROCESSED_DIR / "artist_monthly_summary"
    final_df.coalesce(1).write.mode("overwrite").option("header", True).csv(str(final_path))

    pdf = final_df.orderBy(col("engagement_score").desc()).toPandas()
    pdf.to_csv(OUTPUT_DIR / "artist_summary.csv", index=False)

    print(f"[Spark] Saved processed Spark output to {final_path}")
    print(f"[Spark] Saved dashboard CSV to {OUTPUT_DIR / 'artist_summary.csv'}")
    spark.stop()


if __name__ == "__main__":
    run_etl_and_analysis()
