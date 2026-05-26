"""Spark helpers for Reddit title-mention CSV output."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, coalesce, lit, sum as spark_sum


def load_reddit_mentions(
    spark: SparkSession,
    path: str = "data/raw/reddit_artist_title_mentions_monthly.csv",
):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(path)
        .withColumn("mentions_count", col("mentions_count").cast("int"))
    )


def aggregate_artist_monthly(df):
    return (
        df.groupBy("artist", "month")
        .agg(spark_sum("mentions_count").alias("reddit_title_mentions"))
        .orderBy("artist", "month")
    )


def join_reddit_to_artist_monthly(base_df, reddit_artist_monthly_df):
    """Left-join Reddit data into any dataframe that has artist and month columns."""
    return (
        base_df.join(reddit_artist_monthly_df, on=["artist", "month"], how="left")
        .withColumn("reddit_title_mentions", coalesce(col("reddit_title_mentions"), lit(0)))
    )


if __name__ == "__main__":
    spark = SparkSession.builder.appName("reddit-title-mentions-etl").getOrCreate()
    df = load_reddit_mentions(spark)
    aggregate_artist_monthly(df).write.mode("overwrite").option("header", True).csv(
        "data/processed/reddit_artist_monthly_mentions"
    )
    spark.stop()
