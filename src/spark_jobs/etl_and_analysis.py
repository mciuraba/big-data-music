import os
import re

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType
from pymongo import MongoClient

MONGO_URI = os.getenv('MONGO_URI', 'mongodb://mongodb:27017')
MONGO_DB = os.getenv('MONGO_DB', 'music_trends')
SPARK_MASTER = os.getenv('SPARK_MASTER', 'local[*]')
SPARK_MONGO_CONNECTOR = 'org.mongodb.spark:mongo-spark-connector_2.12:10.3.0'


def _normalize_artist(col):
    return F.regexp_replace(F.lower(F.trim(col)), r'[^a-z0-9 ]', '')


def _read_mongo(spark: SparkSession, collection: str):
    return (
        spark.read
        .format('mongodb')
        .option('spark.mongodb.read.connection.uri', MONGO_URI)
        .option('spark.mongodb.read.database', MONGO_DB)
        .option('spark.mongodb.read.collection', collection)
        .load()
    )


def _write_mongo(df, collection: str) -> None:
    (
        df.write
        .format('mongodb')
        .mode('overwrite')
        .option('spark.mongodb.write.connection.uri', MONGO_URI)
        .option('spark.mongodb.write.database', MONGO_DB)
        .option('spark.mongodb.write.collection', collection)
        .save()
    )


def _clean_deezer(spark: SparkSession):
    df = _read_mongo(spark, 'deezer_raw')

    df = (
        df
        .withColumn('deezer_rank', F.col('deezer_rank').cast(IntegerType()))
        .withColumn('nb_fan', F.col('nb_fan').cast(IntegerType()))
        .withColumn('nb_album', F.col('nb_album').cast(IntegerType()))
        .withColumn('duration_s', F.col('duration_s').cast(IntegerType()))
        .withColumn('bpm', F.col('bpm').cast(DoubleType()))
        .withColumn('gain', F.col('gain').cast(DoubleType()))
    )

    df = df.filter(F.col('artist').isNotNull() & F.col('track_name').isNotNull())
    df = df.dropDuplicates(['track_id', 'timestamp'])
    df = df.withColumn('artist_normalized', _normalize_artist(F.col('artist')))
    df = (
        df
        .fillna({'genre': 'unknown', 'chart_genre': 'unknown'})
        .fillna(0, subset=['deezer_rank', 'nb_fan', 'nb_album', 'duration_s'])
    )

    max_rank = df.agg(F.max('deezer_rank')).collect()[0][0] or 1
    df = df.withColumn(
        'popularity_score',
        F.when(F.col('deezer_rank') > 0, (max_rank - F.col('deezer_rank') + 1).cast(DoubleType()))
        .otherwise(0.0)
    )

    _write_mongo(df, 'deezer_cleaned')
    print(f'  deezer_cleaned: {df.count()} records')
    return df


def _clean_lastfm(spark: SparkSession):
    df = _read_mongo(spark, 'lastfm_raw')

    df = (
        df
        .withColumn('artist_listeners', F.col('artist_listeners').cast(IntegerType()))
        .withColumn('artist_playcount', F.col('artist_playcount').cast(IntegerType()))
        .withColumn('lastfm_listeners', F.col('lastfm_listeners').cast(IntegerType()))
        .withColumn('lastfm_playcount', F.col('lastfm_playcount').cast(IntegerType()))
    )

    df = df.filter(F.col('artist').isNotNull())
    df = df.dropDuplicates(['artist', 'track_name', 'timestamp'])
    df = df.withColumn('artist_normalized', _normalize_artist(F.col('artist')))
    df = df.fillna(0, subset=['artist_listeners', 'artist_playcount', 'lastfm_listeners', 'lastfm_playcount'])

    df = df.withColumn(
        'engagement_ratio',
        F.when(F.col('artist_listeners') > 0,
               F.col('artist_playcount') / F.col('artist_listeners'))
        .otherwise(0.0)
    )

    _write_mongo(df, 'lastfm_cleaned')
    print(f'  lastfm_cleaned: {df.count()} records')
    return df


def _merge_and_score(deezer_df, lastfm_df, spark: SparkSession):
    deezer_agg = (
        deezer_df
        .groupBy('artist_normalized', 'artist', 'timestamp')
        .agg(
            F.avg('popularity_score').alias('deezer_popularity_avg'),
            F.max('popularity_score').alias('deezer_popularity_max'),
            F.avg('nb_fan').alias('nb_fan_avg'),
            F.count('track_id').alias('deezer_tracks_count'),
            F.avg('bpm').alias('bpm_avg'),
            F.avg('duration_s').alias('duration_avg'),
            F.first('genre').alias('genre'),
        )
        .withColumnRenamed('timestamp', 'date')
    )

    lastfm_agg = (
        lastfm_df
        .groupBy('artist_normalized', 'timestamp')
        .agg(
            F.first('artist_rank').alias('lastfm_artist_rank'),
            F.max('artist_listeners').alias('lastfm_artist_listeners'),
            F.max('artist_playcount').alias('lastfm_artist_playcount'),
            F.sum('lastfm_listeners').alias('lastfm_top_tracks_listeners'),
            F.sum('lastfm_playcount').alias('lastfm_top_tracks_playcount'),
            F.avg('engagement_ratio').alias('lastfm_engagement_ratio'),
            F.count('track_name').alias('lastfm_tracks_count'),
        )
        .withColumnRenamed('timestamp', 'date')
    )

    merged = deezer_agg.join(
        lastfm_agg,
        on=['artist_normalized', 'date'],
        how='inner',
    )
    _write_mongo(merged, 'merged_trends')
    print(f'  merged_trends: {merged.count()} records')

    def _minmax(col_name: str, new_name: str, df):
        stats = df.agg(F.min(col_name).alias('mn'), F.max(col_name).alias('mx')).collect()[0]
        mn, mx = stats['mn'] or 0, stats['mx'] or 1
        rng = mx - mn if mx != mn else 1
        return df.withColumn(new_name, ((F.col(col_name) - mn) / rng).cast(DoubleType()))

    scored = merged
    scored = _minmax('deezer_popularity_avg', 'deezer_norm', scored)
    scored = _minmax('lastfm_artist_listeners', 'listeners_norm', scored)
    scored = _minmax('lastfm_engagement_ratio', 'engagement_norm', scored)
    scored = _minmax('nb_fan_avg', 'fans_norm', scored)

    scored = scored.withColumn(
        'cross_platform_score',
        (
            F.col('deezer_norm') * 0.4 +
            F.col('listeners_norm') * 0.3 +
            F.col('engagement_norm') * 0.2 +
            F.col('fans_norm') * 0.1
        ).cast(DoubleType())
    )

    scored = scored.withColumn(
        'is_viral_candidate',
        (F.col('cross_platform_score') >= 0.65) &
        (
            F.col('lastfm_artist_rank').isNull() |
            (F.col('lastfm_artist_rank') <= 30)
        )
    )

    final = scored.drop('deezer_norm', 'listeners_norm', 'engagement_norm', 'fans_norm')

    _write_mongo(final, 'analytics_results')
    print(f'  analytics_results: {final.count()} records')

    viral_count = final.filter(F.col('is_viral_candidate') == True).count()
    print(f'  Viral candidates: {viral_count}')
    return final


def run_spark_pipeline() -> None:
    spark = (
        SparkSession.builder
        .appName('MusicTrendsPipeline')
        .master(SPARK_MASTER)
        .config('spark.jars.packages', SPARK_MONGO_CONNECTOR)
        .config('spark.mongodb.read.connection.uri', MONGO_URI)
        .config('spark.mongodb.write.connection.uri', MONGO_URI)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel('WARN')

    print('  Cleaning Deezer data...')
    deezer_df = _clean_deezer(spark)

    print('  Cleaning Last.fm data...')
    lastfm_df = _clean_lastfm(spark)

    print('  Merging and scoring...')
    _merge_and_score(deezer_df, lastfm_df, spark)

    spark.stop()
    print('  Spark pipeline complete.')


if __name__ == '__main__':
    run_spark_pipeline()
