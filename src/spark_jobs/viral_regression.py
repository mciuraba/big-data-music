"""
src/spark_jobs/viral_regression.py

Wielozmienna regresja liniowa do predykcji viralności artystów.

Target:
  viral_score = log1p(lastfm_artist_listeners)
                * log1p(nb_fan_avg)
                * (1 + log1p(mention_count_24h))

Featury:
  Deezer:  deezer_popularity_avg, deezer_popularity_max, nb_fan_avg,
           deezer_tracks_count, bpm_avg, duration_avg

  Last.fm: log_listeners, log_playcount, lastfm_engagement_ratio,
           lastfm_tracks_count

  Reddit:  log_reddit_mentions_24h, reddit_rank_inv, has_reddit_presence,
           log_reddit_mentions_monthly jeśli dostępne

  Derived: playcount_per_listener, fan_density, log_nb_fan

  Categ.:  genre StringIndexer -> OneHotEncoder

Źródła Reddit:
  - MongoDB: reddit_artist_ranking_24h
    kolumny: rank, artist, mention_count

  - CSV: data/raw/reddit_artist_title_mentions_monthly.csv
    kolumny: artist, month, mentions_count

Wyniki -> MongoDB: viral_predictions
Model  -> MODEL_PATH, domyślnie /app/data/processed/viral_regression_model
"""

import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType
from pyspark.ml import Pipeline
from pyspark.ml.feature import (
    StringIndexer,
    OneHotEncoder,
    VectorAssembler,
    StandardScaler,
)
from pyspark.ml.regression import LinearRegression
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.tuning import ParamGridBuilder, CrossValidator


MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "music_trends")
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_MONGO_CONNECTOR = "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0"

MODEL_PATH = os.getenv("MODEL_PATH", "/app/data/processed/viral_regression_model")

REDDIT_MONTHLY_CSV = os.getenv(
    "REDDIT_MONTHLY_CSV",
    "/app/data/raw/reddit_artist_title_mentions_monthly.csv",
)


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _normalize_artist(col):
    """Małe litery, trim, usuń wszystko poza [a-z0-9 ]."""
    return F.regexp_replace(F.lower(F.trim(col)), r"[^a-z0-9 ]", "")


def _read_mongo(spark: SparkSession, collection: str):
    return (
        spark.read
        .format("mongodb")
        .option("spark.mongodb.read.connection.uri", MONGO_URI)
        .option("spark.mongodb.read.database", MONGO_DB)
        .option("spark.mongodb.read.collection", collection)
        .load()
    )


def _write_mongo(df, collection: str) -> None:
    (
        df.write
        .format("mongodb")
        .mode("overwrite")
        .option("spark.mongodb.write.connection.uri", MONGO_URI)
        .option("spark.mongodb.write.database", MONGO_DB)
        .option("spark.mongodb.write.collection", collection)
        .save()
    )


# ---------------------------------------------------------------------------
# wczytanie danych Reddit
# ---------------------------------------------------------------------------

def _load_reddit_24h(spark: SparkSession):
    """
    Wczytuje reddit_artist_ranking_24h z MongoDB.

    Zwraca DataFrame z kolumnami:
      - artist_normalized
      - mention_count_24h
      - reddit_rank_24h

    Zwraca None, jeśli kolekcja jest pusta albo nie uda się jej wczytać.
    """
    try:
        df = _read_mongo(spark, "reddit_artist_ranking_24h")

        if df.count() == 0:
            print("  [Regression] reddit_artist_ranking_24h jest pusta - pomijam.")
            return None

        df = (
            df
            .withColumnRenamed("mention_count", "mention_count_24h")
            .withColumnRenamed("rank", "reddit_rank_24h")
            .withColumn("artist_normalized", _normalize_artist(F.col("artist")))
            .select("artist_normalized", "mention_count_24h", "reddit_rank_24h")
            .groupBy("artist_normalized")
            .agg(
                F.max("mention_count_24h").alias("mention_count_24h"),
                F.min("reddit_rank_24h").alias("reddit_rank_24h"),
            )
        )

        print(f"  [Regression] Reddit 24h: {df.count()} artystów")
        return df

    except Exception as exc:
        print(f"  [Regression] Nie udało się wczytać Reddit 24h: {exc}")
        return None


def _load_reddit_monthly(spark: SparkSession):
    """
    Wczytuje miesięczne wzmianki z CSV.

    Agreguje dane per artysta, czyli sumuje wzmianki po wszystkich miesiącach.
    Używamy tego jako proxy ogólnej aktywności na Reddicie.

    Zwraca DataFrame z kolumnami:
      - artist_normalized
      - reddit_mentions_monthly

    Zwraca None, jeśli plik nie istnieje albo nie uda się go wczytać.
    """
    path = Path(REDDIT_MONTHLY_CSV)

    if not path.exists():
        print(f"  [Regression] Brak pliku {REDDIT_MONTHLY_CSV} - pomijam monthly Reddit.")
        return None

    try:
        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(path))
            .withColumn("mentions_count", F.col("mentions_count").cast("int"))
            .withColumn("artist_normalized", _normalize_artist(F.col("artist")))
            .groupBy("artist_normalized")
            .agg(F.sum("mentions_count").alias("reddit_mentions_monthly"))
        )

        print(f"  [Regression] Reddit monthly: {df.count()} artystów")
        return df

    except Exception as exc:
        print(f"  [Regression] Nie udało się wczytać Reddit monthly CSV: {exc}")
        return None


# ---------------------------------------------------------------------------
# feature engineering
# ---------------------------------------------------------------------------

def _build_features(df):
    """
    Dodaje kolumny pochodne i zwraca:
      - DataFrame z dodatkowymi kolumnami,
      - listę numeric_features.
    """

    # ------------------------------------------------------------------
    # 1. Odsłuchania per słuchacz
    # ------------------------------------------------------------------
    df = df.withColumn(
        "playcount_per_listener",
        F.when(
            F.col("lastfm_artist_listeners") > 0,
            F.col("lastfm_artist_playcount").cast(DoubleType())
            / F.col("lastfm_artist_listeners").cast(DoubleType()),
        ).otherwise(0.0),
    )

    # ------------------------------------------------------------------
    # 2. Fani Deezer per utwór Deezer
    # ------------------------------------------------------------------
    df = df.withColumn(
        "fan_density",
        F.when(
            F.col("deezer_tracks_count") > 0,
            F.col("nb_fan_avg").cast(DoubleType())
            / F.col("deezer_tracks_count").cast(DoubleType()),
        ).otherwise(0.0),
    )

    # ------------------------------------------------------------------
    # 3. Log-transformacje
    # ------------------------------------------------------------------
    df = (
        df
        .withColumn(
            "log_listeners",
            F.log1p(F.col("lastfm_artist_listeners").cast(DoubleType())),
        )
        .withColumn(
            "log_playcount",
            F.log1p(F.col("lastfm_artist_playcount").cast(DoubleType())),
        )
        .withColumn(
            "log_nb_fan",
            F.log1p(F.col("nb_fan_avg").cast(DoubleType())),
        )
    )

    # ------------------------------------------------------------------
    # 4. Cechy z Reddita
    # ------------------------------------------------------------------
    df = df.withColumn(
        "log_reddit_mentions_24h",
        F.log1p(F.col("mention_count_24h").cast(DoubleType())),
    )

    df = df.withColumn(
        "reddit_rank_inv",
        F.when(
            F.col("reddit_rank_24h").isNotNull() & (F.col("reddit_rank_24h") > 0),
            F.lit(1.0) / F.col("reddit_rank_24h").cast(DoubleType()),
        ).otherwise(0.0),
    )

    df = df.withColumn(
        "has_reddit_presence",
        F.when(F.col("mention_count_24h") > 0, F.lit(1.0)).otherwise(F.lit(0.0)),
    )

    # ------------------------------------------------------------------
    # 5. Target
    # ------------------------------------------------------------------
    df = df.withColumn(
        "viral_score",
        (
            F.col("log_listeners")
            * F.col("log_nb_fan")
            * (F.lit(1.0) + F.col("log_reddit_mentions_24h"))
        ).cast(DoubleType()),
    )

    # ------------------------------------------------------------------
    # 6. Lista cech numerycznych
    # ------------------------------------------------------------------
    numeric_features = [
        # Deezer
        "deezer_popularity_avg",
        "deezer_popularity_max",
        "nb_fan_avg",
        "deezer_tracks_count",
        "bpm_avg",
        "duration_avg",

        # Last.fm
        "log_listeners",
        "log_playcount",
        "lastfm_engagement_ratio",
        "lastfm_tracks_count",

        # pochodne
        "playcount_per_listener",
        "fan_density",
        "log_nb_fan",

        # Reddit 24h
        "log_reddit_mentions_24h",
        "reddit_rank_inv",
        "has_reddit_presence",
    ]

    # ------------------------------------------------------------------
    # 7. Reddit monthly, jeśli dostępny
    # ------------------------------------------------------------------
    if "reddit_mentions_monthly" in df.columns:
        df = df.withColumn(
            "log_reddit_mentions_monthly",
            F.log1p(F.col("reddit_mentions_monthly").cast(DoubleType())),
        )
        numeric_features.append("log_reddit_mentions_monthly")

    return df, numeric_features


# ---------------------------------------------------------------------------
# główna funkcja pipeline
# ---------------------------------------------------------------------------

def run_regression_pipeline() -> dict:
    """
    Uruchamia pełny pipeline regresji i zwraca słownik z metrykami.

    Predykcje -> MongoDB viral_predictions.
    Model     -> MODEL_PATH.
    """

    spark = (
        SparkSession.builder
        .appName("MusicTrendsRegression")
        .master(SPARK_MASTER)
        .config("spark.jars.packages", SPARK_MONGO_CONNECTOR)
        .config("spark.mongodb.read.connection.uri", MONGO_URI)
        .config("spark.mongodb.write.connection.uri", MONGO_URI)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # ------------------------------------------------------------------
    # 1. Dane bazowe: analytics_results
    # ------------------------------------------------------------------
    print("  [Regression] Loading analytics_results...")

    df = _read_mongo(spark, "analytics_results")
    total_rows = df.count()

    print(f"  [Regression] Rows loaded: {total_rows}")

    if total_rows < 10:
        print("  [Regression] Za mało danych, minimum 10. Uruchom najpierw główny pipeline.")
        spark.stop()
        return {
            "error": "insufficient_data",
            "rows": total_rows,
        }

    df = df.withColumn("artist_normalized", _normalize_artist(F.col("artist")))

    # ------------------------------------------------------------------
    # 2. LEFT JOIN - Reddit 24h z MongoDB
    # ------------------------------------------------------------------
    reddit_24h = _load_reddit_24h(spark)

    if reddit_24h is not None:
        df = df.join(reddit_24h, on="artist_normalized", how="left")
        print("  [Regression] Joined Reddit 24h features.")
    else:
        df = (
            df
            .withColumn("mention_count_24h", F.lit(0).cast(DoubleType()))
            .withColumn("reddit_rank_24h", F.lit(None).cast(DoubleType()))
        )

    df = df.fillna(0, subset=["mention_count_24h"])

    # ------------------------------------------------------------------
    # 3. LEFT JOIN - Reddit monthly z CSV
    # ------------------------------------------------------------------
    reddit_monthly = _load_reddit_monthly(spark)

    if reddit_monthly is not None:
        df = df.join(reddit_monthly, on="artist_normalized", how="left")
        df = df.fillna(0, subset=["reddit_mentions_monthly"])
        print("  [Regression] Joined Reddit monthly features.")

    # ------------------------------------------------------------------
    # 4. Feature engineering + target
    # ------------------------------------------------------------------
    print("  [Regression] Building features...")

    df, numeric_features = _build_features(df)

    df = df.fillna(0.0, subset=numeric_features + ["viral_score"])
    df = df.filter(F.col("viral_score") > 0)

    rows_after_filter = df.count()

    print(f"  [Regression] Rows after filtering zero viral_score: {rows_after_filter}")

    if rows_after_filter < 10:
        print("  [Regression] Za mało rekordów z niezerowym viral_score.")
        spark.stop()
        return {
            "error": "insufficient_nonzero",
            "rows": rows_after_filter,
        }

    # ------------------------------------------------------------------
    # 5. Genre one-hot
    # ------------------------------------------------------------------
    genre_col = "genre" if "genre" in df.columns else None

    stages = []
    assembler_inputs = list(numeric_features)

    if genre_col:
        df = df.fillna("unknown", subset=[genre_col])

        genre_indexer = StringIndexer(
            inputCol=genre_col,
            outputCol="genre_idx",
            handleInvalid="keep",
        )

        genre_encoder = OneHotEncoder(
            inputCols=["genre_idx"],
            outputCols=["genre_ohe"],
            dropLast=True,
        )

        stages += [genre_indexer, genre_encoder]
        assembler_inputs.append("genre_ohe")

    # ------------------------------------------------------------------
    # 6. VectorAssembler -> StandardScaler -> LinearRegression
    # ------------------------------------------------------------------
    assembler = VectorAssembler(
        inputCols=assembler_inputs,
        outputCol="features_raw",
        handleInvalid="skip",
    )

    scaler = StandardScaler(
        inputCol="features_raw",
        outputCol="features",
        withMean=True,
        withStd=True,
    )

    lr = LinearRegression(
        featuresCol="features",
        labelCol="viral_score",
        predictionCol="predicted_viral_score",
        maxIter=100,
        regParam=0.1,
        elasticNetParam=0.0,
    )

    stages += [assembler, scaler, lr]

    pipeline = Pipeline(stages=stages)

    # ------------------------------------------------------------------
    # 7. Train / test split 80/20
    # ------------------------------------------------------------------
    train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)

    train_count = train_df.count()
    test_count = test_df.count()

    print(f"  [Regression] Train: {train_count}  Test: {test_count}")

    if train_count < 5 or test_count < 1:
        print("  [Regression] Za mało danych po podziale train/test.")
        spark.stop()
        return {
            "error": "insufficient_train_test",
            "train_rows": train_count,
            "test_rows": test_count,
        }

    # ------------------------------------------------------------------
    # 8. CrossValidator
    # ------------------------------------------------------------------
    param_grid = (
        ParamGridBuilder()
        .addGrid(lr.regParam, [0.01, 0.1, 0.5])
        .addGrid(lr.elasticNetParam, [0.0, 0.5])
        .build()
    )

    evaluator = RegressionEvaluator(
        labelCol="viral_score",
        predictionCol="predicted_viral_score",
        metricName="rmse",
    )

    cv = CrossValidator(
        estimator=pipeline,
        estimatorParamMaps=param_grid,
        evaluator=evaluator,
        numFolds=3,
        seed=42,
    )

    print("  [Regression] Training with 3-fold CV...")

    cv_model = cv.fit(train_df)
    best_model = cv_model.bestModel

    # ------------------------------------------------------------------
    # 9. Ewaluacja
    # ------------------------------------------------------------------
    predictions = best_model.transform(test_df)

    rmse = evaluator.evaluate(predictions, {evaluator.metricName: "rmse"})
    mae = evaluator.evaluate(predictions, {evaluator.metricName: "mae"})
    r2 = evaluator.evaluate(predictions, {evaluator.metricName: "r2"})

    lr_model = best_model.stages[-1]

    best_reg = lr_model.getRegParam()
    best_en = lr_model.getElasticNetParam()

    print(f"  [Regression] RMSE : {rmse:.4f}")
    print(f"  [Regression] MAE  : {mae:.4f}")
    print(f"  [Regression] R2   : {r2:.4f}")
    print(f"  [Regression] Best regParam={best_reg}, elasticNetParam={best_en}")

    # ------------------------------------------------------------------
    # 10. Predykcje na całym zbiorze -> MongoDB
    # ------------------------------------------------------------------
    all_predictions = best_model.transform(df)

    output_cols = [
        "artist",
        "genre",
        "date",
        "cross_platform_score",
        "is_viral_candidate",

        "viral_score",
        "predicted_viral_score",

        "lastfm_artist_listeners",
        "lastfm_artist_playcount",

        "nb_fan_avg",
        "deezer_popularity_avg",
        "deezer_popularity_max",
        "deezer_tracks_count",

        "bpm_avg",
        "duration_avg",

        "playcount_per_listener",
        "fan_density",

        "mention_count_24h",
        "reddit_rank_24h",
        "log_reddit_mentions_24h",
        "has_reddit_presence",
        "reddit_mentions_monthly",
        "log_reddit_mentions_monthly",
    ]

    existing = [c for c in output_cols if c in all_predictions.columns]

    result_df = (
        all_predictions
        .select(existing)
        .withColumn(
            "predicted_viral_score",
            F.col("predicted_viral_score").cast(DoubleType()),
        )
        .withColumn("model_rmse", F.lit(float(rmse)))
        .withColumn("model_mae", F.lit(float(mae)))
        .withColumn("model_r2", F.lit(float(r2)))
        .withColumn("model_best_regParam", F.lit(float(best_reg)))
        .withColumn("model_best_elasticNet", F.lit(float(best_en)))
        .withColumn("reddit_features_used", F.lit(reddit_24h is not None))
        .withColumn("monthly_reddit_features_used", F.lit(reddit_monthly is not None))
    )

    _write_mongo(result_df, "viral_predictions")

    saved_count = result_df.count()

    print(f"  [Regression] Saved {saved_count} predictions -> viral_predictions")

    # ------------------------------------------------------------------
    # 11. Zapisz model
    # ------------------------------------------------------------------
    Path(MODEL_PATH).parent.mkdir(parents=True, exist_ok=True)

    best_model.write().overwrite().save(MODEL_PATH)

    print(f"  [Regression] Model saved -> {MODEL_PATH}")

    spark.stop()

    return {
        "rmse": round(rmse, 4),
        "mae": round(mae, 4),
        "r2": round(r2, 4),
        "best_regParam": best_reg,
        "best_elasticNet": best_en,
        "total_rows": total_rows,
        "rows_after_filter": rows_after_filter,
        "reddit_joined": reddit_24h is not None,
        "monthly_joined": reddit_monthly is not None,
        "features_count": len(numeric_features),
        "features": numeric_features,
    }


if __name__ == "__main__":
    run_regression_pipeline()