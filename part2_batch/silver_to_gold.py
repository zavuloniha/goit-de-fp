from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    avg,
    current_timestamp,
    coalesce,
    lit,
    isnan
)


# Налаштування шляхів
BASE_DIR = Path(__file__).resolve().parent.parent
SILVER_DIR = BASE_DIR / "data" / "silver"
GOLD_DIR = BASE_DIR / "data" / "gold"

GOLD_DIR.mkdir(parents=True, exist_ok=True)


# Створення SparkSession
spark = (
    SparkSession.builder
    .appName("SilverToGold")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# Етап 3.а): зчитування двох таблиць із Silver
bio_df = spark.read.parquet(
    str(SILVER_DIR / "athlete_bio")
)

events_df = spark.read.parquet(
    str(SILVER_DIR / "athlete_event_results")
)

print(f"Athlete bio records: {bio_df.count()}")
print(f"Athlete event records: {events_df.count()}")


# Підготовка біологічних даних
bio_df = bio_df.select(
    "athlete_id",
    "sex",
    col("height").cast("double").alias("height"),
    col("weight").cast("double").alias("weight")
)

# Фільтрація некоректних фізичних показників
bio_df = bio_df.filter(
    col("height").isNotNull()
    & col("weight").isNotNull()
    & ~isnan(col("height"))
    & ~isnan(col("weight"))
)


# Підготовка результатів змагань
events_df = events_df.select(
    "athlete_id",
    "sport",
    coalesce(col("medal"), lit("nan")).alias("medal"),
    "country_noc"
)


# Етап 3.b): об'єднання таблиць за athlete_id
joined_df = events_df.join(
    bio_df,
    on="athlete_id",
    how="inner"
)

print("\nJoined DataFrame:")
joined_df.show(10)

print(f"Joined records: {joined_df.count()}")


# Етап 3.c): розрахунок середнього зросту та ваги
df = (
    joined_df
    .groupBy(
        "sport",
        "medal",
        "sex",
        "country_noc"
    )
    .agg(
        avg("height").alias("avg_height"),
        avg("weight").alias("avg_weight")
    )
)


# Етап 3.d): додавання часової мітки
df = df.withColumn(
    "timestamp",
    current_timestamp()
)

df = df.cache()


# Виведення фінального DataFrame для логів Airflow
print("\nGold DataFrame: avg_stats")

df.show(20, truncate=False)
df.printSchema()

print(f"Aggregated records: {df.count()}")


# Етап 3.e): запис результатів у Gold
output_path = GOLD_DIR / "avg_stats"

df.write.mode("overwrite").parquet(str(output_path))

print(f"Successfully saved to: {output_path}")

df.unpersist()

spark.stop()

print("\nSilver to Gold completed successfully!")