import re
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col
from pyspark.sql.types import StringType


# Налаштування шляхів
BASE_DIR = Path(__file__).resolve().parent.parent
BRONZE_DIR = BASE_DIR / "data" / "bronze"
SILVER_DIR = BASE_DIR / "data" / "silver"

TABLES = [
    "athlete_bio",
    "athlete_event_results"
]

SILVER_DIR.mkdir(parents=True, exist_ok=True)


# Функція очищення тексту
def clean_text(text):
    if text is None:
        return None

    return re.sub(r"""[^a-zA-Z0-9,."']""", "", str(text))


# Створення Spark UDF
clean_text_udf = udf(clean_text, StringType())


# Створення SparkSession
spark = (
    SparkSession.builder
    .appName("BronzeToSilver")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


for table in TABLES:

    print(f"\nProcessing table: {table}")

    # Етап 2.а): зчитування таблиці з Bronze
    df = spark.read.parquet(str(BRONZE_DIR / table))

    original_count = df.count()

    print(f"Original records: {original_count}")

    # Етап 2.b): очищення всіх текстових колонок
    for field in df.schema.fields:

        if isinstance(field.dataType, StringType):

            df = df.withColumn(
                field.name,
                clean_text_udf(col(field.name))
            )

    # Етап 2.c): дедублікація рядків
    df = df.dropDuplicates()

    cleaned_count = df.count()

    print(f"Records after cleaning: {cleaned_count}")
    print(f"Removed duplicates: {original_count - cleaned_count}")

    # Виведення DataFrame для логів Airflow
    print(f"Silver DataFrame: {table}")

    df.show(20)
    df.printSchema()

    # Етап 2.d): запис очищених даних у Silver
    output_path = SILVER_DIR / table

    df.write.mode("overwrite").parquet(str(output_path))

    print(f"Successfully saved to: {output_path}")


spark.stop()

print("\nBronze to Silver completed successfully!")