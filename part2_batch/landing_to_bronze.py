from pathlib import Path

import requests
from pyspark.sql import SparkSession


# Налаштування шляхів
BASE_DIR = Path(__file__).resolve().parent.parent
LANDING_DIR = BASE_DIR / "data" / "landing"
BRONZE_DIR = BASE_DIR / "data" / "bronze"

FTP_URL = "https://ftp.goit.study/neoversity/"

TABLES = [
    "athlete_bio",
    "athlete_event_results"
]

# Створення необхідних директорій
LANDING_DIR.mkdir(parents=True, exist_ok=True)
BRONZE_DIR.mkdir(parents=True, exist_ok=True)


# Етап 1.а): завантаження CSV-файлів із FTP-сервера
def download_data(table):
    url = f"{FTP_URL}{table}.csv"
    local_path = LANDING_DIR / f"{table}.csv"

    print(f"Downloading from {url}")

    response = requests.get(url, timeout=120)
    response.raise_for_status()

    local_path.write_bytes(response.content)

    print(f"File downloaded successfully: {local_path}")

    return local_path


# Створення SparkSession
spark = (
    SparkSession.builder
    .appName("LandingToBronze")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


for table in TABLES:

    print(f"\nProcessing table: {table}")

    csv_path = download_data(table)

    # Етап 1.b): читання CSV-файлу за допомогою Spark
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(str(csv_path))
    )

    # Виведення DataFrame для перевірки та логів Airflow
    print(f"Bronze DataFrame: {table}")
    df.show(20)
    df.printSchema()

    print(f"Total records: {df.count()}")

    # Етап 1.c): збереження даних у форматі Parquet
    output_path = BRONZE_DIR / table

    df.write.mode("overwrite").parquet(str(output_path))

    print(f"Successfully saved to: {output_path}")


spark.stop()

print("\nLanding to Bronze completed successfully!")