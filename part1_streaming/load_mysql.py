import os
from pyspark.sql import SparkSession

# Налаштування підключення до MySQL
jdbc_url = (
    f"jdbc:mysql://{os.environ['MYSQL_HOST']}:"
    f"{os.environ['MYSQL_PORT']}/"
    f"{os.environ['MYSQL_DATABASE']}"
)

jdbc_user = os.environ["MYSQL_USER"]
jdbc_password = os.environ["MYSQL_PASSWORD"]

# Створення SparkSession
spark = (
    SparkSession.builder
    .appName("LoadCSVToMySQL")
    .master("local[*]")
    .config(
        "spark.jars",
        "/app/jars/mysql-connector-j-8.0.32.jar"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Таблиці для завантаження
tables = [
    "athlete_bio",
    "athlete_event_results"
]

for table in tables:

    print(f"\nLoading table: {table}")

    # Читання CSV-файлу
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(f"/app/data/landing/{table}.csv")
    )

    # Перевірка структури та даних
    df.printSchema()
    df.show(5)

    row_count = df.count()

    # Запис даних у MySQL
    (
        df.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("dbtable", table)
        .option("user", jdbc_user)
        .option("password", jdbc_password)
        .mode("overwrite")
        .save()
    )

    print(f"Table {table} loaded successfully!")
    print(f"Total rows: {row_count}")

spark.stop()

print("\nAll tables loaded successfully!")