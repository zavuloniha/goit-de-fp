from pyspark.sql import SparkSession
from pyspark.sql.functions import col, struct, to_json

from config import (
    JDBC_URL,
    JDBC_JAR,
    JDBC_PROPERTIES,
    MYSQL_EVENTS_TABLE,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_INPUT_TOPIC,
    KAFKA_PACKAGE
)

# Створення SparkSession
spark = (
    SparkSession.builder
    .appName("AthleteEventsProducer")
    .master("local[*]")
    .config("spark.jars", JDBC_JAR)
    .config("spark.jars.packages", KAFKA_PACKAGE)
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Етап 3: зчитування результатів змагань із MySQL
events_df = spark.read.jdbc(
    url=JDBC_URL,
    table=MYSQL_EVENTS_TABLE,
    properties=JDBC_PROPERTIES
)

print("Athlete event results from MySQL:")
events_df.show(5)

row_count = events_df.count()
print(f"Total records: {row_count}")

# Етап 3: перетворення даних у JSON-формат для Kafka
kafka_df = events_df.select(
    col("athlete_id").cast("string").alias("key"),
    to_json(struct("*")).alias("value")
)

print("Kafka messages preview:")
kafka_df.show(5, truncate=False)

# Етап 3: запис результатів змагань у Kafka-топік
(
    kafka_df.write
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("topic", KAFKA_INPUT_TOPIC)
    .save()
)

print(f"Successfully published {row_count} records")
print(f"Kafka topic: {KAFKA_INPUT_TOPIC}")

spark.stop()