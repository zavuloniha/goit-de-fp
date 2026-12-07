from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    isnan,
    from_json,
    avg,
    current_timestamp,
    coalesce,
    lit,
    struct,
    to_json
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    BooleanType
)

from config import (
    JDBC_URL,
    JDBC_JAR,
    JDBC_PROPERTIES,
    MYSQL_BIO_TABLE,
    MYSQL_OUTPUT_TABLE,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_INPUT_TOPIC,
    KAFKA_OUTPUT_TOPIC,
    KAFKA_PACKAGE,
    CHECKPOINT_PATH
)

# Створення SparkSession
spark = (
    SparkSession.builder
    .appName("AthleteStreamingPipeline")
    .master("local[*]")
    .config("spark.jars", JDBC_JAR)
    .config("spark.jars.packages", KAFKA_PACKAGE)
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# Етап 1: зчитування фізичних показників атлетів із MySQL
athlete_bio_df = spark.read.jdbc(
    url=JDBC_URL,
    table=MYSQL_BIO_TABLE,
    properties=JDBC_PROPERTIES
)

print("Original athlete bio data:")
athlete_bio_df.show(5)

original_count = athlete_bio_df.count()

print(f"Original records: {original_count}")


# Етап 2: фільтрація порожніх та нечислових значень
athlete_bio_clean_df = (
    athlete_bio_df
    .withColumn(
        "height",
        trim(col("height").cast("string")).cast("double")
    )
    .withColumn(
        "weight",
        trim(col("weight").cast("string")).cast("double")
    )
    .filter(
        col("height").isNotNull()
        & col("weight").isNotNull()
        & ~isnan(col("height"))
        & ~isnan(col("weight"))
        & (col("height") > 0)
        & (col("weight") > 0)
        & (col("height") < float("inf"))
        & (col("weight") < float("inf"))
    )
    .select(
        "athlete_id",
        "sex",
        "height",
        "weight",
        "country_noc"
    )
)

print("Filtered athlete bio data:")
athlete_bio_clean_df.show(10)

filtered_count = athlete_bio_clean_df.count()

print(f"Original records: {original_count}")
print(f"Valid records: {filtered_count}")
print(f"Removed records: {original_count - filtered_count}")

athlete_bio_clean_df.printSchema()

# Етап 3: визначення схеми JSON-повідомлень із Kafka
event_schema = StructType([
    StructField("edition", StringType(), True),
    StructField("edition_id", IntegerType(), True),
    StructField("country_noc", StringType(), True),
    StructField("sport", StringType(), True),
    StructField("event", StringType(), True),
    StructField("result_id", IntegerType(), True),
    StructField("athlete", StringType(), True),
    StructField("athlete_id", IntegerType(), True),
    StructField("pos", StringType(), True),
    StructField("medal", StringType(), True),
    StructField("isTeamSport", BooleanType(), True)
])


# Етап 3: потокове зчитування результатів змагань із Kafka
kafka_stream_df = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        KAFKA_BOOTSTRAP_SERVERS
    )
    .option("subscribe", KAFKA_INPUT_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 50000)
    .load()
)


# Етап 3: перетворення JSON у DataFrame
event_stream_df = (
    kafka_stream_df
    .select(
        from_json(
            col("value").cast("string"),
            event_schema
        ).alias("data")
    )
    .select("data.*")
    .filter(col("athlete_id").isNotNull())
)

print("\nKafka event stream schema:")
event_stream_df.printSchema()

print(f"Is streaming: {event_stream_df.isStreaming}")

# Етап 4: об'єднання результатів змагань
# із фізичними показниками атлетів за athlete_id

enriched_stream_df = (
    event_stream_df.alias("events")
    .join(
        athlete_bio_clean_df.alias("bio"),
        col("events.athlete_id") == col("bio.athlete_id"),
        "inner"
    )
    .select(
        col("events.athlete_id").alias("athlete_id"),
        col("events.sport").alias("sport"),
        coalesce(
            col("events.medal"),
            lit("nan")
        ).alias("medal"),
        col("bio.sex").alias("sex"),
        col("bio.country_noc").alias("country_noc"),
        col("bio.height").alias("height"),
        col("bio.weight").alias("weight")
    )
)

print("\nEnriched stream schema:")
enriched_stream_df.printSchema()

print(f"Is enriched stream streaming: {enriched_stream_df.isStreaming}")

# Етап 5: розрахунок середнього зросту та ваги
# для кожної комбінації sport, medal, sex, country_noc

aggregated_stream_df = (
    enriched_stream_df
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
    .withColumn("timestamp", current_timestamp())
)

print("\nAggregated stream schema:")
aggregated_stream_df.printSchema()

print(
    f"Is aggregated stream streaming: "
    f"{aggregated_stream_df.isStreaming}"
)

# Етап 6: обробка кожного мікробатчу
# Реалізація патерну FanOut

def foreach_batch_function(batch_df, batch_id):

    print(f"\nProcessing batch: {batch_id}")

    batch_df.persist()

    try:
        # Виведення результатів агрегації
        batch_df.show(10, truncate=False)

        row_count = batch_df.count()

        print(f"Aggregated records: {row_count}")

        if row_count == 0:
            return

        # Етап 6.а): запис у вихідний Kafka-топік
        kafka_output_df = batch_df.select(
            to_json(
                struct(
                    "sport",
                    "medal",
                    "sex",
                    "country_noc"
                )
            ).alias("key"),
            to_json(struct("*")).alias("value")
        )

        (
            kafka_output_df.write
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                KAFKA_BOOTSTRAP_SERVERS
            )
            .option("topic", KAFKA_OUTPUT_TOPIC)
            .save()
        )

        print("Batch successfully written to Kafka")

        # Етап 6.b): запис агрегованих даних у MySQL
        (
            batch_df.write
            .mode("append")
            .jdbc(
                url=JDBC_URL,
                table=MYSQL_OUTPUT_TABLE,
                properties=JDBC_PROPERTIES
            )
        )

        print("Batch successfully written to MySQL")
        print(f"Batch {batch_id} completed successfully!")

    finally:
        batch_df.unpersist()


# Запуск потокової обробки
query = (
    aggregated_stream_df.writeStream
    .foreachBatch(foreach_batch_function)
    .outputMode("update")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="10 seconds")
    .start()
)

print("\nStreaming pipeline started!")

query.awaitTermination()
