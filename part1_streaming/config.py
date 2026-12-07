import os

# MySQL configuration
MYSQL_HOST = os.environ["MYSQL_HOST"]
MYSQL_PORT = os.environ["MYSQL_PORT"]
MYSQL_DATABASE = os.environ["MYSQL_DATABASE"]
MYSQL_USER = os.environ["MYSQL_USER"]
MYSQL_PASSWORD = os.environ["MYSQL_PASSWORD"]

JDBC_URL = (
    f"jdbc:mysql://{MYSQL_HOST}:"
    f"{MYSQL_PORT}/{MYSQL_DATABASE}"
)

JDBC_DRIVER = "com.mysql.cj.jdbc.Driver"
JDBC_JAR = "/app/jars/mysql-connector-j-8.0.32.jar"

JDBC_PROPERTIES = {
    "user": MYSQL_USER,
    "password": MYSQL_PASSWORD,
    "driver": JDBC_DRIVER
}

# MySQL tables
MYSQL_BIO_TABLE = os.environ["MYSQL_BIO_TABLE"]
MYSQL_EVENTS_TABLE = os.environ["MYSQL_EVENTS_TABLE"]
MYSQL_OUTPUT_TABLE = os.environ["MYSQL_OUTPUT_TABLE"]

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
KAFKA_INPUT_TOPIC = os.environ["KAFKA_INPUT_TOPIC"]
KAFKA_OUTPUT_TOPIC = os.environ["KAFKA_OUTPUT_TOPIC"]

# Spark Kafka connector
KAFKA_PACKAGE = (
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"
)

# Spark Streaming checkpoint
CHECKPOINT_PATH = "/app/data/checkpoints/athlete_stream"