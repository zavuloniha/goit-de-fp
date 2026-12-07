FROM python:3.11-slim-bookworm

# Встановлення Java для Apache Spark
RUN apt-get update && apt-get install -y \
    openjdk-17-jre-headless \
    procps \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Налаштування змінних оточення
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PYTHONUNBUFFERED=1
ENV PYSPARK_PYTHON=python3

# Робоча директорія
WORKDIR /app

# Встановлення Python-бібліотек
COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

CMD ["sleep", "infinity"]