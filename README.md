# Фінальний проєкт з курсу Data Engineering

## Опис проєкту

Метою проєкту є побудова двох end-to-end пайплайнів для обробки даних про олімпійських атлетів та результати спортивних змагань.

Проєкт складається з двох частин:

- **Building an End-to-End Streaming Pipeline** — потокова обробка даних за допомогою Apache Kafka, Spark Structured Streaming та MySQL.
- **Building an End-to-End Batch Data Lake** — пакетна обробка даних з використанням архітектури Landing, Bronze, Silver, Gold та оркестрацією через Apache Airflow.

Усі компоненти проєкту розгортаються локально за допомогою Docker Compose.

## 1. Використані технології

| Технологія | Версія |
|---|---|
| Python | 3.11 |
| Apache Spark | 3.5.5 |
| Apache Kafka | 3.9.1 |
| MySQL | 8.0 |
| Apache Airflow | 2.10.5 |
| Java | 17 |
| MySQL JDBC Connector | 8.0.32 |
| Docker / Docker Compose | — |
| Apache Parquet | — |

## 2. Структура проєкту

```text
goit-de-fp/
├── dags/
│   └── project_solution.py
├── part1_streaming/
│   ├── config.py
│   ├── load_mysql.py
│   ├── producer.py
│   └── streaming_pipeline.py
├── part2_batch/
│   ├── landing_to_bronze.py
│   ├── bronze_to_silver.py
│   └── silver_to_gold.py
├── data/
│   ├── landing/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── checkpoints/
├── jars/
├── screenshots/
├── .env.example
├── .gitignore
├── Dockerfile
├── Dockerfile.airflow
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## 3. Частина 1. Building an End-to-End Streaming Pipeline

### Архітектура

```text
MySQL (athlete_event_results)
              |
              v
Kafka (athlete_event_results)
              |
              v
Spark Structured Streaming <-- MySQL (athlete_bio)
              |
              v
    Join and Aggregation
              |
              v
         foreachBatch
          /        \
         v          v
      Kafka        MySQL
   athlete_enriched_agg
```

### Етапи реалізації

1. Завантаження вихідних CSV-файлів у MySQL.
2. Зчитування фізичних показників атлетів за допомогою Spark JDBC.
3. Фільтрація порожніх та нечислових значень зросту і ваги.
4. Зчитування результатів змагань з MySQL та запис у Kafka-топік `athlete_event_results` у форматі JSON.
5. Зчитування потокових даних з Kafka та перетворення JSON у DataFrame.
6. Об'єднання потокових даних із біологічними даними за ключем `athlete_id`.
7. Агрегація середнього зросту та ваги за колонками `sport`, `medal`, `sex`, `country_noc`.
8. Додавання часової мітки виконання розрахунків.
9. Запис результатів за допомогою `foreachBatch` у Kafka та MySQL.

Для збереження стану потокової обробки використовуються Spark checkpoints.

### Результати виконання

- Завантажено записів `athlete_bio`: 155 861.
- Завантажено записів `athlete_event_results`: 316 834.
- Валідних записів фізичних показників: 104 151.
- Видалено невалідних записів: 51 710.
- Опубліковано вхідних повідомлень у Kafka: 316 834.
- Записано агрегованих рядків у MySQL під час демонстраційного запуску: 12 373.

Вихідний Kafka-топік: `athlete_enriched_agg`.

Вихідна таблиця MySQL: `olympic_dataset.athlete_enriched_agg`.

## 4. Частина 2. Building an End-to-End Batch Data Lake

### Архітектура

```text
FTP / HTTPS
     |
     v
Landing (CSV)
     |
     v
Bronze (Parquet)
     |
     v
Silver (Cleaned Parquet)
     |
     v
Gold (Aggregated Parquet)
```

### Landing → Bronze

Файл `landing_to_bronze.py`:

- завантажує CSV-файли із сервера;
- зчитує дані за допомогою Spark;
- зберігає таблиці у форматі Parquet у директорії `data/bronze/`;
- виводить DataFrame за допомогою `df.show()`.

### Bronze → Silver

Файл `bronze_to_silver.py`:

- зчитує таблиці Bronze;
- виконує очищення текстових колонок;
- видаляє дублікати;
- зберігає очищені дані у директорії `data/silver/`;
- виводить результати обробки.

### Silver → Gold

Файл `silver_to_gold.py`:

- зчитує таблиці Silver;
- об'єднує дані за ключем `athlete_id`;
- розраховує середній зріст та вагу атлетів;
- групує дані за видом спорту, медаллю, статтю та країною;
- додає колонку `timestamp`;
- зберігає результат у `data/gold/avg_stats`.

### Оркестрація Apache Airflow

DAG `project_solution` забезпечує послідовне виконання трьох Spark jobs:

```text
landing_to_bronze
        |
        v
bronze_to_silver
        |
        v
silver_to_gold
```

Для запуску використовується `SparkSubmitOperator` із підключенням `spark_default` у локальному режимі Spark.

Періодичність запуску DAG — `@daily`.

### Результати виконання

- Кількість записів після об'єднання: 229 373.
- Кількість агрегованих записів Gold: 10 916.
- Усі три завдання Airflow DAG завершилися зі статусом `success`.

## 5. Інструкція запуску

### 5.1. Підготовка середовища

Необхідно встановити Docker та Docker Compose. Для Windows можна використовувати Docker Desktop із WSL 2.

Після клонування репозиторію перейти до директорії проєкту:

```bash
cd goit-de-fp
```

Створити файл змінних оточення:

```bash
cp .env.example .env
```

Встановити власні паролі MySQL у файлі `.env`.

### 5.2. Підготовка директорій та даних

```bash
mkdir -p data/{landing,bronze,silver,gold,checkpoints}
mkdir -p jars
```

Завантажити вихідні CSV-файли:

```bash
curl -fL https://ftp.goit.study/neoversity/athlete_bio.csv \
  -o data/landing/athlete_bio.csv

curl -fL https://ftp.goit.study/neoversity/athlete_event_results.csv \
  -o data/landing/athlete_event_results.csv
```

Завантажити MySQL JDBC Connector:

```bash
curl -fL https://repo.maven.apache.org/maven2/com/mysql/mysql-connector-j/8.0.32/mysql-connector-j-8.0.32.jar \
  -o jars/mysql-connector-j-8.0.32.jar
```

Надати контейнерам доступ до директорії даних:

```bash
sudo chgrp -R 0 data
sudo chmod -R g+rwX data
sudo find data -type d -exec chmod g+s {} +
```

### 5.3. Запуск Docker-контейнерів

```bash
docker compose up -d --build mysql kafka spark
```

Перевірити стан контейнерів:

```bash
docker compose ps
```

Дочекатися статусу `healthy` для MySQL та готовності Kafka.

### 5.4. Завантаження даних у MySQL

```bash
docker exec fp-spark python /app/part1_streaming/load_mysql.py
```

### 5.5. Створення Kafka-топіків

```bash
docker exec fp-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create --if-not-exists \
  --topic athlete_event_results \
  --partitions 3 \
  --replication-factor 1
```

```bash
docker exec fp-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create --if-not-exists \
  --topic athlete_enriched_agg \
  --partitions 3 \
  --replication-factor 1
```

### 5.6. Запуск Kafka Producer

```bash
docker exec fp-spark python /app/part1_streaming/producer.py
```

### 5.7. Запуск Streaming Pipeline

```bash
docker exec fp-spark python /app/part1_streaming/streaming_pipeline.py
```

Після обробки даних перевірити результати в окремому терміналі.

### 5.8. Перевірка результатів Kafka

```bash
docker exec fp-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic athlete_enriched_agg \
  --from-beginning \
  --max-messages 10
```

### 5.9. Перевірка результатів MySQL

```bash
docker exec -it fp-mysql mysql -u fp_user -p olympic_dataset
```

Виконати SQL-запити:

```sql
SHOW TABLES;

SELECT COUNT(*) FROM athlete_enriched_agg;

SELECT *
FROM athlete_enriched_agg
ORDER BY timestamp DESC
LIMIT 20;
```

Після завершення перевірки зупинити Streaming Pipeline.

### 5.10. Запуск Apache Airflow

```bash
docker compose up -d --build airflow
```

Перевірити логи:

```bash
docker compose logs --tail=100 airflow
```

Відкрити вебінтерфейс:

http://localhost:8081

Для авторизації використовувати облікові дані, створені під час запуску Airflow Standalone.

Знайти DAG `project_solution`, активувати його та запустити через Trigger DAG або дочекатися запланованого запуску.

Після завершення перевірити статуси завдань у вкладці Graph та результати обробки у вкладці Logs.

### 5.11. Зупинка контейнерів

```bash
docker compose down
```

Docker volumes з даними при цьому зберігаються.

## 6. Порти сервісів

| Сервіс | Адреса |
|---|---|
| MySQL | localhost:3308 |
| Kafka | localhost:9094 |
| Airflow | localhost:8081 |

Для взаємодії між контейнерами використовуються внутрішні адреси `mysql:3306` та `kafka:9092`.

## 7. Безпека та конфігурація

Облікові дані MySQL зберігаються у файлі `.env` та передаються через змінні оточення.

Файл `.env`, вихідні дані, Parquet-файли, JDBC-драйвер, checkpoints, кеш Python та логи виключені з Git за допомогою `.gitignore`.

Для відтворення конфігурації використовується `.env.example`.

## 8. Скриншоти результатів

До проєкту додаються скриншоти:

**Частина 1:**

- результати агрегації у MySQL;
- повідомлення з вихідного Kafka-топіку.

**Частина 2:**

- результати Landing → Bronze;
- результати Bronze → Silver;
- результати Silver → Gold;
- граф успішно виконаного Airflow DAG.

## 9. Висновок

У межах фінального проєкту реалізовано потоковий та пакетний пайплайни обробки даних про олімпійських атлетів.

Streaming Pipeline забезпечує зчитування, фільтрацію, об'єднання, агрегацію та запис потокових даних у Kafka і MySQL.

Batch Data Lake реалізує багаторівневу архітектуру Landing, Bronze, Silver та Gold з автоматизацією ETL-процесів через Apache Airflow.

Обидві частини проєкту успішно виконано в локальному Docker-середовищі, що підтверджується результатами виконання та скриншотами.

