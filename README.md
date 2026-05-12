# Real-Time Order Analytics Pipeline

A real-time streaming data pipeline that ingests live e-commerce orders, processes them through a **Medallion Architecture** (Bronze → Silver → Gold), and produces live aggregations by city and product category.

Built locally using open-source tools that mirror a production **Azure Data Engineering** stack.

---

## Architecture

```
Python Producer → Apache Kafka → Spark Structured Streaming → Delta Lake
                                                            ├── Bronze (raw orders)
                                                            ├── Silver (cleaned & typed)
                                                            └── Gold (live aggregations)
```

| Local Tool | Azure Equivalent |
|---|---|
| Apache Kafka | Azure Event Hubs |
| Spark Structured Streaming | Azure Databricks |
| Delta Lake (local filesystem) | ADLS Gen2 |
| Medallion Architecture | Same pattern used in production |

---

## Tech Stack

- **Python 3.11** — order producer, pipeline orchestration
- **Apache Kafka 7.5** — real-time message streaming (Docker)
- **PySpark 3.5.1** — distributed stream processing
- **Delta Lake 3.2.0** — ACID transactions, schema evolution
- **Docker Desktop** — local Kafka + Zookeeper + Kafka UI
- **Faker** — synthetic e-commerce order generation

---

## Project Structure

```
realtime-orders-pipeline/
├── producer/
│   └── producer.py          # Generates fake orders → Kafka every second
├── consumer/
│   └── consumer.py          # Spark Streaming → Bronze/Silver/Gold Delta Lake
├── delta-output/
│   ├── bronze/orders/        # Raw orders (Delta format)
│   ├── silver/orders/        # Cleaned, typed orders
│   └── checkpoints/          # Spark streaming checkpoints
└── docker-compose.yml        # Kafka + Zookeeper + Kafka UI
```

---

## Pipeline Layers

### Bronze — Raw Ingestion
- Reads raw JSON messages from Kafka topic `orders`
- Writes to Delta Lake as-is with no transformations
- Equivalent to landing zone in ADLS Gen2

### Silver — Cleaned & Typed
- Filters out invalid records (`total_amount > 0`)
- Casts `order_timestamp` to proper timestamp type
- Casts `total_amount` to `DoubleType`
- Filters only valid statuses: `placed`, `confirmed`, `shipped`

### Gold — Aggregations
- Groups by `city` and `category`
- Computes `sum(total_amount)` and `count(order_id)`
- Prints live to console every 15 seconds
- Represents business-ready analytics layer

---

## Sample Output

```
Batch: 1
+-----------+-----------+-----------------+---------------+
|city       |category   |sum(total_amount)|count(order_id)|
+-----------+-----------+-----------------+---------------+
|Hyderabad  |Electronics|225000.0         |1              |
|Mumbai     |Grocery    |800.0            |1              |
|Bangalore  |Clothing   |1499.0           |1              |
|Delhi      |Electronics|256000.0         |3              |
|Pune       |Electronics|300000.0         |1              |
|Kolkata    |Books      |897.0            |3              |
+-----------+-----------+-----------------+---------------+
```

---

## How to Run

### Prerequisites
- Docker Desktop
- Python 3.11
- Java 11

### Step 1 — Start Kafka

```bash
docker-compose up -d
```

Kafka UI available at `http://localhost:8080`

### Step 2 — Set up Python environment

```bash
python -m venv .venv
.venv\Scripts\Activate.ps1        # Windows
pip install kafka-python faker pyspark==3.5.1 delta-spark==3.2.0
```

### Step 3 — Start the order producer

```bash
cd producer
python producer.py
```

### Step 4 — Start the Spark consumer (new terminal)

```bash
cd consumer
python consumer.py
```

---

## Key Concepts Demonstrated

- **Structured Streaming** — micro-batch processing with `trigger(processingTime="10 seconds")`
- **Medallion Architecture** — Bronze/Silver/Gold layering for data quality progression
- **Delta Lake** — ACID transactions, checkpointing, schema enforcement
- **Kafka integration** — PySpark reading from Kafka using `spark-sql-kafka` connector
- **Schema validation** — explicit `StructType` schema applied at ingestion

---

## Author

**Khushi Yadav** — Data Engineer  
[LinkedIn](https://linkedin.com/in/) | [GitHub](https://github.com/)

*Cognizant Technology Solutions | Azure Data Engineer*  
*Skills: PySpark · Databricks · Azure Data Factory · Delta Lake · Kafka · Medallion Architecture*
