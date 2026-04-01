# Real-Time Weather Data Pipeline

A production-grade real-time data engineering pipeline that ingests live weather data from the OpenWeatherMap API, streams it through Apache Kafka, processes it with Apache Spark Structured Streaming, stores it in ClickHouse, and visualizes it on a Streamlit dashboard — all monitored with Prometheus and Grafana.

---

## Architecture

```
OpenWeather API
      │
      ▼
Weather Producer (Python)
      │
      ▼
Apache Kafka ──── Topic: weather_raw
      │
      ▼
Spark Structured Streaming
      │
      ├──────────────────────┐
      ▼                      ▼
ClickHouse DB           MinIO Storage
      │                  (Parquet)
      ▼
Streamlit Dashboard

cAdvisor + Node Exporter
      │
      ▼
Prometheus ──► Grafana
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Data Source | OpenWeatherMap API |
| Message Broker | Apache Kafka + Zookeeper |
| Stream Processing | Apache Spark 4.1.1 Structured Streaming |
| Storage (Hot) | ClickHouse 23.8 |
| Storage (Cold) | MinIO (S3-compatible) |
| Visualization | Streamlit |
| Monitoring | Prometheus + Grafana + cAdvisor + Node Exporter |
| Containerization | Docker + Docker Compose |

---

## Project Structure

```
weather-pipeline/
├── docker-compose.yml
├── producer/
│   ├── producer.py          # Fetches weather data and publishes to Kafka
│   ├── requirements.txt
│   └── venv/
├── spark/
│   └── streaming_job.py     # Spark Structured Streaming job
├── clickhouse/
│   └── init.sql             # Table schema
├── streamlit/
│   ├── dashboard.py         # Real-time dashboard
│   ├── Dockerfile
│   └── requirements.txt
└── monitoring/
    ├── prometheus.yml        # Prometheus scrape config
    └── jmx_exporter.yml      # Kafka JMX metrics config
```

---

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with Docker Compose)
- Python 3.9+
- [OpenWeatherMap API key](https://openweathermap.org/api) (free tier)
- Git Bash or PowerShell (Windows)

---

## Quick Start

### 1. Clone the repository

```bash
git clone https://github.com/YOUR_USERNAME/weather-pipeline.git
cd weather-pipeline
```

### 2. Add your API key

Open `producer/producer.py` and replace the API key:

```python
API_KEY = "your_openweathermap_api_key_here"
```

### 3. Start all services

```bash
docker compose up -d
```

Wait ~30 seconds for all services to initialize, then verify:

```bash
docker compose ps
```

All 11 services should show `Up`.

### 4. Start the weather producer

```bash
cd producer
python -m venv venv
source venv/Scripts/activate   # Windows Git Bash
# or: source venv/bin/activate  # Linux/Mac
pip install -r requirements.txt
python producer.py
```

You should see live weather data being sent:
```
Sent: {'city': 'London', 'temperature': 12.3, 'humidity': 78, ...}
Sent: {'city': 'Karachi', 'temperature': 29.9, 'humidity': 45, ...}
```

### 5. Submit the Spark streaming job

Open a new terminal and run:

```bash
# Copy job into container
docker cp spark/streaming_job.py spark-master:/opt/spark/work-dir/streaming_job.py

# Submit (Windows Git Bash)
winpty docker exec -it spark-master \
  //opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0,com.clickhouse:clickhouse-jdbc:0.6.0,org.apache.httpcomponents.client5:httpclient5:5.3.1" \
    //opt/spark/work-dir/streaming_job.py

# Submit (Linux/Mac/PowerShell)
docker exec -it spark-master \
  /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0,com.clickhouse:clickhouse-jdbc:0.6.0,org.apache.httpcomponents.client5:httpclient5:5.3.1" \
    /opt/spark/work-dir/streaming_job.py
```

You should see:
```
🚀 Streaming started. Waiting for data...
✅ Batch 0: wrote 5 rows to ClickHouse
✅ Batch 1: wrote 5 rows to ClickHouse
```

---

## Service URLs

| Service | URL | Credentials |
|---|---|---|
| Streamlit Dashboard | http://localhost:8501 | — |
| Spark Master UI | http://localhost:8080 | — |
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | — |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| ClickHouse HTTP | http://localhost:8123 | — |
| cAdvisor | http://localhost:8081 | — |

---

## Data Flow Details

### Producer
- Fetches weather data every **60 seconds** for 5 cities: London, New York, Tokyo, Karachi, Dubai
- Publishes JSON records to Kafka topic `weather_raw`

### Kafka
- Single broker setup on port `9092`
- Topic `weather_raw` with auto-creation enabled

### Spark Structured Streaming
- Reads from `weather_raw` topic continuously
- Parses JSON, casts timestamps
- Writes to ClickHouse every **30 seconds** via JDBC
- Uses `foreachBatch` for reliable writes

### ClickHouse
- Table: `weather.readings`
- Engine: `MergeTree()` ordered by `(city, timestamp)`
- Stores: city, timestamp, temperature, humidity, pressure, wind_speed, description

### Streamlit Dashboard
- Auto-refreshes every **30 seconds**
- Shows: metrics summary, temperature line chart, humidity bar chart, wind speed chart, raw data table

### Monitoring
- **Prometheus** scrapes Kafka JMX metrics, cAdvisor (container metrics), and Node Exporter (host metrics)
- **Grafana** visualizes all metrics — import dashboard ID `3662` for container monitoring

---

## Cities Tracked

| City | Country |
|---|---|
| London | United Kingdom |
| New York | United States |
| Tokyo | Japan |
| Karachi | Pakistan |
| Dubai | UAE |

To add or change cities, edit the `CITIES` list in `producer/producer.py`.

---

## Troubleshooting

### Spark version mismatch
Ensure you use `spark-sql-kafka-0-10_2.13:4.1.0` — the `_2.13` suffix must match Spark 4.1.1's Scala version.

### Git Bash path conversion (Windows)
Prefix container paths with `//` and use `winpty`:
```bash
winpty docker exec -it spark-master //opt/spark/bin/spark-submit ...
```

### Stale checkpoint error
Clear the checkpoint and resubmit:
```bash
winpty docker exec -it spark-master bash -c "rm -rf /tmp/ch_checkpoint"
```

### pip permission denied (Windows)
Use a local virtual environment instead of system Python:
```bash
python -m venv venv
source venv/Scripts/activate
pip install -r requirements.txt
```

### No data in dashboard
1. Confirm producer is running and printing `Sent:` messages
2. Confirm Spark job shows `✅ Batch N: wrote X rows`
3. Check ClickHouse directly: `http://localhost:8123/?query=SELECT count() FROM weather.readings`

---

## Grafana Setup

1. Open http://localhost:3000 and log in (admin/admin)
2. Go to **Connections → Data Sources → Add new**
3. Select **Prometheus** and set URL to `http://prometheus:9090`
4. Click **Save & Test**
5. Go to **Dashboards → Import** and enter ID `3662` for Docker container monitoring

---

## Stopping the Pipeline

```bash
# Stop Spark job: Ctrl+C in the spark-submit terminal

# Stop the producer: Ctrl+C in the producer terminal

# Stop all Docker services
docker compose down

# Stop and remove all data volumes
docker compose down -v
```

---

## Future Improvements

- [ ] Add MinIO (S3) cold storage for Parquet archiving
- [ ] Add Kafka Schema Registry for schema enforcement
- [ ] Deploy on Kubernetes with Helm charts
- [ ] Add alerting rules in Grafana (e.g. temperature threshold alerts)
- [ ] Expand to 20+ cities
- [ ] Add data quality checks with Great Expectations
- [ ] CI/CD pipeline with GitHub Actions

---

## Author

Built as a real-time data engineering portfolio project demonstrating end-to-end stream processing with modern open-source tools.

---

## License

MIT License — free to use and modify.
