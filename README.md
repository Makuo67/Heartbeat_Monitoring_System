# Real-Time Customer Heartbeat Monitoring System

A production-grade streaming data pipeline that simulates, ingests, processes, and visualises real-time heart rate data for 50 synthetic customers.

```
Data Generator ──► Kafka Producer ──► Kafka Topic ──► Kafka Consumer ──► TimescaleDB ──► Grafana
```

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Simulation | Python 3.11, Faker |
| Message Broker | Apache Kafka 3.5 + ZooKeeper 3.8 |
| Stream Processing | confluent-kafka (Python) |
| Storage | PostgreSQL 15 + TimescaleDB |
| Visualisation | Grafana 10.2 |
| Orchestration | Docker Compose |

---

## Prerequisites

- **Docker Engine** 20.10+ and **Docker Compose** 2.0+
- **Python 3.10+** (only needed if running services locally outside Docker)
- **Make** (optional — all commands also work without it)

---

## Quick Start (Full Docker Stack)

```bash
# 1. Clone and configure
git clone <repo-url>
cd Heartbeat_Monitoring_System
cp .env.example .env          # review defaults — works out of the box

# 2. Build images and start all services
docker-compose up -d --build

# 3. Watch logs
docker-compose logs -f producer consumer

# 4. Open Grafana
#    http://localhost:3000
#    Username: admin  |  Password: admin123
#    Navigate: Dashboards → Heartbeat → Heartbeat Monitoring
```

The `db_init` service seeds 50 customers, then `producer` and `consumer` start automatically.

---

## Local Development (Python on Host, Infrastructure in Docker)

```bash
# 1. Start only infrastructure
make infra                   # or: docker-compose up -d zookeeper kafka postgres grafana

# 2. Install Python dependencies
pip install -r requirements.txt

# 3. Copy and edit env — use external Kafka port 9093
cp .env.example .env

# 4. Seed the database
make init-db                 # or: PYTHONPATH=. python scripts/init_db.py

# 5. Start producer (Terminal 1)
make producer                # or: PYTHONPATH=. python -m src.producer.heartbeat_producer

# 6. Start consumer (Terminal 2)
make consumer                # or: PYTHONPATH=. python -m src.consumer.heartbeat_consumer

# 7. Health check
make health
```

---

## Configuration

All settings are read from environment variables. Copy `.env.example` to `.env` to override defaults.

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9093` | Broker address (use `kafka:9092` inside Docker) |
| `KAFKA_TOPIC` | `heartbeat_readings` | Primary data topic |
| `KAFKA_DLQ_TOPIC` | `heartbeat_dlq` | Dead-letter queue topic |
| `POSTGRES_HOST` | `localhost` | DB host |
| `POSTGRES_DB` | `heartbeat_db` | Database name |
| `POSTGRES_USER` | `heartbeat_user` | DB username |
| `POSTGRES_PASSWORD` | `heartbeat_pass` | DB password |
| `NUM_CUSTOMERS` | `50` | Simulated customers |
| `GENERATOR_INTERVAL` | `1.0` | Seconds between data batches |
| `ANOMALY_PROBABILITY` | `0.05` | Per-reading chance of anomaly (0–1) |
| `CONSUMER_BATCH_SIZE` | `100` | Records per DB insert batch |
| `CONSUMER_BATCH_TIMEOUT_MS` | `5000` | Max ms before forced flush |
| `LOG_LEVEL` | `INFO` | Python log level |

---

## Heart Rate Classification

| Status | Range | Clinical Meaning |
|--------|-------|-----------------|
| `normal` | 60–100 bpm | Healthy resting rate |
| `bradycardia` | 41–59 bpm | Slow heart rate |
| `tachycardia` | 101–149 bpm | Fast heart rate |
| `critical_low` | ≤ 40 bpm | Emergency — dangerously slow |
| `critical_high` | ≥ 150 bpm | Emergency — dangerously fast |

---

## Running Tests

```bash
# Unit tests only (no infrastructure required)
make test-unit

# All tests (integration tests auto-skip if infrastructure is down)
make test

# With coverage report
make test-cov
```

Unit tests cover: model serialisation/deserialisation, boundary conditions, generator simulation logic, consumer message parsing, and batch-flush triggers.

---

## Useful Commands

```bash
# View live logs
make logs

# Connect to PostgreSQL
make psql

# Query heart rate stats
make db-stats

# Check row counts
docker exec heartbeat_postgres psql -U heartbeat_user -d heartbeat_db \
  -c "SELECT COUNT(*) FROM heartbeat_readings;"

# Consume from Kafka CLI (inside container)
docker exec heartbeat_kafka \
  /opt/bitnami/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic heartbeat_readings \
  --from-beginning \
  --max-messages 10

# View anomalies in the last 10 minutes
docker exec heartbeat_postgres psql -U heartbeat_user -d heartbeat_db \
  -c "SELECT customer_name, heart_rate, status, recorded_at FROM v_anomalies WHERE recorded_at > NOW() - INTERVAL '10 minutes' LIMIT 20;"

# Tear down everything (including volumes)
make clean
```

---

## Project Structure

```
Heartbeat_Monitoring_System/
├── Dockerfile                         # Python service image
├── docker-compose.yml                 # Full stack: ZooKeeper, Kafka, PostgreSQL, Grafana, producer, consumer
├── Makefile                           # Developer convenience targets
├── requirements.txt
├── pytest.ini
├── .env.example                       # Environment variable template
│
├── src/
│   ├── config.py                      # Centralised env-driven configuration
│   ├── models.py                      # HeartbeatReading, CustomerProfile, HeartRateStatus
│   ├── generator/
│   │   └── data_generator.py          # Synthetic HR simulation (random walk)
│   ├── producer/
│   │   └── heartbeat_producer.py      # Kafka producer with DLQ
│   ├── consumer/
│   │   └── heartbeat_consumer.py      # Batch consumer with anomaly logging
│   └── database/
│       └── db_handler.py              # ThreadedConnectionPool + bulk inserts
│
├── sql/
│   ├── schema.sql                     # TimescaleDB hypertable, indexes, views, aggregates
│   └── sample_queries.sql             # Analytical query examples
│
├── scripts/
│   ├── init_db.py                     # Customer seeding (run once before producer)
│   └── health_check.py                # Connectivity probe for all services
│
├── tests/
│   ├── conftest.py
│   ├── test_models.py                 # Unit: serialisation, boundary conditions
│   ├── test_generator.py              # Unit: simulation, registry
│   └── test_pipeline.py              # Unit + integration: consumer logic, DB, Kafka
│
├── grafana/
│   ├── provisioning/
│   │   ├── datasources/postgresql.yml # Auto-configured PostgreSQL datasource
│   │   └── dashboards/provider.yml    # Dashboard folder config
│   └── dashboards/
│       └── heartbeat_monitoring.json  # Pre-built dashboard (8 panels)
│
└── docs/
    └── architecture.md                # Data flow diagram + design decisions
```

---

## Grafana Dashboard Panels

| Panel | Type | Description |
|-------|------|-------------|
| Average Heart Rate Over Time | Time series | 1-minute bucketed average BPM with threshold lines at 100 and 150 |
| Anomaly Rate | Bar chart | Count of non-normal readings per minute |
| Total Readings | Stat | Count of all readings in the selected time range |
| Anomalies (Last Hour) | Stat (colour-coded) | Green → yellow → red based on volume |
| Active Customers | Stat | Distinct customers with data in the last 5 minutes |
| Avg BPM (Last 5 min) | Stat | Current average with threshold background colour |
| Status Distribution | Pie chart | Proportion of normal vs. anomaly statuses |
| Recent Anomalies | Table | Last 100 anomalous readings with customer details |

---

## Troubleshooting

**Kafka consumer can't connect**
```bash
docker-compose logs kafka | tail -50
# Verify advertised listeners include your host address
```

**`init_db.py` foreign key errors**
```bash
docker-compose logs db_init
# Ensure db_init completed before producer started
```

**No data in Grafana**
- Set the time picker to *Last 5 minutes*
- Confirm producer and consumer are running: `docker-compose ps`
- Check DB has rows: `make db-stats`

**Port conflicts**
Edit `.env` and `docker-compose.yml` to change `9092`, `9093`, `5432`, or `3000` if they conflict with existing services.

---

## Architecture

See [docs/architecture.md](docs/architecture.md) for a full data-flow diagram and design decisions.
