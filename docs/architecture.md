# System Architecture — Heartbeat Monitoring System

## Data Flow Diagram

```
┌────────────────────────────────────────────────────────────────────────┐
│                        Docker Network: heartbeat_net                   │
│                                                                        │
│  ┌─────────────────┐      ┌────────────────────┐                       │
│  │  Data Generator  │      │   Apache ZooKeeper  │                      │
│  │  (Python)        │      │   port 2181         │                      │
│  │                  │      └────────┬───────────┘                      │
│  │  • 50 synthetic  │               │ manages                          │
│  │    customers     │      ┌────────▼───────────┐                      │
│  │  • Random walk   │      │   Apache Kafka 3.5  │                      │
│  │    simulation    │      │   port 9092 (int)   │                      │
│  │  • Age/activity  │      │   port 9093 (ext)   │                      │
│  │    profiles      │      │                     │                      │
│  └────────┬────────┘      │  Topics:             │                      │
│           │ generates      │  • heartbeat_        │                      │
│           ▼                │    readings (3 part) │                      │
│  ┌─────────────────┐      │  • heartbeat_dlq     │                      │
│  │  Kafka Producer  │─────▶│                     │                      │
│  │  (Python)        │ pub  └────────┬───────────┘                      │
│  │                  │               │ subscribes                        │
│  │  • Partition by  │      ┌────────▼───────────┐                      │
│  │    customer_id   │      │  Kafka Consumer      │                     │
│  │  • lz4 compress  │      │  (Python)            │                     │
│  │  • DLQ on error  │      │                      │                     │
│  └─────────────────┘      │  • Batch inserts      │                     │
│                            │  • Anomaly detection  │                     │
│                            │  • Manual offsets     │                     │
│                            └────────┬─────────────┘                    │
│                                     │ batch write                       │
│                                     ▼                                   │
│  ┌──────────────────────────────────────────────────────┐              │
│  │  PostgreSQL 15 + TimescaleDB          port 5432       │              │
│  │                                                        │              │
│  │  Tables:                   Views:                      │              │
│  │  • customers               • v_anomalies               │              │
│  │  • heartbeat_readings      • v_latest_readings         │              │
│  │    (hypertable,                                        │              │
│  │     7-day chunks,          Continuous Aggregates:      │              │
│  │     90-day retention)      • heartbeat_1min            │              │
│  └──────────────────────────────────────────────────────┘              │
│            │                                                             │
│            │ queries (PostgreSQL datasource)                             │
│            ▼                                                             │
│  ┌─────────────────────┐                                                │
│  │  Grafana 10.2        │                                               │
│  │  port 3000           │                                               │
│  │                      │                                               │
│  │  Dashboard panels:   │                                               │
│  │  • Avg HR over time  │                                               │
│  │  • Anomaly rate      │                                               │
│  │  • Status pie chart  │                                               │
│  │  • Anomaly table     │                                               │
│  │  • Summary stats     │                                               │
│  └─────────────────────┘                                               │
└────────────────────────────────────────────────────────────────────────┘
```

## Component Responsibilities

| Component | Technology | Role |
|-----------|-----------|------|
| `data_generator.py` | Python | Simulates 50 customers with physiologically realistic mean-reverting HR |
| `heartbeat_producer.py` | confluent-kafka | Serialises readings to JSON, publishes to Kafka, dead-letter queue on error |
| ZooKeeper | bitnami/zookeeper:3.8 | Kafka cluster coordination |
| Kafka | bitnami/kafka:3.5 | Durable message bus, 3 partitions keyed by customer_id |
| `heartbeat_consumer.py` | confluent-kafka + psycopg2 | Batch-reads from Kafka, classifies anomalies, bulk-inserts to DB |
| PostgreSQL + TimescaleDB | timescale/timescaledb:pg15 | Time-series storage, hypertable chunking, continuous aggregates |
| Grafana | grafana/grafana:10.2 | Real-time dashboard provisioned from config files |

## Key Design Decisions

### Kafka Partitioning
Messages are keyed by `customer_id`, ensuring all readings for a customer arrive in the same partition in order. This enables per-customer windowing without coordination.

### Batch Consumer with Manual Commits
The consumer accumulates readings up to `CONSUMER_BATCH_SIZE` (default 100) or `CONSUMER_BATCH_TIMEOUT_MS` (5 s), then does a single `execute_values` bulk insert followed by `commit()`. This gives 10–20× the throughput of per-message inserts while keeping at-least-once delivery semantics.

### TimescaleDB Hypertable
Raw readings land in a 7-day hypertable chunk. A continuous aggregate over 1-minute buckets is maintained for fast dashboard queries without full-scan cost on the raw table.

### Dead Letter Queue
Any message that fails to produce goes to `heartbeat_dlq` with an appended `dlq_reason` field so failed events are not silently lost.

### Mean-Reverting Random Walk
Each customer's heart rate moves by:
```
drift  = (baseline_hr - current_hr) × 0.05   # Ornstein–Uhlenbeck pull
noise  = N(0, std × 0.4)
new_hr = clamp(current_hr + drift + noise, 30, 220)
```
This ensures realistic variance without the HR drifting to physiologically impossible extremes.

## Throughput Estimates

With 50 customers and a 1-second interval:
- **Producer**: ~50 messages/second
- **Consumer**: batches of up to 100 records, flushed every 1–2 batches per second
- **Database**: ~50 rows/second (negligible for TimescaleDB)
- **Kafka lag**: typically 0–2 seconds behind producer
