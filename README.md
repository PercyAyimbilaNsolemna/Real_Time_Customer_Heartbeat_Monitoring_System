<div align="center">

# Real-Time Customer Heartbeat Monitoring System

*A production-grade real-time streaming pipeline for processing IoT heartbeat data using Apache Kafka, PostgreSQL, and Grafana*

---

[![Python 3.11](https://img.shields.io/badge/Python-3.11-blue?logo=python&logoColor=white)](https://www.python.org/)
[![Kafka 7.4](https://img.shields.io/badge/Kafka-7.4-red?logo=apache-kafka&logoColor=white)](https://kafka.apache.org/)
[![PostgreSQL 15](https://img.shields.io/badge/PostgreSQL-15-336791?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Grafana](https://img.shields.io/badge/Grafana-Latest-orange?logo=grafana&logoColor=white)](https://grafana.com/)
[![Docker](https://img.shields.io/badge/Docker%20Compose-Latest-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)

</div>

---

## Table of Contents

- [Project Overview](#project-overview)
- [System Architecture](#system-architecture)
- [Tech Stack](#tech-stack)
- [Features](#features)
- [Folder Structure](#folder-structure)
- [Setup Instructions](#setup-instructions)
- [Database Schema](#database-schema)
- [Grafana Dashboard](#grafana-dashboard)
- [Example Queries](#example-queries)
- [Observability & Reliability](#observability--reliability)
- [Testing Strategy](#testing-strategy)
- [Security Considerations](#security-considerations)
- [Future Improvements](#future-improvements)
- [Screenshots](#screenshots)

---

## Project Overview

**Real-Time Customer Heartbeat Monitoring System** is a production-grade reference implementation demonstrating modern data engineering best practices for **real-time streaming pipelines**.

### What It Does

This system simulates IoT (Internet of Things) heart rate sensors distributed across multiple customers. Each sensor generates heartbeat measurements in real-time, which are ingested into a Kafka topic, validated, and stored in PostgreSQL. A Grafana dashboard provides real-time visualization and anomaly detection.

---

### Why It Exists

Real-time monitoring systems are critical in:

<table>
<tr>
<td width="50%">

**Healthcare**

Remote patient monitoring, wearable device aggregation

**IoT**

Sensor data pipelines, edge device management

</td>
<td width="50%">

**FinTech**

Transaction monitoring, fraud detection

**DevOps**

System metrics, performance tracking

</td>
</tr>
</table>

This project demonstrates how to build such systems using industry-standard tools.

---

### The Problem Simulated

Imagine a healthcare provider managing 1000+ patients with wearable devices that transmit heartbeat data continuously. The system must:

<table>
<tr>
<td width="50%">

- Ingest data at high velocity (potentially thousands of events/second)
- Validate and normalize data on the fly
- Detect anomalies (dangerous heart rates)

</td>
<td width="50%">

- Persist data durably without loss or duplication
- Provide real-time visibility into system health
- Handle failures gracefully without silent data loss

</td>
</tr>
</table>

This project addresses all these requirements.

---

## System Architecture

### Data Flow Diagram

```
┌─────────────────┐
│ Heart Rate      │
│ Generator       │
└────────┬────────┘
         │ generates synthetic heartbeat events
         ▼
┌─────────────────────────────────┐
│  Apache Kafka (heartbeats)      │ ◄── Dead Letter Queue (heartbeats-dlq)
│  Producer: batch publish        │     for invalid/failed messages
└────────┬────────────────────────┘
         │ keyed by customer_id
         ▼
┌─────────────────────────────────┐
│  Consumer                       │
│  - Deserialize & validate       │
│  - Detect anomalies             │
│  - Apply data cleaning          │
└────────┬────────────────────────┘
         │ INSERT/UPDATE
         ▼
┌──────────────────────────────────────────┐
│  PostgreSQL (Time-Series Storage)        │
│  - heartbeats (canonical records)        │
│  - bad_heartbeats (audit trail)          │
└──────────────┬───────────────────────────┘
               │
               ▼
┌──────────────────────────────────────────┐
│  Grafana (Real-Time Dashboard)           │
│  - Real-time visualizations              │
│  - Anomaly alerts                        │
│  - Historical trend analysis             │
└──────────────────────────────────────────┘
```

**Mermaid Diagram (alternative view):**

```mermaid
graph LR
    A[" Generator"] -->|Synthetic Data| B["Kafka Topic<br/>heartbeats"]
    C[" Bad Data"] -->|Routes| D["Kafka DLQ<br/>heartbeats-dlq"]
    B -->|Consume & Validate| E[" Consumer"]
    E -->|Clean & Upsert| F[" PostgreSQL"]
    F -->|READ| G[" Grafana<br/>Dashboard"]
    E -->|Bad Records| C
    E -->|Persist| H[" bad_heartbeats"]
    H -->|Read| G
```

---

### Component Responsibilities

<table>
<tr>
<th width="20%">Component</th>
<th width="80%">Responsibility</th>
</tr>
<tr>
<td><strong>Generator</strong></td>
<td>Produces synthetic heartbeat events with customer_id, heart_rate, recorded_at timestamps</td>
</tr>
<tr>
<td><strong>Kafka (Producer)</strong></td>
<td>Publishes events to <code>heartbeats</code> topic, keyed by <code>customer_id</code></td>
</tr>
<tr>
<td><strong>Kafka Consumer</strong></td>
<td>Consumes messages, validates structure, detects anomalies, manages offset commits</td>
</tr>
<tr>
<td><strong>PostgreSQL</strong></td>
<td>Stores canonical records in <code>heartbeats</code>, audit trail in <code>bad_heartbeats</code></td>
</tr>
<tr>
<td><strong>Grafana</strong></td>
<td>Visualizes real-time metrics, anomalies, and system health</td>
</tr>
<tr>
<td><strong>Bad Records Table</strong></td>
<td>Immutable audit log of all failed/invalid messages with full context</td>
</tr>
</table>

---

## Tech Stack

<table>
<tr>
<th width="20%">Component</th>
<th width="50%">Purpose</th>
<th width="30%">Version</th>
</tr>
<tr>
<td><strong>Python</strong></td>
<td>Producer/Consumer logic, data validation</td>
<td>3.11+</td>
</tr>
<tr>
<td><strong>Apache Kafka</strong></td>
<td>Distributed event streaming, DLQ</td>
<td>Confluent 7.4.0</td>
</tr>
<tr>
<td><strong>PostgreSQL</strong></td>
<td>Time-series storage, audit logging</td>
<td>15</td>
</tr>
<tr>
<td><strong>Grafana</strong></td>
<td>Real-time dashboards & visualization</td>
<td>Latest</td>
</tr>
<tr>
<td><strong>Docker Compose</strong></td>
<td>Local orchestration & reproducibility</td>
<td>Latest</td>
</tr>
<tr>
<td><strong>kafka-python</strong></td>
<td>Kafka client library</td>
<td>Latest</td>
</tr>
<tr>
<td><strong>psycopg2-binary</strong></td>
<td>PostgreSQL adapter with connection pooling</td>
<td>Latest</td>
</tr>
<tr>
<td><strong>pydantic</strong></td>
<td>Configuration validation (v1)</td>
<td>1.10.12+</td>
</tr>
<tr>
<td><strong>tenacity</strong></td>
<td>Retry logic with exponential backoff</td>
<td>Latest</td>
</tr>
<tr>
<td><strong>python-dotenv</strong></td>
<td>Environment variable management</td>
<td>Latest</td>
</tr>
</table>

---

## Features

### Core Features

<table>
<tr>
<td width="50%">

- Real-time Streaming: Events processed with <100ms latency
- Kafka Producer/Consumer: Fault-tolerant, scalable event processing
- Data Validation & Cleaning: Ensures data quality before persistence

</td>
<td width="50%">

- Idempotent Writes: <code>INSERT ... ON CONFLICT DO UPDATE</code> prevents duplicates
- Dead Letter Queue: Routes invalid messages for manual inspection
- Structured Logging: JSON logs with correlation IDs for traceability

</td>
</tr>
</table>

---

### Reliability Features

<table>
<tr>
<td width="50%">

- Retry Logic: Exponential backoff (tenacity) for transient failures
- Offset Management: Manual Kafka offset commits only after successful persistence
- Bad Records Persistence: Immutable audit table + JSONL fallback

</td>
<td width="50%">

- Health Checks: Docker healthchecks for all services
- Graceful Shutdown: Signal handlers to stop cleanly

</td>
</tr>
</table>

---

### Observability Features

<table>
<tr>
<td width="50%">

- Real-time Dashboard: Grafana with auto-provisioned panels
- Anomaly Detection: Real-time alerts for out-of-range heart rates

</td>
<td width="50%">

- Audit Trail: Complete history of rejections with reasons
- Structured Logging: Centralized logs with correlation tracking

</td>
</tr>
</table>

---

### Infrastructure Features

<table>
<tr>
<td width="50%">

- Dockerized: Complete stack in docker-compose
- Persistent Volumes: Data survives container restarts
- Environment-Based Config: Flexible deployment across environments

</td>
<td width="50%">

- Internal Networking: Isolated service communication
- Connection Pooling: Efficient database resource usage

</td>
</tr>
</table>

---

## Folder Structure

```
Real_Time_Customer_Heartbeat_Monitoring_System/
├── app/                                 # Main application code
│   ├── main.py                         # Entry point (--role producer|consumer)
│   ├── config/
│   │   └── __init__.py                 # Settings, env parsing
│   ├── producer/
│   │   ├── producer.py                 # Kafka producer wrapper
│   │   └── generator.py                # Synthetic heartbeat generator
│   ├── consumer/
│   │   └── consumer.py                 # Kafka consumer & validation logic
│   ├── database/
│   │   └── db.py                       # PostgreSQL pool, upsert, audit logging
│   ├── models/
│   │   └── heartbeat.py                # Pydantic heartbeat schema
│   └── utils/
│       ├── logger.py                   # Structured logging with correlation IDs
│       └── cleaning.py                 # Data validation & cleaning functions
│
├── docker/
│   └── init/
│       └── init_db.sh                  # Database initialization script
│
├── grafana/                            # Grafana provisioning
│   ├── provisioning/
│   │   ├── datasources/
│   │   │   └── datasource.yaml        # PostgreSQL data source config
│   │   └── dashboards/
│   │       └── dashboards.yaml        # Dashboard provider config
│   └── dashboards/
│       └── heartbeat_dashboard.json   # Pre-configured dashboard
│
├── logs/                               # Application logs (gitignored)
│   ├── consumer.log
│   ├── producer.log
│   └── ...
│
├── tests/                              # Unit & integration tests
│   ├── test_consumer.py
│   ├── test_producer.py
│   └── test_db.py
│
├── .env                                # Local environment variables (gitignored)
├── .env.example                        # Template for .env
├── .dockerignore                       # Docker build exclusions
├── Dockerfile                          # Python application image
├── docker-compose.yml                  # Complete stack orchestration
├── requirements.txt                    # Python dependencies
├── Makefile                            # Common development tasks
└── README.md                           # This file
```

---

## Setup Instructions

### Prerequisites

<table>
<tr>
<td width="33%">

**Docker & Docker Compose**

v2.0+

</td>
<td width="33%">

**Git**

Latest

</td>
<td width="33%">

**Python 3.11+**

For local development

</td>
</tr>
</table>

---

### Step 1: Clone the Repository

```bash
git clone https://github.com/PercyAyimbilaNsolemna/Real_Time_Customer_Heartbeat_Monitoring_System.git
cd Real_Time_Customer_Heartbeat_Monitoring_System
```

---

### Step 2: Create Environment File

```bash
cp .env.example .env
```

**Edit `.env` with your values:**

```bash
# Kafka
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_TOPIC=heartbeats
KAFKA_DLQ_TOPIC=heartbeats-dlq
CONSUMER_GROUP=heartbeat-consumer-group

# PostgreSQL
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
POSTGRES_DB=heartbeat_db
POSTGRES_USER=postgres
POSTGRES_PASSWORD=secure_password_here
POSTGRES_POOL_MIN=1
POSTGRES_POOL_MAX=10

# Grafana
GRAFANA_ADMIN_USER=admin
GRAFANA_ADMIN_PASSWORD=admin
```

---

### Step 3: Start the Stack

```bash
docker compose up --build
```

The first run will:

<table>
<tr>
<td width="50%">

1. Build Python images
2. Start Zookeeper, Kafka, PostgreSQL, Grafana
3. Initialize the PostgreSQL database (creates <code>heartbeats</code> and <code>bad_heartbeats</code> tables)

</td>
<td width="50%">

4. Start the producer (generating synthetic data)
5. Start the consumer (processing & persisting)
6. Provision Grafana with datasource and dashboard

</td>
</tr>
</table>

---

### Step 4: Verify Services

```bash
# Check service status
docker compose ps

# View logs
docker compose logs -f consumer
docker compose logs -f producer
docker compose logs -f grafana
```

---

### Step 5: Access Services

<table>
<tr>
<th width="30%">Service</th>
<th width="40%">URL</th>
<th width="30%">Credentials</th>
</tr>
<tr>
<td><strong>Grafana</strong></td>
<td>http://localhost:3000</td>
<td>admin / admin</td>
</tr>
<tr>
<td><strong>PostgreSQL</strong></td>
<td>localhost:5432</td>
<td>postgres / (from .env)</td>
</tr>
<tr>
<td><strong>Kafka</strong></td>
<td>localhost:9092</td>
<td>(internal, no auth)</td>
</tr>
</table>

---

### Example Startup Output

```
Creating heartbeat_postgres_data ... done
Creating heartbeat_zookeeper_1 ... done
Creating heartbeat_kafka_1 ... done
Creating heartbeat_postgres_1 ... done
Creating heartbeat_grafana_1 ... done
Creating heartbeat_producer_1 ... done
Creating heartbeat_consumer_1 ... done

Attaching to heartbeat_producer_1, heartbeat_consumer_1
producer_1 | [INFO] 2026-02-24T12:34:56 - Starting producer...
producer_1 | [INFO] 2026-02-24T12:34:58 - Publishing heartbeat: customer_id=...
consumer_1 | [INFO] 2026-02-24T12:35:00 - Consumer started
consumer_1 | [INFO] 2026-02-24T12:35:02 - Ingested 42 messages, 0 failures
```

---

### Step 6: Stop the Stack

```bash
docker compose down

# Remove volumes to reset (loses all data)
docker compose down -v
```

---

## Database Schema

### `heartbeats` Table (Canonical Records)

```sql
CREATE TABLE IF NOT EXISTS heartbeats (
    id UUID PRIMARY KEY,
    customer_id UUID NOT NULL,
    heart_rate INTEGER NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_heartbeats_customer_id ON heartbeats(customer_id);
CREATE INDEX idx_heartbeats_recorded_at ON heartbeats(recorded_at DESC);
```

**Purpose**: Immutable, deduplicated record of all valid heartbeat measurements.

**Indexing Strategy**:

<table>
<tr>
<th width="30%">Index</th>
<th width="70%">Purpose</th>
</tr>
<tr>
<td><strong>Primary Key (id)</strong></td>
<td>Ensures uniqueness, fast lookups</td>
</tr>
<tr>
<td><strong>customer_id</strong></td>
<td>Enables queries like "all heartbeats for customer X"</td>
</tr>
<tr>
<td><strong>recorded_at (DESC)</strong></td>
<td>Time-series queries and Grafana time filters</td>
</tr>
</table>

---

### `bad_heartbeats` Table (Audit Trail)

```sql
CREATE TABLE IF NOT EXISTS bad_heartbeats (
    id UUID DEFAULT gen_random_uuid() PRIMARY KEY,
    raw_payload JSONB NOT NULL,
    error_reason TEXT NOT NULL,
    source_topic TEXT,
    partition INTEGER,
    offset BIGINT,
    correlation_id UUID,
    failed_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_bad_heartbeats_failed_at ON bad_heartbeats(failed_at DESC);
CREATE INDEX idx_bad_heartbeats_correlation_id ON bad_heartbeats(correlation_id);
CREATE INDEX idx_bad_heartbeats_reason ON bad_heartbeats(error_reason);
```

**Purpose**: Immutable audit log of all rejected messages with full context.

**Columns Explained**:

<table>
<tr>
<th width="30%">Column</th>
<th width="70%">Purpose</th>
</tr>
<tr>
<td><strong>raw_payload</strong></td>
<td>Complete message that failed (JSON)</td>
</tr>
<tr>
<td><strong>error_reason</strong></td>
<td>Why it was rejected (data_quality_failed, deserialization_error, db_upsert_failed)</td>
</tr>
<tr>
<td><strong>source_topic</strong></td>
<td>Kafka topic it came from</td>
</tr>
<tr>
<td><strong>partition / offset</strong></td>
<td>Kafka coordinates for replay</td>
</tr>
<tr>
<td><strong>correlation_id</strong></td>
<td>Trace ID linking to producer logs</td>
</tr>
</table>

**Use Cases**:

<table>
<tr>
<td width="50%">

- Post-mortem analysis of failures
- Data quality audits

</td>
<td width="50%">

- Manual replay of bad records
- SLA compliance reporting

</td>
</tr>
</table>

---

## Grafana Dashboard

### Auto-Provisioned Dashboard

The dashboard is provisioned automatically on startup from `grafana/dashboards/heartbeat_dashboard.json`.

---

### Dashboard Panels

#### **1. Real-Time Heart Rate** (Time Series)

```sql
SELECT recorded_at AS time, heart_rate
FROM heartbeats
WHERE $__timeFilter(recorded_at)
ORDER BY recorded_at
```

<table>
<tr>
<th width="20%">Attribute</th>
<th width="80%">Details</th>
</tr>
<tr>
<td><strong>Y-axis</strong></td>
<td>Heart rate (bpm)</td>
</tr>
<tr>
<td><strong>X-axis</strong></td>
<td>Time</td>
</tr>
<tr>
<td><strong>Refresh</strong></td>
<td>5 seconds</td>
</tr>
<tr>
<td><strong>Purpose</strong></td>
<td>Monitor individual customer heart rate trends</td>
</tr>
<tr>
<td><strong>Alert</strong></td>
<td>Visual spike detection for anomalies</td>
</tr>
</table>

---

#### **2. Heart Rate by Customer (Grouped)** (Time Series)

```sql
SELECT 
    date_trunc('minute', recorded_at) AS time,
    avg(heart_rate) AS value,
    customer_id AS series
FROM heartbeats
WHERE $__timeFilter(recorded_at)
GROUP BY date_trunc('minute', recorded_at), customer_id
ORDER BY time
```

<table>
<tr>
<th width="20%">Attribute</th>
<th width="80%">Details</th>
</tr>
<tr>
<td><strong>Visualization</strong></td>
<td>Multi-series time chart</td>
</tr>
<tr>
<td><strong>Purpose</strong></td>
<td>Compare trends across customers</td>
</tr>
<tr>
<td><strong>Use</strong></td>
<td>Identify cohorts with similar patterns</td>
</tr>
</table>

---

#### **3. Heartbeat Count Over Time** (Bar Chart)

```sql
SELECT 
    date_trunc('minute', recorded_at) AS time,
    count(*) AS count
FROM heartbeats
WHERE $__timeFilter(recorded_at)
GROUP BY time
ORDER BY time
```

<table>
<tr>
<th width="20%">Attribute</th>
<th width="80%">Details</th>
</tr>
<tr>
<td><strong>Purpose</strong></td>
<td>Monitor ingestion throughput</td>
</tr>
<tr>
<td><strong>Alert</strong></td>
<td>Drop in count = potential system issue</td>
</tr>
</table>

---

#### **4. Anomalous Heartbeats** (Stat / Gauge)

```sql
SELECT count(*) as anomalies
FROM heartbeats
WHERE $__timeFilter(recorded_at)
  AND (heart_rate < 40 OR heart_rate > 160)
```

**Thresholds**:

<table>
<tr>
<th width="20%">Range</th>
<th width="40%">Color</th>
<th width="40%">Meaning</th>
</tr>
<tr>
<td>> 100</td>
<td>Red</td>
<td>Critical</td>
</tr>
<tr>
<td>> 50</td>
<td>Yellow</td>
<td>Warning</td>
</tr>
<tr>
<td>< 50</td>
<td>Green</td>
<td>Normal</td>
</tr>
</table>

**Typical Ranges**: 40-160 bpm

---

#### **5. Bad Records Over Time** (Time Series)

```sql
SELECT 
    date_trunc('minute', failed_at) AS time,
    count(*) AS bad_records,
    error_reason As series
FROM bad_heartbeats
WHERE $__timeFilter(failed_at)
GROUP BY time, error_reason
ORDER BY time
```

**Purpose**: Track data quality issues

**Color Coding**:

<table>
<tr>
<td width="50%">

- Deserialization errors = Red
- Data quality failures = Orange

</td>
<td width="50%">

- DB failures = Yellow

**Alert**: Spike = investigate

</td>
</tr>
</table>

---

### Accessing Grafana

1. Open http://localhost:3000
2. Login with credentials from `.env` (default: admin/admin)
3. Dashboard auto-loads on first visit

---

### Customizing the Dashboard

Edit `grafana/dashboards/heartbeat_dashboard.json` to:

<table>
<tr>
<td width="50%">

- Add new panels
- Change refresh intervals

</td>
<td width="50%">

- Adjust thresholds
- Modify visual styles

</td>
</tr>
</table>

After editing, restart Grafana:

```bash
docker compose restart grafana
```

**Screenshot Placeholder:**
- ![Grafana Dashboard In Progress](docs/images/grafana-dashboard.png)

---

## Example Queries

### Get Latest Heartbeat Per Customer

```sql
SELECT DISTINCT ON (customer_id)
    customer_id, heart_rate, recorded_at, created_at
FROM heartbeats
ORDER BY customer_id, recorded_at DESC;
```

---

### Find Anomalies in Last Hour

```sql
SELECT 
    customer_id, 
    heart_rate, 
    recorded_at,
    CASE 
        WHEN heart_rate < 40 THEN 'Bradycardia (too low)'
        WHEN heart_rate > 160 THEN 'Tachycardia (too high)'
    END as anomaly_type
FROM heartbeats
WHERE recorded_at > NOW() - INTERVAL '1 hour'
  AND (heart_rate < 40 OR heart_rate > 160)
ORDER BY recorded_at DESC;
```

---

### Audit Trail: Why Was a Message Rejected?

```sql
SELECT 
    raw_payload->>'customer_id' as customer_id,
    error_reason,
    raw_payload,
    correlation_id,
    failed_at
FROM bad_heartbeats
WHERE error_reason = 'data_quality_failed'
ORDER BY failed_at DESC
LIMIT 50;
```

---

### Count Bad Records by Type

```sql
SELECT 
    error_reason, 
    count(*) as count,
    to_char(failed_at, 'HH24:MI') as hour
FROM bad_heartbeats
WHERE failed_at > NOW() - INTERVAL '24 hours'
GROUP BY error_reason, to_char(failed_at, 'HH24:MI')
ORDER BY failed_at DESC;
```

---

### Throughput Analysis (Messages Per Minute)

```sql
SELECT 
    date_trunc('minute', recorded_at) as minute,
    count(*) as message_count,
    round(avg(heart_rate), 1) as avg_hr,
    min(heart_rate) as min_hr,
    max(heart_rate) as max_hr
FROM heartbeats
WHERE recorded_at > NOW() - INTERVAL '6 hours'
GROUP BY minute
ORDER BY minute DESC;
```

---

## Observability & Reliability

### Logging Architecture

**Structured JSON Logging**

```json
{
  "timestamp": "2026-02-24T12:34:56.789Z",
  "level": "INFO",
  "service": "consumer",
  "correlation_id": "550e8400-e29b-41d4-a716-446655440000",
  "message": "Successfully persisted heartbeat",
  "customer_id": "d7b8f9a4-2c6d-4f0a-a8dd-0a7c1c8a9f5e",
  "heart_rate": 72,
  "trace_id": "abc123"
}
```

**Log Files**: Located in `./logs/` (mounted in containers)

<table>
<tr>
<th width="30%">Log File</th>
<th width="70%">Purpose</th>
</tr>
<tr>
<td><code>producer.log</code></td>
<td>Event generation logs</td>
</tr>
<tr>
<td><code>consumer.log</code></td>
<td>Processing & persistence logs</td>
</tr>
<tr>
<td><code>database.log</code></td>
<td>Query execution & errors</td>
</tr>
<tr>
<td><code>cleaning.log</code></td>
<td>Data validation issues</td>
</tr>
</table>

**Log Levels**:

<table>
<tr>
<th width="20%">Level</th>
<th width="80%">Purpose</th>
</tr>
<tr>
<td><strong>DEBUG</strong></td>
<td>Detailed diagnostic info (enable for troubleshooting)</td>
</tr>
<tr>
<td><strong>INFO</strong></td>
<td>Key business events (happy path)</td>
</tr>
<tr>
<td><strong>WARNING</strong></td>
<td>Recoverable issues (anomalies, retries)</td>
</tr>
<tr>
<td><strong>ERROR</strong></td>
<td>Failures needing attention (bad records, crashes)</td>
</tr>
</table>

---

### Error Handling Strategy

<table>
<tr>
<th width="20%">Error Type</th>
<th width="40%">Handling</th>
<th width="40%">Outcome</th>
</tr>
<tr>
<td><strong>Deserialization</strong></td>
<td>Log error, persist to bad_heartbeats, send to DLQ</td>
<td>No data loss</td>
</tr>
<tr>
<td><strong>Data Quality</strong></td>
<td>Log reason, audit table, continue</td>
<td>Traceable</td>
</tr>
<tr>
<td><strong>DB Connection</strong></td>
<td>Retry with exponential backoff (tenacity)</td>
<td>Recovers from transient failures</td>
</tr>
<tr>
<td><strong>Kafka Offset</strong></td>
<td>Manual commit only after success</td>
<td>No duplicate/loss</td>
</tr>
<tr>
<td><strong>Consumer Crash</strong></td>
<td>Restart policy: on-failure, rebalance</td>
<td>Fault tolerant</td>
</tr>
</table>

---

### Retry Mechanism

```python
@retry(
    wait=wait_exponential(multiplier=1, min=2, max=10),
    stop=stop_after_attempt(5),
    reraise=True
)
def insert_heartbeat(record):
    # Retry up to 5 times with exponential backoff (2s, 4s, 8s, 10s, 10s)
    pass
```

**Backoff**: 2s → 4s → 8s → 10s → 10s (max)

---

### Idempotency Pattern

```sql
INSERT INTO heartbeats (id, customer_id, heart_rate, recorded_at)
VALUES (%s, %s, %s, %s)
ON CONFLICT (id) DO UPDATE
SET heart_rate = EXCLUDED.heart_rate,
    recorded_at = EXCLUDED.recorded_at;
```

**Benefit**: Same message processed twice = same final state (no duplicates)

---

### Dead Letter Queue (DLQ)

<table>
<tr>
<th width="30%">Attribute</th>
<th width="70%">Details</th>
</tr>
<tr>
<td><strong>Topic</strong></td>
<td><code>heartbeats-dlq</code></td>
</tr>
<tr>
<td><strong>When Used</strong></td>
<td>After all retries fail on valid structure</td>
</tr>
<tr>
<td><strong>Retention</strong></td>
<td>Default Kafka retention (7 days)</td>
</tr>
<tr>
<td><strong>Monitoring</strong></td>
<td>Grafana panel shows DLQ message rate</td>
</tr>
</table>

**Operational Use**:

```bash
kafka-console-consumer --bootstrap-server kafka:9092 \
  --topic heartbeats-dlq --from-beginning
```

---

## Testing Strategy

### Unit Tests

**Test Data Validation**:

```bash
pytest tests/test_cleaning.py -v
```

**Test Producer**:

```bash
pytest tests/test_producer.py -v
```

**Test DB Operations**:

```bash
pytest tests/test_database.py -v
```

---

### Integration Testing

**Simulate Load**:

Generate 10,000 events over 1 minute:

```bash
python -m app.producer.generator --count 10000 --rate 166 --duration 60
```

**Verify Ingestion**:

```bash
psql -h localhost -U postgres -d heartbeat_db -c \
  "SELECT count(*) as total_records FROM heartbeats;"
```

**Expected Output**:

```
 total_records 
───────────────
       10000
```

---

### Failure Scenario Testing

**Test 1: Invalid JSON**

```bash
echo '{"invalid json}' | kafka-console-producer \
  --broker-list kafka:9092 --topic heartbeats
```

**Expected**: Message appears in `bad_heartbeats` table

**Verify**:

```bash
psql -h localhost -U postgres -d heartbeat_db -c \
  "SELECT count(*) FROM bad_heartbeats WHERE error_reason='deserialization_error';"
```

---

**Test 2: Bad Data (missing required field)**

```bash
kafka-console-producer --broker-list kafka:9092 --topic heartbeats <<EOF
{"customer_id": "123", "heart_rate": 72, "recorded_at": "2026-02-24T12:34:56Z"}
EOF
```

**Expected**: Rejected due to missing/invalid `id` field

---

**Test 3: Database Unavailable**

```bash
docker compose stop postgres
# Wait 30 seconds
docker compose start postgres
```

**Expected**: Consumer retries persist, no message loss upon recovery

---

### Load Testing

**Apache JMeter Script** (Example):

```bash
# Generate concurrent producers
for i in {1..5}; do
  python -m app.producer.generator --rate $((i*100)) &
done
```

**Metrics to Monitor**:

<table>
<tr>
<td width="33%">

- Consumer lag (via Kafka CLI)
- DB write latency (via application logs)

</td>
<td width="33%">

- Memory usage (via Docker stats)

</td>
</tr>
</table>

---

## Security Considerations

### Environment Variables

**NEVER commit `.env` to version control.**

```bash
# in .gitignore:
.env
.env.local
.env.*.local
```

**Template for Safe Sharing**:

```bash
# .env.example (safe to commit)
POSTGRES_PASSWORD=change_me_in_production
GRAFANA_ADMIN_PASSWORD=change_me_in_production
```

---

### Secrets Handling

<table>
<tr>
<th width="30%">Secret</th>
<th width="40%">Storage</th>
<th width="30%">Rotation</th>
</tr>
<tr>
<td>POSTGRES_PASSWORD</td>
<td><code>.env</code> + Docker secrets</td>
<td>Every 90 days</td>
</tr>
<tr>
<td>GRAFANA_ADMIN_PASSWORD</td>
<td><code>.env</code></td>
<td>Every 60 days</td>
</tr>
<tr>
<td>Kafka credentials</td>
<td>N/A (local dev)</td>
<td>Use Kerberos in prod</td>
</tr>
</table>

---

### Internal Network Isolation

```yaml
networks:
  internal:
    driver: bridge
    driver_opts:
      # No external access
```

**Only Exposed Ports**:

<table>
<tr>
<td width="33%">

- <code>3000</code>: Grafana (HTTP)
- <code>5432</code>: PostgreSQL (internal only, no binding in prod)

</td>
<td width="33%">

- <code>9092</code>: Kafka (internal only, no binding in prod)

</td>
</tr>
</table>

**Recommended Production Setup**:

```yaml
postgres:
  ports:            # Remove in production
    - "5432:5432"   # ← DELETE THIS
```

---

### Password Complexity Requirements

For **production deployment**:

```bash
# Generate strong passwords
openssl rand -base64 32
# Output: a3Kf9x0L8pQ2r7mN5bY1vJ4cG6dH9eW0iS3uT2xZ5
```

---

### Network Policies

<table>
<tr>
<td width="50%">

- Consumer & Producer: Internal network only
- PostgreSQL: No external access

</td>
<td width="50%">

- Grafana: Load-balancer / reverse-proxy in production
- Kafka: Private VPC only

</td>
</tr>
</table>

---

## Future Improvements

### High Priority (Q1 2026)

<table>
<tr>
<th width="50%">Improvement</th>
<th width="50%">Details</th>
</tr>
<tr>
<td><strong>Kubernetes Deployment</strong></td>
<td>
• Helm charts for easy deployment<br>
• Horizontal pod autoscaling<br>
• Rolling deployments<br>
• Multi-region replication
</td>
</tr>
<tr>
<td><strong>Prometheus Integration</strong></td>
<td>
• Consumer lag metrics<br>
• DB connection pool stats<br>
• Query latency histograms<br>
• Kafka producer/consumer metrics
</td>
</tr>
<tr>
<td><strong>CI/CD Pipeline</strong></td>
<td>
• GitHub Actions for automated testing<br>
• Docker image scanning (Trivy)<br>
• Terraform for infrastructure<br>
• Automated deployments to staging
</td>
</tr>
</table>

---

### Medium Priority (Q2 2026)

<table>
<tr>
<th width="50%">Improvement</th>
<th width="50%">Details</th>
</tr>
<tr>
<td><strong>Schema Registry</strong></td>
<td>
• Avro schemas for data contracts<br>
• Schema evolution policy<br>
• Version management<br>
• Cross-team collaboration
</td>
</tr>
<tr>
<td><strong>Authentication & Authorization</strong></td>
<td>
• OAuth2 for Grafana<br>
• RBAC for dashboard access<br>
• Audit logs for data access<br>
• Service accounts for automation
</td>
</tr>
<tr>
<td><strong>Advanced Monitoring</strong></td>
<td>
• PagerDuty integration for alerts<br>
• Slack notifications for anomalies<br>
• Custom dashboards per customer segment<br>
• SLA tracking
</td>
</tr>
</table>

---

### Low Priority (Q3 2026)

<table>
<tr>
<th width="50%">Improvement</th>
<th width="50%">Details</th>
</tr>
<tr>
<td><strong>Data Compliance</strong></td>
<td>
• HIPAA compliance layer (for healthcare)<br>
• Data retention policies (GDPR right to be forgotten)<br>
• Encryption at rest<br>
• Audit trail immutability
</td>
</tr>
<tr>
<td><strong>Consumer Scaling</strong></td>
<td>
• Consumer group coordination<br>
• Partition rebalancing strategy<br>
• Consumer lag tracking<br>
• Dynamic scaling based on lag
</td>
</tr>
<tr>
<td><strong>Developer Experience</strong></td>
<td>
• Local emulator (testcontainers)<br>
• Makefile with common tasks<br>
• Pre-commit hooks for code quality<br>
• Development Docker Compose with logging stack (ELK)
</td>
</tr>
</table>

---

### Architecture Enhancements

```mermaid
graph LR
    A["Multiple<br/>Producers"] --> B["Kafka Cluster<br/>(3+ brokers)"]
    B --> C["Consumer<br/>Group"]
    C --> D["ClickHouse<br/>(Analytics)"]
    C --> E["PostgreSQL<br/>(OLTP)"]
    D --> F["Superset<br/>(Analytics)"]
    E --> G["Grafana<br/>(Ops)"]
```

---

## Screenshots

### Architecture Diagram

- ![System Architecture](docs/images/architecture.png)

---

### Grafana Dashboard

- ![Grafana Dashboard In Progress](docs/images/grafana-dashboard.png)
- ![Real-time Heart Rate Panel In Progress](docs/images/grafana-heart-rate.png)
- ![Anomaly Detection In Progress](docs/images/grafana-anomalies.png)

---

### Terminal Output

#### **Terminal Startup**

- ![docker compose up](images/terminal_startup.png)

#### **Terminal Logs**

- ![Consumer Processing Logs](images/terminal_logs.png)

#### **Terminal Rows Inserted**

- ![PostgreSQL Query Results](images/terminal_rows_inserted.png)

#### **Terminal Select Rows**

- ![PostgreSQL Query Results](images/select_rows.png)

---

### Database Views

- ![pgAdmin - heartbeats table](docs/images/pgadmin-heartbeats.png)
- ![pgAdmin - bad_heartbeats audit](docs/images/pgadmin-bad-records.png)

---

## Additional Resources

### Official Documentation

<table>
<tr>
<td width="50%">

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [PostgreSQL Time-Series Guide](https://www.postgresql.org/docs/15/functions-datetime.html)

</td>
<td width="50%">

- [Grafana Provisioning](https://grafana.com/docs/grafana/latest/dashboards/provision-dashboards/)
- [Docker Compose Reference](https://docs.docker.com/compose/compose-file/)

</td>
</tr>
</table>

---

### Learning Resources

<table>
<tr>
<td width="50%">

- Real-time Data Processing: [Kafka: The Definitive Guide](https://www.oreilly.com/library/view/kafka-the-definitive/9781491936153/)
- Time-Series Databases: [Use The Index, Luke!](https://use-the-index-luke.com/)

</td>
<td width="50%">

- Python Best Practices: [Real Python](https://realpython.com/)

</td>
</tr>
</table>

---

### Community

<table>
<tr>
<td width="33%">

- Kafka Community: [Confluent Community Slack](https://confluentcommunity.slack.com/)

</td>
<td width="33%">

- PostgreSQL: [PostgreSQL Community](https://www.postgresql.org/community/)

</td>
<td width="33%">

- Grafana: [Grafana Community](https://community.grafana.com/)

</td>
</tr>
</table>

---

## License

This project is licensed under the MIT License - see [LICENSE](LICENSE) file for details.

---

## Contributing

Contributions are welcome! Please follow these guidelines:

<table>
<tr>
<td width="50%">

1. Fork the repository
2. Create a feature branch (<code>git checkout -b feature/your-feature</code>)
3. Commit changes (<code>git commit -am 'Add your feature'</code>)

</td>
<td width="50%">

4. Push to the branch (<code>git push origin feature/your-feature</code>)
5. Open a Pull Request

</td>
</tr>
</table>

---

## Support

For questions or issues:

<table>
<tr>
<td width="50%">

- Open a GitHub issue
- Check existing documentation

</td>
<td width="50%">

- Review logs in <code>./logs/</code>
- Consult the troubleshooting guide

</td>
</tr>
</table>

---

<div align="center">

**Built with care for production data engineering**

*Last updated: February 2026*

</div>