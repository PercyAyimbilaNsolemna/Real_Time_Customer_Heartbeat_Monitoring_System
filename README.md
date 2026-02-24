# Real-Time Customer Heartbeat Monitoring System

## Project Overview

A production-ready real-time Kafka → PostgreSQL heartbeat monitoring system with automated Grafana dashboards.

This system ingests customer heartbeat events through Kafka, applies data quality checks and anomaly detection, persists canonical records to PostgreSQL, and automatically surfaces insights in Grafana without any manual dashboard configuration.

**Key Features:**
- Real-time data ingestion and validation
- Dead-letter queue (DLQ) pattern for failed messages
- Persistent bad-record audit table with fallback JSONL storage
- Automated Grafana dashboards with time-series analytics
- Production-grade error handling and data durability
- Docker-based local and integration testing

## Architecture (ASCII)

```
Producer(s)
    ↓
Kafka Topic (heartbeats) ──→ Consumer ──→ Postgres (heartbeats)
    ↓                            ↓
 Bad msgs                   Validation/
                            Anomaly Detect
                                 ↓
                        ┌────────┴────────┐
                        ↓                 ↓
                    bad_heartbeats     Kafka DLQ
                        ↓                 
                 Grafana Dashboard
```

## Tech Stack

- **Python 3.11** — application runtime
- **Apache Kafka (cp-kafka)** — real-time event streaming
- **PostgreSQL 15** — persistent storage with connection pooling (psycopg2)
- **Grafana (latest)** — automated observability dashboards
- **Docker & Docker Compose** — containerized orchestration
- **tenacity** — retry/backoff strategies
- **pydantic v1** — configuration validation

## Folder Structure

```
.
├── app/
│   ├── config/              # Environment and settings parsing
│   ├── consumer/            # Kafka consumer logic
│   ├── producer/            # Kafka producer + synthetic generator
│   ├── database/            # Postgres pool, upsert, bad-record persistence
│   ├── utils/               # Logging, data cleaning, validation
│   └── main.py              # Entry point (--role producer|consumer)
├── docker/
│   └── init/                # DB initialization scripts
├── grafana/
│   ├── provisioning/
│   │   ├── datasources/     # PostgreSQL datasource config
│   │   └── dashboards/      # Dashboard load configuration
│   └── dashboards/          # Dashboard JSON files (auto-loaded)
├── docker-compose.yml       # Service orchestration
├── .env.example             # Environment template
├── README.md                # This file
└── logs/                    # Application logs (created at runtime)
```

## Setup Instructions

### Prerequisites

- Docker & Docker Compose v2+
- (Optional) Python 3.11 + virtualenv for local development

### Quick Start

1. **Clone and configure environment:**

```bash
cp .env.example .env
# Review and edit .env if needed (defaults work for local dev)
```

2. **(First run only) Create/cleanup volumes:**

If you have a persisted Postgres volume from a prior run and want to rebuild the database:

```bash
docker compose down --volumes
```

3. **Start all services:**

```bash
docker compose up --build
```

This will start:
- Zookeeper and Kafka (message broker)
- PostgreSQL (main and bad-records storage)
- Producer (synthetic heartbeat generator)
- Consumer (validation, normalization, persistence)
- Grafana (dashboards at http://localhost:3000)

4. **Access Grafana:**

- **URL:** http://localhost:3000
- **Default Login:** `admin` / `admin` (or values from `.env`)
- **Dashboard:** Auto-loads "Heartbeat Monitoring Dashboard" on startup

## Environment Variables

| Variable | Purpose | Default | Notes |
|---|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker addresses (comma-separated) | `kafka:9092` | Use internal Docker service name |
| `KAFKA_TOPIC` | Main heartbeat topic | `heartbeats` | Keyed by `customer_id` |
| `KAFKA_DLQ_TOPIC` | Dead-letter queue topic | `heartbeats-dlq` | Secondary error handling |
| `POSTGRES_HOST` | Database host | `postgres` | Docker service name |
| `POSTGRES_PORT` | Database port | `5432` | Standard Postgres |
| `POSTGRES_DB` | Database name | `heartbeat_db` | Auto-created on init |
| `POSTGRES_USER` | Database user | `postgres` | Admin user |
| `POSTGRES_PASSWORD` | Database password | `postgres` | Change in production |
| `POSTGRES_POOL_MIN` | Min DB connections | `1` | Connection pool sizing |
| `POSTGRES_POOL_MAX` | Max DB connections | `10` | Tune for throughput |
| `CONSUMER_GROUP` | Kafka consumer group | `heartbeat-consumer-group` | For offset tracking |
| `GRAFANA_ADMIN_USER` | Grafana admin username | `admin` | Set in production |
| `GRAFANA_ADMIN_PASSWORD` | Grafana admin password | `admin` | Change in production |

See `.env.example` for a complete list.

## How to Run

### Docker (Recommended)

```bash
# Start all services with auto-build
docker compose up --build

# View logs (tail consumer)
docker compose logs -f consumer

# Graceful shutdown
docker compose down
```

### Local Python (Development)

1. Set up virtual environment and install dependencies:

```bash
python -m venv .venv
# Windows:
.venv\Scripts\activate
# macOS/Linux:
source .venv/bin/activate

pip install -r requirements.txt
```

2. Ensure Kafka and Postgres are accessible (run them via Docker):

```bash
# In one terminal, start just infrastructure:
docker compose up kafka postgres

# In another, run consumer or producer:
python -m app.consumer.consumer
python -m app.producer.generator
```

## How to Test

### Manual Integration Test

1. **Start the stack:**

```bash
docker compose up --build
```

2. **Monitor consumer logs:**

```bash
docker compose logs -f consumer
```

3. **Verify data in Postgres:**

```bash
# Connect to Postgres container:
docker compose exec postgres psql -U postgres -d heartbeat_db

# Check heartbeats:
SELECT COUNT(*) FROM heartbeats;

# Check bad records:
SELECT COUNT(*) FROM bad_heartbeats;
```

4. **View Grafana Dashboard:**

Open http://localhost:3000 in your browser. Dashboards should auto-populate within 5 seconds.

### Produce Invalid Messages

To test error handling, send malformed JSON to Kafka (e.g., via `kcat` or a custom producer). Invalid messages will be persisted to `bad_heartbeats` and shown in the Grafana "Bad Records Count" panel.

## Example Kafka Messages

### Valid Heartbeat

```json
{
  "id": "d7b8f9a4-2c6d-4f0a-a8dd-0a7c1c8a9f5e",
  "customer_id": "3f1a7f8c-5c1a-4b2b-b8a7-0a1b2c3d4e5f",
  "heart_rate": 72,
  "recorded_at": "2026-02-24T12:34:56.000Z",
  "correlation_id": "b4f9c8a3-9f1a-4c2b-a7d8-0b1c2d3e4f5a"
}
```

### Invalid (Bad) Message

```json
{ "id": "not-a-uuid", "heart_rate": "fast" }
```

**Behavior on invalid:**
- Consumer attempts to clean/validate → fails
- Calls `persist_bad_record_with_fallback()` to store in `bad_heartbeats` table
- Publishes to Kafka DLQ topic as secondary measure
- Gracefully advances offset (no silent loss)

## Example DB Queries

### Heartbeats

```sql
-- Check canonical heartbeats (last 25)
SELECT id, customer_id, heart_rate, recorded_at
FROM heartbeats
ORDER BY recorded_at DESC
LIMIT 25;

-- Anomalies (heart rate outside normal range)
SELECT COUNT(*), customer_id
FROM heartbeats
WHERE heart_rate < 40 OR heart_rate > 160
GROUP BY customer_id;
```

### Bad Records (Audit)

```sql
-- Inspect persisted bad records
SELECT id, error_reason, raw_payload, correlation_id, failed_at
FROM bad_heartbeats
ORDER BY failed_at DESC
LIMIT 50;

-- Count by error reason
SELECT error_reason, COUNT(*)
FROM bad_heartbeats
GROUP BY error_reason;
```

## Grafana Dashboards

### Auto-Provisioned Dashboard: "Heartbeat Monitoring"

Located at: `/var/lib/grafana/dashboards/heartbeat_monitoring.json` (mounted read-only into Grafana).

**Panels:**

1. **Real-time Heart Rate** (Time Series)
   - Displays every heartbeat value in real-time
   - X-axis: time, Y-axis: heart rate (bpm)
   - Refresh: 5 seconds
   - Query: `SELECT recorded_at, heart_rate FROM heartbeats WHERE $__timeFilter(recorded_at)`

2. **Heart Rate by Customer (Grouped Avg)** (Time Series)
   - Average heart rate per customer, 1-minute buckets
   - Grouped by `customer_id`
   - X-axis: time, Y-axis: avg heart rate (bpm)

3. **Count of Heartbeats Over Time** (Bar/Timeseries)
   - Daily/hourly count of messages ingested
   - Query: `SELECT date_trunc('1 minute', recorded_at), COUNT(*) FROM heartbeats...`

4. **Count of Anomalous Heartbeats** (Bar, Red)
   - Messages where `heart_rate < 40 OR > 160`
   - Visual indicator of outliers
   - Color: red for emphasis

5. **Bad Records Count Over Time** (Bar, Orange)
   - Messages that failed validation/persistence
   - Sourced from `bad_heartbeats` table (`failed_at` column)
   - Color: orange warning

### Accessing Grafana

- **URL:** http://localhost:3000
- **Default credentials:** `admin` / `admin`
- **Data source:** Pre-configured PostgreSQL (auto-provisioned)
- **Default dashboard:** Opens on login

### Changing Grafana Credentials

1. Edit `.env`:
   ```
   GRAFANA_ADMIN_USER=myuser
   GRAFANA_ADMIN_PASSWORD=mypassword
   ```

2. Restart Grafana:
   ```bash
   docker compose restart grafana
   ```

3. Login with new credentials at http://localhost:3000

## Screenshots

Placeholder references for dashboard visual documentation:

- [ ] `docs/screenshots/grafana_dashboard_overview.png` — Full dashboard view
- [ ] `docs/screenshots/grafana_heartrate_panel.png` — Real-time heart rate time series
- [ ] `docs/screenshots/grafana_anomalies_panel.png` — Anomalous heartbeats indicator
- [ ] `docs/screenshots/grafana_bad_records_panel.png` — Bad records audit view
- [ ] `docs/screenshots/kafka_topics.png` — Kafka topics (heartbeats, heartbeats-dlq)
- [ ] `docs/screenshots/postgres_schema.png` — Database schema (heartbeats, bad_heartbeats)

## Security Considerations

### Production Deployments

1. **Change default credentials** — Update `.env` with strong passwords before deploying.
2. **Use secrets management** — Store `.env` in a secrets vault (AWS Secrets Manager, HashiCorp Vault, etc.).
3. **SSL/TLS for Grafana** — Enable HTTPS via reverse proxy (nginx, Traefik).
4. **Network policies** — Restrict access to internal services; only expose Grafana on port 3000.
5. **Read-only DB user for Grafana** — Create a dedicated Postgres user with SELECT-only permissions on analytics tables.
6. **Kafka authentication** — Enable SASL/SSL for Kafka broker and client connections.

### Local Development

The defaults (`admin`/`admin`, `postgres`/`postgres`) are acceptable for local development only.

## Future Improvements

- **Prometheus metrics** — Add Grafana Prometheus datasource for system-level monitoring (CPU, memory, Kafka lag).
- **Alerting** — Configure Grafana alerts for high anomaly rates, bad-record spikes.
- **Schema Registry** — Enforce Kafka message schema with Avro/Protobuf.
- **Data retention policies** — Implement TTL/archival for `bad_heartbeats` and heartbeats tables.
- **Re-processing workflows** — Add tooling to re-publish records from `bad_heartbeats` to a recovery topic.
- **CI/CD integration** — GitHub Actions for automated testing, image builds, deployments.
- **Horizontal scaling** — Multi-instance consumer groups with Kafka partitioning.
- **Advanced visualizations** — Heat maps, Sankey diagrams for customer health flows.

## Troubleshooting

### Grafana is not starting

**Symptom:** Container exits or healthcheck fails.

**Solution:**
```bash
# Check logs
docker compose logs grafana

# Restart with fresh volume
docker compose down
docker volume rm heartbeat_grafana_data
docker compose up grafana
```

### Dashboard panels show no data

**Symptom:** Panels are blank or "No data" message.

**Solution:**
1. Verify Postgres and data: `docker compose exec postgres psql -U postgres -d heartbeat_db -c "SELECT COUNT(*) FROM heartbeats;"`
2. Check Grafana datasource: Grafana UI → Configuration → Data Sources → PostgreSQL → Test
3. Verify provisioning: `docker compose exec grafana ls -la /etc/grafana/provisioning/datasources/`

### Consumer is not processing messages

**Symptom:** Heartbeats table remains empty despite producer running.

**Solution:**
```bash
# Check consumer logs
docker compose logs -f consumer

# Verify Kafka topics
docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Check consumer group status
docker compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --group heartbeat-consumer-group --describe
```

## License

This project is provided as a reference implementation. Adapt as needed for your production environment.

---

**Questions or issues?** Review the logs with `docker compose logs [service]` or check application-level logs in `./logs/`.
