# audit-consumer-to-audit-events

A Python Kafka consumer that persists general-purpose audit events to PostgreSQL.

---

## Purpose

This consumer subscribes to the `secgov.audit.events` Kafka topic and persists every audit event to the unified `audit_events` table in PostgreSQL. It captures the complete audit event envelope — actor identity, resource details, action, payload, and cryptographic fields — providing a durable, queryable audit log.

---

## Architecture

```
secgov.audit.events (Kafka)
         │
         ▼
  KafkaConsumerAdapter
         │
         ▼
  auditEventService.process_audit_event()
         │
         ▼
  PostgreSQLAdapter
         │
         ▼
  secgov_audit.audit_events (PostgreSQL)
```

---

## Directory Structure

```
audit-consumer-to-audit-events/
├── app/
│   ├── main.py               # Entry point: initialises DB and consumer, starts poll loop
│   └── config.py             # App-level config loading
├── config/
│   └── config.py             # Environment variable configuration with defaults
├── data/
│   ├── kafkaConsumerAdapter.py   # Generic polling Kafka consumer
│   └── postgreSQLAdapter.py      # PostgreSQL connection pool adapter
├── service/
│   └── auditEventService.py  # Maps Kafka messages to audit_events DB schema
├── tests/
│   ├── conftest.py
│   ├── test_auditEventService.py
│   ├── test_config.py
│   ├── test_kafkaConsumerAdapter.py
│   ├── test_main.py
│   └── test_postgreSQLAdapter.py
├── local_main.py             # Local development entry point (sets env vars)
├── requirements.txt
└── pytest.ini
```

---

## How It Works

1. A `KafkaConsumerAdapter` subscribes to `secgov.audit.events` with consumer group `audit-events-consumer-group`.
2. For each consumed message, `auditEventService.process_audit_event()` is called as the service handler.
3. The service maps all envelope fields from the Kafka message to named SQL parameters.
4. The row is inserted into `secgov_audit.audit_events` using `ON CONFLICT (event_id) DO NOTHING` — duplicate events are silently ignored (idempotent).
5. Offsets are committed manually after each successful insert (at-least-once semantics).

---

## Database Schema

The consumer writes to the `audit_events` table in the `secgov_audit` schema. The following fields are persisted:

| Column | Source | Type |
|---|---|---|
| `event_id` | `message.event_id` | UUID / text (primary key) |
| `event_type` | `message.event_type` | text |
| `event_version` | `message.event_version` | text |
| `tenant_id` | `message.tenant_id` | text |
| `timestamp` | `message.timestamp` | timestamp |
| `actor_id` | `message.actor_id` | text |
| `actor_roles` | `message.actor_roles` | JSONB |
| `resource_type` | `message.resource_type` | text |
| `resource_id` | `message.resource_id` | text |
| `action` | `message.action` | text |
| `payload` | `message.payload` | JSONB |
| `trace_id` | `message.trace_id` | text |
| `request_id` | `message.request_id` | text |
| `service` | `message.service` | text |
| `region` | `message.region` | text |
| `previous_event_hash` | `message.previous_event_hash` | text |
| `signature` | `message.signature` | text |

---

## Configuration

All configuration is driven by environment variables. Defaults are suitable for local development.

### General

| Environment Variable | Default | Description |
|---|---|---|
| `LOG_LEVEL` | `INFO` | Python logging level |

### Kafka Consumer

| Environment Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` | Kafka broker address(es) |
| `KAFKA_CONSUMER_TOPIC` | `secgov.audit.events` | Source topic to consume from |
| `KAFKA_CONSUMER_GROUP_ID` | `audit-events-consumer-group` | Consumer group ID |
| `KAFKA_CONSUMER_AUTO_OFFSET_RESET` | `earliest` | Offset reset strategy |
| `KAFKA_CONSUMER_ENABLE_AUTO_COMMIT` | `false` | Auto-commit (disabled for at-least-once) |
| `KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS` | `300000` | Max time between polls (ms) |
| `KAFKA_CONSUMER_SESSION_TIMEOUT_MS` | `45000` | Consumer session timeout (ms) |
| `KAFKA_CONSUMER_HEARTBEAT_INTERVAL_MS` | `3000` | Heartbeat interval (ms) |
| `KAFKA_CONSUMER_POLL_TIMEOUT_SECONDS` | `1.0` | Poll timeout per iteration (s) |

### Kafka Security

| Environment Variable | Default | Description |
|---|---|---|
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | Security protocol (`PLAINTEXT`, `SASL_PLAINTEXT`, `SASL_SSL`, `SSL`) |
| `KAFKA_SASL_MECHANISM` | `PLAIN` | SASL mechanism |
| `KAFKA_SASL_USERNAME` | _(empty)_ | SASL username |
| `KAFKA_SASL_PASSWORD` | _(empty)_ | SASL password |
| `KAFKA_SSL_CA_LOCATION` | _(empty)_ | Path to CA certificate |
| `KAFKA_SSL_CERTIFICATE_LOCATION` | _(empty)_ | Path to client certificate |
| `KAFKA_SSL_KEY_LOCATION` | _(empty)_ | Path to client key |
| `KAFKA_SSL_KEY_PASSWORD` | _(empty)_ | Client key password |

### PostgreSQL

| Environment Variable | Default | Description |
|---|---|---|
| `POSTGRES_HOST` | `127.0.0.1` | Database host |
| `POSTGRES_PORT` | `5433` | Database port |
| `POSTGRES_DB` | `audit_events` | Database name |
| `POSTGRES_USER` | `audit` | Database user |
| `POSTGRES_PASSWORD` | `password` | Database password |
| `POSTGRES_SCHEMA` | `secgov_audit` | PostgreSQL schema (search_path) |
| `POSTGRES_MIN_CONNECTIONS` | `1` | Minimum connection pool size |
| `POSTGRES_MAX_CONNECTIONS` | `5` | Maximum connection pool size |

---

## Running Locally

Install dependencies and start the consumer using the local entry point, which pre-sets environment variables for development:

```bash
pip install -r requirements.txt
python local_main.py
```

---

## Running Tests

```bash
pip install -r requirements.txt
pytest
```

---

## Dependencies

| Package | Version | Purpose |
|---|---|---|
| `confluent-kafka` | `>= 2.6.0` | Kafka consumer client |
| `psycopg2-binary` | `>= 2.9.9` | PostgreSQL adapter with connection pooling |
