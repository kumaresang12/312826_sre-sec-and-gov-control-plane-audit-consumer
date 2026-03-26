# audit-consumer-to-decision-audit-events

A Python Kafka consumer that persists decision-specific audit events to PostgreSQL.

---

## Purpose

This consumer subscribes to the `secgov.decision.audit.events` Kafka topic (populated by the [audit-consumer-domain-event-router](../audit-consumer-domain-event-router/)) and persists each event to the `decision_audit_events` table in PostgreSQL. It captures decision outcomes, policy evaluation context, actor details, and GraphQL/REST request metadata.

---

## Architecture

```
secgov.decision.audit.events (Kafka)
  (fed by audit-consumer-domain-event-router)
         │
         ▼
  KafkaConsumerAdapter
         │
         ▼
  auditService.process_audit_event()
         │
         ▼
  PostgreSQLAdapter
         │
         ▼
  secgov_audit.decision_audit_events (PostgreSQL)
```

---

## Directory Structure

```
audit-consumer-to-decision-audit-events/
├── app/
│   ├── main.py               # Entry point: initialises DB and consumer, starts poll loop
│   └── config.py             # App-level config loading
├── config/
│   └── config.py             # Environment variable configuration with defaults
├── data/
│   ├── kafkaConsumerAdapter.py   # Generic polling Kafka consumer
│   └── postgreSQLAdapter.py      # PostgreSQL connection pool adapter
├── service/
│   └── auditService.py       # Maps decision Kafka messages to decision_audit_events schema
├── tests/
│   ├── conftest.py
│   ├── test_auditService.py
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

1. A `KafkaConsumerAdapter` subscribes to `secgov.decision.audit.events` with consumer group `decision-audit-consumer-group`.
2. For each consumed message, `auditService.process_audit_event()` is called as the service handler.
3. The service extracts envelope-level fields (e.g., `event_id`, `tenant_id`, `actor_id`) from the top-level message and decision-specific fields from the nested `payload` dict.
4. The row is inserted into `secgov_audit.decision_audit_events` using `ON CONFLICT (event_id) DO NOTHING` — duplicate events are silently ignored (idempotent).
5. `kafka_published` is set to `true` and `kafka_published_at` is set to `NOW()` automatically on insert.
6. Offsets are committed manually after each successful insert (at-least-once semantics).

---

## Database Schema

The consumer writes to the `decision_audit_events` table in the `secgov_audit` schema. Fields are sourced from both the top-level event envelope and the nested `payload` object.

| Column | Source | Type |
|---|---|---|
| `event_id` | `message.event_id` | UUID / text (primary key) |
| `decision_id` | `message.payload.decision_id` | text |
| `trace_id` | `message.trace_id` | text |
| `request_id` | `message.request_id` | text |
| `tenant_id` | `message.tenant_id` | text |
| `decision` | `message.payload.decision` | text (`allow` / `deny`) |
| `policy_version` | `message.payload.policy_version` | text |
| `request_payload` | `message.payload.request_payload` | JSONB |
| `response_payload` | `message.payload.response_payload` | JSONB |
| `actor_username` | `message.actor_id` | text |
| `actor_roles` | `message.actor_roles` | JSONB |
| `api_uri` | `message.payload.api_uri` | text |
| `api_verb` | `message.payload.api_verb` | text |
| `graphql_type` | `message.payload.graphql_type` | text |
| `graphql_operation` | `message.payload.graphql_operation` | text |
| `data_class` | `message.payload.data_class` | text |
| `target_region` | `message.payload.target_region` | text |
| `denial_reasons` | `message.payload.denial_reasons` | JSONB |
| `client_azp` | `message.payload.client_azp` | text |
| `client_aud` | `message.payload.client_aud` | JSONB |
| `source_region` | `message.region` | text |
| `timestamp` | `message.timestamp` | timestamp |
| `evaluation_time_ms` | `message.payload.evaluation_time_ms` | numeric |
| `kafka_published` | `true` (hardcoded) | boolean |
| `kafka_published_at` | `NOW()` (on insert) | timestamp |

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
| `KAFKA_CONSUMER_TOPIC` | `secgov.decision.audit.events` | Source topic to consume from |
| `KAFKA_CONSUMER_GROUP_ID` | `decision-audit-consumer-group` | Consumer group ID |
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
