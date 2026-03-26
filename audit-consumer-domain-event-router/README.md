# audit-consumer-domain-event-router

A Python Kafka consumer that routes audit events from a central topic to service-specific sub-topics based on configurable routing rules.

---

## Purpose

This consumer acts as a **domain event router** in the audit pipeline. It reads every event from the `secgov.audit.events` topic, inspects the `service` field, and forwards the message to the appropriate destination topic as defined in the routing table.

The routing table is fully driven by configuration — no code changes are needed to add or modify routes.

---

## Architecture

```
secgov.audit.events (Kafka)
         │
         ▼
  KafkaConsumerAdapter
         │
         ▼
    routerService
  (reads `service` field)
         │
         ├── service = "decision-service"  ──►  secgov.decision.audit.events
         ├── service = "<other-service>"   ──►  <configured destination topic>
         └── service = <unknown>           ──►  logged and skipped
```

---

## Directory Structure

```
audit-consumer-domain-event-router/
├── app/
│   ├── main.py           # Entry point: initialises producer/consumer and starts poll loop
│   └── config.py         # App-level config loading
├── config/
│   └── config.py         # Environment variable configuration with defaults
├── data/
│   ├── kafkaConsumerAdapter.py   # Generic polling Kafka consumer
│   └── kafkaProducerAdapter.py   # Async Kafka producer for forwarding messages
├── service/
│   └── routerService.py  # Core routing logic
├── tests/
│   ├── conftest.py
│   ├── test_config.py
│   ├── test_main.py
│   └── test_routerService.py
├── local_main.py         # Local development entry point (sets env vars)
├── requirements.txt
└── pytest.ini
```

---

## How It Works

1. A `KafkaConsumerAdapter` subscribes to `secgov.audit.events` with consumer group `domain-event-router-group`.
2. For each consumed message, `routerService.route_event()` is called as the service handler.
3. The router reads the `service` field from the message and looks it up in the routing table.
4. If a route is found, the message is forwarded to the destination topic via `KafkaProducerAdapter` with:
   - **Key:** `tenant_id` from the message
   - **Header:** `event_type` from the message
5. Messages with a missing or unrecognised `service` field are logged and skipped (not forwarded).
6. Offsets are committed manually after each successful dispatch (at-least-once semantics).

---

## Routing Table

The routing table is a JSON object mapping a `service` value to a destination Kafka topic. It is configured via the `ROUTER_ROUTING_TABLE` environment variable.

**Default:**
```json
{"decision-service": "secgov.decision.audit.events"}
```

To add a new route, update the environment variable — no code changes are required:
```json
{
  "decision-service": "secgov.decision.audit.events",
  "another-service":  "secgov.another.audit.events"
}
```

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
| `KAFKA_CONSUMER_GROUP_ID` | `domain-event-router-group` | Consumer group ID |
| `KAFKA_CONSUMER_AUTO_OFFSET_RESET` | `earliest` | Offset reset strategy |
| `KAFKA_CONSUMER_ENABLE_AUTO_COMMIT` | `false` | Auto-commit (disabled for at-least-once) |
| `KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS` | `300000` | Max time between polls (ms) |
| `KAFKA_CONSUMER_SESSION_TIMEOUT_MS` | `45000` | Consumer session timeout (ms) |
| `KAFKA_CONSUMER_HEARTBEAT_INTERVAL_MS` | `3000` | Heartbeat interval (ms) |
| `KAFKA_CONSUMER_POLL_TIMEOUT_SECONDS` | `1.0` | Poll timeout per iteration (s) |

### Kafka Producer

| Environment Variable | Default | Description |
|---|---|---|
| `KAFKA_PRODUCER_ENABLE_IDEMPOTENCE` | `true` | Enable idempotent producer |
| `KAFKA_PRODUCER_ACKS` | `all` | Acknowledgement level |
| `KAFKA_PRODUCER_RETRIES` | `3` | Retry count on failure |
| `KAFKA_PRODUCER_RETRY_BACKOFF_MS` | `100` | Backoff between retries (ms) |
| `KAFKA_PRODUCER_LINGER_MS` | `5` | Linger time for batching (ms) |
| `KAFKA_PRODUCER_BATCH_SIZE` | `16384` | Producer batch size (bytes) |
| `KAFKA_PRODUCER_COMPRESSION_TYPE` | `snappy` | Message compression codec |
| `KAFKA_PRODUCER_FLUSH_TIMEOUT_SECONDS` | `10.0` | Flush timeout on shutdown (s) |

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

### Routing

| Environment Variable | Default | Description |
|---|---|---|
| `ROUTER_ROUTING_TABLE` | `{"decision-service": "secgov.decision.audit.events"}` | JSON routing table mapping service names to destination topics |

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
| `confluent-kafka` | `>= 2.6.0` | Kafka consumer and producer client |
