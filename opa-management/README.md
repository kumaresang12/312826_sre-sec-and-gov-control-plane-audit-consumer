# opa-management-consumer

A Python Kafka consumer that applies OPA policy rule file changes (create / update / delete) to a GitHub repository and emits audit events upon completion.

---

## Purpose

This consumer subscribes to the `opa_create`, `opa_update`, and `opa_delete` Kafka topics.  For each signal it performs the corresponding write operation against the configured GitHub repository, then produces an audit event to `secgov.audit.events` for downstream consumers (e.g. `audit-consumer-to-audit-events`).

---

## Architecture

```
opa_create / opa_update / opa_delete (Kafka)
         │
         ▼
  KafkaConsumerAdapter
         │
         ▼
  opaMgmtService.process_opa_signal()
         │
         ├──► GitHubWriteAdapter  ──► GitHub Repository (312826_OPA_Policies)
         │
         └──► KafkaProducerAdapter ──► secgov.audit.events (Kafka)
                                               │
                                               ▼
                                  audit-consumer-to-audit-events
                                               │
                                               ▼
                                     secgov_audit.audit_events (PostgreSQL)
```

---

## Signal Schemas

### CREATE — `opa_create`
```json
{
    "signal_type": "opa_create",
    "data": {
        "timestamp": 1768905388315571000,
        "filepath": "data/v1/tenants/riai-sec/product-rules/canvas.json",
        "content": { }
    }
}
```
- Checks whether the file already exists on GitHub.
- **File absent** → creates the file; emits `opamanagement.github.create` audit event.
- **File present** → promotes to update (warning logged); emits `opamanagement.github.update` audit event with `converted_from: "create"`.

### UPDATE — `opa_update`
```json
{
    "signal_type": "opa_update",
    "data": {
        "timestamp": 1768905388315571000,
        "filepath": "data/v1/tenants/riai-sec/product-rules/canvas.json",
        "content": { }
    }
}
```
- Fetches the current file SHA from GitHub.
- **File present** → overwrites file; emits `opamanagement.github.update` audit event.
- **File absent** → promotes to create (warning logged); emits `opamanagement.github.create` audit event with `converted_from: "update"`.
- **409 Conflict** → SHA re-fetched and write retried once; OPA is source of truth.

### DELETE — `opa_delete`
```json
{
    "signal_type": "opa_delete",
    "data": {
        "timestamp": 1768905388315571000,
        "filepath": "data/v1/tenants/riai-sec/product-rules/canvas.json"
    }
}
```
- Fetches the current file SHA from GitHub.
- **File present** → deletes file; emits `opamanagement.github.delete` audit event.
- **File absent** → aborted (warning logged); Kafka offset still committed; no audit event.

---

## Audit Event Schema

Produced to `secgov.audit.events` after each successful GitHub operation:

```json
{
    "event_id": "<uuid>",
    "event_type": "opamanagement.github.create | opamanagement.github.update | opamanagement.github.delete",
    "event_version": "1.0",
    "timestamp": "<ISO-8601>",
    "actor_id": "opa-management-consumer",
    "actor_roles": ["system"],
    "resource_type": "opa_rule",
    "resource_id": "<filepath>",
    "action": "create | update | delete",
    "payload": {
        "rule_type": "<folder before filename e.g. product-rules>",
        "rule": "<filename e.g. canvas.json>"
    },
    "service": "opa-management-consumer"
}
```

---

## Directory Structure

```
opa-management-consumer/
├── app/
│   ├── main.py                  # Entry point: initialises adapters and starts poll loop
│   └── config.py                # Backward-compatible config shim
├── config/
│   └── config.py                # Environment variable configuration with defaults
├── data/
│   ├── kafkaConsumerAdapter.py  # Generic polling Kafka consumer (multi-topic)
│   ├── kafkaProducerAdapter.py  # Synchronous Kafka producer for audit events
│   ├── githubAdapter.py         # GitHub Contents API write adapter
│   └── githubAuth.py            # PAT and GitHub App authentication strategies
├── service/
│   └── opaMgmtService.py        # Business logic: create/update/delete + audit emission
├── tests/
│   ├── conftest.py
│   ├── test_main.py
│   ├── test_opaMgmtService.py
│   ├── test_githubAdapter.py
│   ├── test_kafkaConsumerAdapter.py
│   └── test_config.py
├── k8s/
│   └── base/
│       ├── deployment.yaml
│       └── kustomization.yaml
├── local_main.py                # Local development runner
├── pytest.ini
└── requirements.txt
```

---

## Configuration

All settings are read from environment variables.

| Variable | Default | Description |
|---|---|---|
| `GITHUB_AUTH_METHOD` | `github_app` | Authentication strategy: `github_app` (default) or `pat` |
| `GITHUB_OWNER` | `Accenture-NEU` | GitHub organisation/owner |
| `GITHUB_REPO` | `312826_OPA_Policies` | GitHub repository name |
| `GITHUB_TARGET_BRANCH` | `dev` | Branch to write files to |
| `GITHUB_APP_ID` | _(required)_ | GitHub App ID |
| `GITHUB_APP_INSTALLATION_ID` | _(required)_ | GitHub App installation ID |
| `GITHUB_APP_PRIVATE_KEY_PATH` | _(optional)_ | Path to a PEM file on disk. If set, the file content is read at runtime — preferred for volume-mounted secrets in Kubernetes. |
| `GITHUB_APP_PRIVATE_KEY` | _(required if path not set)_ | Inline PEM content as a single-line string with escaped newlines (`\n`). Used automatically when `GITHUB_APP_PRIVATE_KEY_PATH` is empty or not set. |
| `GITHUB_PAT` | _(optional)_ | Personal Access Token — only used when `GITHUB_AUTH_METHOD=pat` |
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` | Kafka broker addresses |
| `KAFKA_CONSUMER_TOPICS` | `opa_create,opa_update,opa_delete` | Comma-separated topics |
| `KAFKA_CONSUMER_GROUP_ID` | `opa-management-consumer-group` | Consumer group ID |
| `KAFKA_CONSUMER_AUTO_OFFSET_RESET` | `earliest` | Offset reset strategy |
| `KAFKA_CONSUMER_ENABLE_AUTO_COMMIT` | `false` | Auto-commit (manual by default) |
| `KAFKA_AUDIT_TOPIC` | `secgov.audit.events` | Topic for outbound audit events |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT \| SASL_PLAINTEXT \| SASL_SSL \| SSL` |
| `KAFKA_SASL_MECHANISM` | `PLAIN` | SASL mechanism |
| `KAFKA_SASL_USERNAME` | _(optional)_ | SASL username |
| `KAFKA_SASL_PASSWORD` | _(optional)_ | SASL password |
| `LOG_LEVEL` | `INFO` | Python logging level |

---

## Running Locally

```bash
# Install dependencies
pip install -r requirements.txt

# Set required secrets (GitHub App — default auth method)
export GITHUB_APP_ID=your_app_id
export GITHUB_APP_INSTALLATION_ID=your_installation_id

# Option A — point to a PEM file on disk (recommended)
export GITHUB_APP_PRIVATE_KEY_PATH=/path/to/private-key.pem

# Option B — paste the PEM content directly (escape newlines as \n)
# Use this when GITHUB_APP_PRIVATE_KEY_PATH is not set.
# export GITHUB_APP_PRIVATE_KEY="-----BEGIN RSA PRIVATE KEY-----\nMIIE...\n-----END RSA PRIVATE KEY-----"

# Start the consumer
python local_main.py
```

> **PAT fallback** — set `GITHUB_AUTH_METHOD=pat` and `GITHUB_PAT=ghp_...` to use a Personal Access Token instead.

---

## Running Tests

```bash
pip install -r requirements.txt pytest
pytest
```
