# 312826_sre-sec-and-gov-control-plane-audit-consumer

This repository is part of the ReInvention.AI platform. It contains independent Python-based Kafka consumers that form the audit event processing pipeline for the Security & Governance Control Plane.

---

## Overview

The audit consumer pipeline processes security governance audit events flowing through Kafka. It consists of three independent consumers, each deployed and operated separately:

```
                        ┌─────────────────────────────────┐
                        │  secgov.audit.events (Kafka)    │
                        └────────────┬────────────────────┘
                                     │
               ┌─────────────────────┼──────────────────────┐
               │                     │                       │
               ▼                     ▼                       │
  ┌────────────────────────┐  ┌─────────────────────────┐   │
  │  audit-consumer-       │  │  audit-consumer-to-     │   │
  │  domain-event-router   │  │  audit-events           │   │
  │                        │  │                         │   │
  │  Routes events to      │  │  Persists all audit     │   │
  │  typed sub-topics      │  │  events to PostgreSQL   │   │
  └──────────┬─────────────┘  └─────────────────────────┘   │
             │                                               │
             ▼                                               │
  ┌──────────────────────────────┐                          │
  │  secgov.decision.audit.events│                          │
  └──────────┬───────────────────┘                          │
             │                                               │
             ▼                                               │
  ┌──────────────────────────────┐                          │
  │  audit-consumer-to-          │                          │
  │  decision-audit-events       │                          │
  │                              │                          │
  │  Persists decision events    │◄─────────────────────────┘
  │  to PostgreSQL               │
  └──────────────────────────────┘
```

---

## Kafka Consumers

| Directory | Source Topic | Destination | Consumer Group |
|---|---|---|---|
| [audit-consumer-domain-event-router](./audit-consumer-domain-event-router/) | `secgov.audit.events` | Routed Kafka topics | `domain-event-router-group` |
| [audit-consumer-to-audit-events](./audit-consumer-to-audit-events/) | `secgov.audit.events` | PostgreSQL `audit_events` | `audit-events-consumer-group` |
| [audit-consumer-to-decision-audit-events](./audit-consumer-to-decision-audit-events/) | `secgov.decision.audit.events` | PostgreSQL `decision_audit_events` | `decision-audit-consumer-group` |

### audit-consumer-domain-event-router

Routes incoming audit events from `secgov.audit.events` to service-specific sub-topics based on the `service` field in each message. The routing table is fully configurable via the `ROUTER_ROUTING_TABLE` environment variable (a JSON map of service name → destination topic) — no code changes required to add new routes. See the [consumer README](./audit-consumer-domain-event-router/README.md) for details.

### audit-consumer-to-audit-events

Consumes from `secgov.audit.events` and persists every audit event to the unified `audit_events` table in PostgreSQL (schema: `secgov_audit`). Captures the full audit envelope including actor, resource, action, payload, and cryptographic fields. Idempotent — duplicate `event_id` values are silently ignored. See the [consumer README](./audit-consumer-to-audit-events/README.md) for details.

### audit-consumer-to-decision-audit-events

Consumes from `secgov.decision.audit.events` (fed by the router) and persists decision-specific audit events to the `decision_audit_events` table in PostgreSQL. Captures decision outcomes, policy versions, GraphQL/REST context, actor details, and denial reasons. Idempotent — duplicate `event_id` values are silently ignored. See the [consumer README](./audit-consumer-to-decision-audit-events/README.md) for details.

---

## Technology Stack

- **Language:** Python 3
- **Kafka Client:** [confluent-kafka](https://github.com/confluentinc/confluent-kafka-python) >= 2.6.0
- **Database:** PostgreSQL via [psycopg2-binary](https://pypi.org/project/psycopg2-binary/) >= 2.9.9
- **Testing:** pytest
- **Security:** SASL/SSL authentication support (PLAINTEXT, SASL_PLAINTEXT, SASL_SSL, SSL)

---

## Repository Principles

- **Source Code Only**: The repository is strictly for source code. Please avoid committing any artifacts.
- **Branching Strategy**: We follow a structured branching model with the following branches ([DevOps principles](https://acn-reinvention-ai.atlassian.net/wiki/spaces/RIAI/pages/51183640/DevOps+principles)):
  - `dev`: For ongoing development.
  - `release`: For preparing production-ready releases.
  - `main`: The stable branch for production.
  - Additional version-related branches may be introduced post-General Availability (GA).
- **Code Ownership**: The `CODEOWNERS` file defines the responsible individuals or teams for maintaining the repository and ensuring compliance with established rules.
- **Dynamic Application Scans**: Bruno collections are maintained in a dedicated folder to support dynamic application scanning needs.

## Development Guidelines

- Follow the [DevOps principles of the ReInvention.AI platform](https://acn-reinvention-ai.atlassian.net/wiki/spaces/RIAI/pages/51183640/DevOps+principles).
- Keep the repository clean and organized for efficient collaboration.
- Each consumer directory is an independent Python application with its own `requirements.txt`, `pytest.ini`, and test suite.
- Leverage templates and actions from the following resources:
  - [Architecture Blueprints](https://github.com/Accenture-NEU/312826_architecture_blueprints)
  - [CI/CD Actions](https://github.com/Accenture-NEU/312826_ci-cd)

## Continuous Integration (CI) Pipeline

As a contributor, you are responsible for the CI pipeline. Ensure that all changes are matching the guidelines in each static branch. Inform the `neu.riai.devops` team about any newly added artifacts that require deployment pipelines into environments.