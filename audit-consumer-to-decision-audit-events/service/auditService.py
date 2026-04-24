"""
Audit Service — maps Kafka audit messages to the decision_audit_events table.

This module is the ``service_handler`` passed to the KafkaConsumerAdapter.
It delegates all database operations to a :class:`PostgreSQLAdapter` instance.
"""

import json
import logging
from typing import Any, Dict, Optional

from data.postgreSQLAdapter import PostgreSQLAdapter
from config.config import get_config

logger = logging.getLogger(__name__)

# Get schema from config or default
_SCHEMA = get_config().get("postgres", {}).get("schema", "secgov_audit")

# ── Module-level adapter reference ───────────────────────────────────────────

_db: Optional[PostgreSQLAdapter] = None

_INSERT_SQL = f"""
    INSERT INTO {_SCHEMA}.decision_audit_events (
        event_id, decision_id, trace_id, request_id, tenant_id,
        decision, policy_version,
        request_payload, response_payload,
        actor_username, actor_roles,
        api_uri, api_verb,
        graphql_type, graphql_operation,
        data_class, target_region,
        denial_reasons,
        client_azp, client_aud, source_region,
        timestamp, evaluation_time_ms,
        kafka_published, kafka_published_at
    ) VALUES (
        %(event_id)s, %(decision_id)s, %(trace_id)s, %(request_id)s, %(tenant_id)s,
        %(decision)s, %(policy_version)s,
        %(request_payload)s, %(response_payload)s,
        %(actor_username)s, %(actor_roles)s,
        %(api_uri)s, %(api_verb)s,
        %(graphql_type)s, %(graphql_operation)s,
        %(data_class)s, %(target_region)s,
        %(denial_reasons)s,
        %(client_azp)s, %(client_aud)s, %(source_region)s,
        %(timestamp)s, %(evaluation_time_ms)s,
        true, NOW()
    )
    ON CONFLICT (event_id) DO NOTHING
"""


# ── Public functions ─────────────────────────────────────────────────────────

def init_db(postgres_cfg: Dict[str, Any]) -> None:
    """
    Initialise the module-level PostgreSQL adapter.

    Must be called once at startup before ``process_audit_event`` is used.
    """
    global _db
    _db = PostgreSQLAdapter(config_override=postgres_cfg)


def close_db() -> None:
    """Close the PostgreSQL adapter and release all connections."""
    global _db
    if _db is not None:
        _db.close()
        _db = None


def process_audit_event(message: Dict[str, Any]) -> None:
    """
    Service handler — maps a Kafka audit message to the
    ``decision_audit_events`` table and inserts it.

    This function is designed to be passed as the ``service_handler``
    argument to :class:`KafkaConsumerAdapter`.

    Args:
        message: Deserialized audit event dict from the Kafka topic.

    Raises:
        RuntimeError: If the adapter has not been initialised.
    """
    if _db is None:
        raise RuntimeError("PostgreSQL adapter not initialised. Call init_db() first.")

    params = _map_message_to_params(message)
    _db.execute(_INSERT_SQL, params)
    logger.info(
        "Audit event persisted: event_id=%s tenant=%s decision=%s",
        message.get("event_id"),
        message.get("tenant_id"),
        message.get("decision"),
    )


# ── Private helpers ──────────────────────────────────────────────────────────

def _map_message_to_params(msg: Dict[str, Any]) -> Dict[str, Any]:
    """
    Map a Kafka audit event dict to the named parameters expected by
    ``_INSERT_SQL``.

    Envelope-level fields (event_id, tenant_id, actor_id, etc.) and
    decision-specific fields are read from the top level.  Only
    ``request_payload`` and ``response_payload`` are read from the
    nested ``payload`` dict.

    JSONB columns are serialised to JSON strings via ``_to_jsonb``.
    """
    payload = msg.get("payload", {})
    return {
        "event_id": msg.get("event_id"),
        "decision_id": msg.get("decision_id"),
        "trace_id": msg.get("trace_id"),
        "request_id": msg.get("request_id"),
        "tenant_id": msg.get("tenant_id", "unknown"),
        "decision": msg.get("decision", "deny"),
        "policy_version": msg.get("policy_version", "v1.0.0"),
        "request_payload": _to_jsonb(payload.get("request_payload", {})),
        "response_payload": _to_jsonb(payload.get("response_payload", {})),
        "actor_username": msg.get("actor_id"),
        "actor_roles": _to_jsonb(msg.get("actor_roles", [])),
        "api_uri": msg.get("api_uri"),
        "api_verb": msg.get("api_verb"),
        "graphql_type": msg.get("graphql_type"),
        "graphql_operation": msg.get("graphql_operation"),
        "data_class": msg.get("data_class"),
        "target_region": msg.get("target_region"),
        "denial_reasons": _to_jsonb(msg.get("denial_reasons", [])),
        "client_azp": msg.get("client_azp"),
        "client_aud": _to_jsonb(msg.get("client_aud")),
        "source_region": msg.get("region"),
        "timestamp": msg.get("timestamp"),
        "evaluation_time_ms": msg.get("evaluation_time_ms"),
    }


def _to_jsonb(value: Any) -> Optional[str]:
    """Serialise a Python object to a JSON string for JSONB columns."""
    if value is None:
        return None
    return json.dumps(value, default=str)
