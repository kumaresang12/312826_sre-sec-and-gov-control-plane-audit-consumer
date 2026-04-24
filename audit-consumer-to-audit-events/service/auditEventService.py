"""
Audit Event Service — persists Kafka audit messages to the
unified ``audit_events`` table (001_create_audit_events.sql).

This module is the ``service_handler`` passed to the KafkaConsumerAdapter.
The incoming message already contains the full audit event envelope
(event_type, resource_type, actor_id, payload, etc.), so this service
simply reads them and inserts a row.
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
    INSERT INTO {_SCHEMA}.audit_events (
        event_id, event_type, event_version,
        tenant_id, timestamp,
        actor_id, actor_roles,
        resource_type, resource_id, action,
        payload,
        trace_id, request_id,
        service, region,
        previous_event_hash, signature
    ) VALUES (
        %(event_id)s, %(event_type)s, %(event_version)s,
        %(tenant_id)s, %(timestamp)s,
        %(actor_id)s, %(actor_roles)s,
        %(resource_type)s, %(resource_id)s, %(action)s,
        %(payload)s,
        %(trace_id)s, %(request_id)s,
        %(service)s, %(region)s,
        %(previous_event_hash)s, %(signature)s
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
    Service handler — reads envelope fields directly from the Kafka
    message and inserts them into the ``audit_events`` table.

    Args:
        message: Deserialized audit event dict from Kafka.

    Raises:
        RuntimeError: If the adapter has not been initialised.
    """
    if _db is None:
        raise RuntimeError("PostgreSQL adapter not initialised. Call init_db() first.")

    params = _map_message_to_params(message)
    _db.execute(_INSERT_SQL, params)
    logger.info(
        "Audit event persisted: event_id=%s tenant=%s event_type=%s",
        message.get("event_id"),
        message.get("tenant_id"),
        message.get("event_type"),
    )


# ── Private helpers ──────────────────────────────────────────────────────────

def _map_message_to_params(msg: Dict[str, Any]) -> Dict[str, Any]:
    """
    Map a Kafka audit event envelope to the named parameters expected by
    ``_INSERT_SQL``.  All fields are read directly from the message.
    """
    return {
        "event_id": msg.get("event_id"),
        "event_type": msg.get("event_type", "unknown"),
        "event_version": msg.get("event_version", "1.0"),
        "tenant_id": msg.get("tenant_id", "unknown"),
        "timestamp": msg.get("timestamp"),
        "actor_id": msg.get("actor_id", "unknown"),
        "actor_roles": _to_jsonb(msg.get("actor_roles", [])),
        "resource_type": msg.get("resource_type", "unknown"),
        "resource_id": msg.get("resource_id", "unknown"),
        "action": msg.get("action", "unknown"),
        "payload": _to_jsonb(msg.get("payload", {})),
        "trace_id": msg.get("trace_id", "unknown"),
        "request_id": msg.get("request_id"),
        "service": msg.get("service", "unknown"),
        "region": msg.get("region", "unknown"),
        "previous_event_hash": msg.get("previous_event_hash"),
        "signature": msg.get("signature"),
    }


def _to_jsonb(value: Any) -> Optional[str]:
    """Serialise a Python object to a JSON string for JSONB columns."""
    if value is None:
        return None
    return json.dumps(value, default=str)
