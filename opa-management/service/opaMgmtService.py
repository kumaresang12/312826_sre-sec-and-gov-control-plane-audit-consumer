"""
OPA Management Service.

Processes ``opa_create``, ``opa_update``, and ``opa_delete`` signals from Kafka
and applies the corresponding write operation to the configured GitHub repository.
After each successful GitHub operation an audit event is produced to the
``secgov.audit.events`` Kafka topic.

Signal schemas
--------------
Create / Update::

    {
        "signal_type": "opa_create" | "opa_update",
        "data": {
            "timestamp": <unix_ns>,
            "filepath":  "data/v1/tenants/<tenant>/<rule_type>/<rule>.json",
            "content":   { ... }
        }
    }

Delete::

    {
        "signal_type": "opa_delete",
        "data": {
            "timestamp": <unix_ns>,
            "filepath":  "data/v1/tenants/<tenant>/<rule_type>/<rule>.json"
        }
    }

Fallback behaviour
------------------
* CREATE on existing file  → treated as UPDATE (warning logged).
* UPDATE on missing file   → treated as CREATE (warning logged).
* DELETE on missing file   → aborted (warning logged; offset still committed).
* 409 Conflict on write    → SHA re-fetched and write retried once; OPA wins.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Tuple

from config.config import get_config
from data.githubAdapter import GitHubWriteAdapter
from data.kafkaProducerAdapter import KafkaProducerAdapter

logger = logging.getLogger(__name__)

# ── Module-level adapter references ─────────────────────────────────────────

_github: Optional[GitHubWriteAdapter] = None
_producer: Optional[KafkaProducerAdapter] = None


# ── Lifecycle ─────────────────────────────────────────────────────────────────

def init_adapters(github_cfg: Dict[str, Any], kafka_cfg: Dict[str, Any]) -> None:
    """Initialise the GitHub write adapter and Kafka producer.

    Must be called once at startup before ``process_opa_signal`` is used.
    """
    global _github, _producer
    _github = GitHubWriteAdapter(
        owner=github_cfg["owner"],
        repo=github_cfg["repo"],
        branch=github_cfg["targetBranch"],
    )
    _producer = KafkaProducerAdapter(config_override=kafka_cfg)
    logger.info(
        "OPA management adapters initialised — repo=%s/%s branch=%s",
        github_cfg["owner"],
        github_cfg["repo"],
        github_cfg["targetBranch"],
    )


def close_adapters() -> None:
    """Close the Kafka producer and release adapter references."""
    global _github, _producer
    if _producer is not None:
        _producer.close()
        _producer = None
    _github = None
    logger.info("OPA management adapters closed.")


# ── Service handler (passed to KafkaConsumerAdapter) ─────────────────────────

def process_opa_signal(message: Dict[str, Any]) -> None:
    """Dispatch an incoming Kafka signal to the appropriate handler.

    Args:
        message: Deserialized Kafka message dict containing ``signal_type``
                 and ``data`` keys.

    Raises:
        RuntimeError: If adapters have not been initialised.
    """
    if _github is None:
        raise RuntimeError("GitHub adapter not initialised. Call init_adapters() first.")

    signal_type = str(message.get("signal_type", "")).lower()
    data = message.get("data") or {}
    filepath = str(data.get("filepath") or "").strip()

    if not filepath:
        logger.warning(
            "Received '%s' signal with no filepath — skipping.", signal_type
        )
        return

    if signal_type in ("opa_create", "opa_update"):
        content = data.get("content")
        if content is None:
            logger.warning(
                "Received '%s' signal for '%s' with no content — skipping.",
                signal_type,
                filepath,
            )
            return
        if signal_type == "opa_create":
            _handle_create(filepath, content, data)
        else:
            _handle_update(filepath, content, data)
    elif signal_type == "opa_delete":
        _handle_delete(filepath, data)
    else:
        logger.warning("Unknown signal_type '%s' — skipping.", signal_type)


# ── Signal handlers ───────────────────────────────────────────────────────────

def _handle_create(filepath: str, content: Any, data: Dict[str, Any]) -> None:
    """Handle ``opa_create``: write *content* to *filepath* on GitHub.

    If the file already exists the operation is silently promoted to an update
    (a warning is logged to record the promotion).
    """
    existing_sha = _github.get_file_sha(filepath)

    if existing_sha is not None:
        logger.warning(
            "CREATE signal for '%s': file already exists — promoting to update.",
            filepath,
        )
        _github.create_or_update_file(
            filepath=filepath,
            content=content,
            sha=existing_sha,
            commit_message=f"opa-management-consumer: update {filepath} (create→update)",
        )
        _emit_audit_event("opamanagement.github.update", filepath, data, converted_from="create")
    else:
        _github.create_or_update_file(
            filepath=filepath,
            content=content,
            sha=None,
            commit_message=f"opa-management-consumer: create {filepath}",
        )
        _emit_audit_event("opamanagement.github.create", filepath, data)


def _handle_update(filepath: str, content: Any, data: Dict[str, Any]) -> None:
    """Handle ``opa_update``: overwrite *filepath* on GitHub with *content*.

    If the file does not exist the operation is promoted to a create
    (a warning is logged to record the promotion).
    """
    existing_sha = _github.get_file_sha(filepath)

    if existing_sha is None:
        logger.warning(
            "UPDATE signal for '%s': file does not exist — promoting to create.",
            filepath,
        )
        _github.create_or_update_file(
            filepath=filepath,
            content=content,
            sha=None,
            commit_message=f"opa-management-consumer: create {filepath} (update→create)",
        )
        _emit_audit_event("opamanagement.github.create", filepath, data, converted_from="update")
    else:
        _github.create_or_update_file(
            filepath=filepath,
            content=content,
            sha=existing_sha,
            commit_message=f"opa-management-consumer: update {filepath}",
        )
        _emit_audit_event("opamanagement.github.update", filepath, data)


def _handle_delete(filepath: str, data: Dict[str, Any]) -> None:
    """Handle ``opa_delete``: remove *filepath* from GitHub.

    If the file does not exist the delete is aborted and a warning is logged.
    No audit event is emitted for an aborted delete.
    """
    existing_sha = _github.get_file_sha(filepath)

    if existing_sha is None:
        logger.warning(
            "DELETE signal for '%s': file does not exist — delete aborted.",
            filepath,
        )
        return

    _github.delete_file(
        filepath=filepath,
        sha=existing_sha,
        commit_message=f"opa-management-consumer: delete {filepath}",
    )
    _emit_audit_event("opamanagement.github.delete", filepath, data)


# ── Audit helpers ─────────────────────────────────────────────────────────────

def _emit_audit_event(
    event_type: str,
    filepath: str,
    data: Dict[str, Any],
    converted_from: Optional[str] = None,
) -> None:
    """Produce a schema-aligned audit event to the configured audit Kafka topic.

    Context fields (actor_id, actor_roles, region, trace_id, change, reason)
    are read from ``data['context']``, which is forwarded by the API layer in
    the signal message.  A WARNING is logged for each missing context field —
    the GitHub write is never blocked by a missing audit context.

    Failures are logged but never re-raised so that a producer error cannot
    cause the GitHub write to be re-processed.
    """
    if _producer is None:
        logger.warning(
            "Kafka producer not initialised — audit event not emitted for '%s'.",
            filepath,
        )
        return

    tenant_id, rule_type, rule = _parse_filepath(filepath)

    # ── Context forwarded from the API endpoint layer ─────────────────────
    ctx = data.get("context") or {}
    _CONTEXT_FIELDS = ("actor_id", "actor_roles", "region", "trace_id", "request_id", "change", "reason")
    for field in _CONTEXT_FIELDS:
        if not ctx.get(field):
            logger.warning(
                "Audit context missing '%s' for '%s' — field not forwarded in signal message.",
                field,
                filepath,
            )

    actor_id: str = ctx.get("actor_id") or "opa-management-consumer"
    actor_roles: list = ctx.get("actor_roles") or ["system"]
    region: str = ctx.get("region") or "unknown"
    trace_id: str = ctx.get("trace_id") or str(uuid.uuid4())
    request_id: Optional[str] = ctx.get("request_id") or None
    change: str = ctx.get("change") or ""
    reason: str = ctx.get("reason") or ""

    action = event_type.split(".")[-1]  # "create" | "update" | "delete"
    payload: Dict[str, Any] = {
        "rule_type": rule_type,
        "rule": rule,
    }
    if converted_from:
        payload["converted_from"] = converted_from

    audit_event: Dict[str, Any] = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_version": "1.0",
        "tenant_id": tenant_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "actor_id": actor_id,
        "actor_roles": actor_roles,
        "resource_type": "opa_rule",
        "resource_id": f"{rule_type}/{rule}",
        "action": action,
        "payload": payload,
        "trace_id": trace_id,
        "request_id": request_id,
        "service": "opa-management-consumer",
        "region": region,
        "previous_event_hash": None,
        "signature": None,
    }

    audit_topic = get_config().get("kafka", {}).get("auditTopic", "secgov.audit.events")
    try:
        _producer.send_message(topic=audit_topic, value=audit_event)
        logger.info(
            "Audit event emitted: event_type=%s filepath=%s trace_id=%s",
            event_type, filepath, trace_id,
        )
    except Exception as exc:
        logger.error(
            "Failed to emit audit event for '%s' (event_type=%s): %s",
            filepath,
            event_type,
            exc,
        )


def _parse_filepath(filepath: str) -> Tuple[str, str, str]:
    """Extract ``(tenant_id, rule_type, rule_name)`` from a repository filepath.

    Expected format: ``data/v1/tenants/<tenant_id>/<rule_type>/<rule_name>.json``

    The file extension is stripped so ``resource_id`` in audit events matches
    the API layer format (``"{rule_type}/{rule_name}"`` without extension).

    Example:
        ``"data/v1/tenants/riai-sec/product_rules/canvas.json"``
        → ``("riai-sec", "product_rules", "canvas")``
    """
    parts = filepath.strip("/").split("/")
    raw_rule = parts[-1] if parts else filepath
    rule = raw_rule.rsplit(".", 1)[0] if "." in raw_rule else raw_rule
    rule_type = parts[-2] if len(parts) >= 2 else "unknown"
    tenant_id = parts[-3] if len(parts) >= 3 else "unknown"
    return tenant_id, rule_type, rule
