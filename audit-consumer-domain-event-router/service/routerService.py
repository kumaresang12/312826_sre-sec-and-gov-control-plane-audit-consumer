"""
Router Service — routes Kafka messages to destination topics based on service.

Reads the ``service`` field from each incoming audit event and looks it up
in the configurable routing table to determine the destination topic.
Messages with an unknown or missing service are logged and skipped.

The routing table is loaded from the ``routing`` key in app config
(``ROUTER_ROUTING_TABLE`` env var) as a JSON object mapping service values
to destination topic names:

    {"decision-service": "secgov.decision.audit.events"}

To add a new route, update the JSON — no code changes required.
"""

import asyncio
import logging
from typing import Any, Dict, Optional

from data.kafkaProducerAdapter import KafkaProducerAdapter, KafkaProducerError

logger = logging.getLogger(__name__)

# ── Module-level state ───────────────────────────────────────────────────────

_producer: Optional[KafkaProducerAdapter] = None
_routing_table: Dict[str, str] = {}
_event_loop: Optional[asyncio.AbstractEventLoop] = None


# ── Public functions ─────────────────────────────────────────────────────────

def init_producer() -> None:
    """
    Initialise the module-level Kafka producer, event loop, and routing table.

    Must be called once at startup before ``route_event`` is used.
    Creates a dedicated event loop that persists for the lifetime of the
    router so that ``route_event`` can produce messages synchronously.
    """
    global _producer, _routing_table, _event_loop

    from config.config import get_config

    config = get_config()
    _routing_table = config.get("routing", {})

    _event_loop = asyncio.new_event_loop()
    _producer = _event_loop.run_until_complete(
        KafkaProducerAdapter.create(
            config_override=config.get("kafka"),
        )
    )

    logger.info(
        "Router producer initialised. Routing table: %s",
        _routing_table,
    )


def close_producer() -> None:
    """Close the Kafka producer, event loop, and release resources."""
    global _producer, _event_loop
    if _producer is not None:
        _producer.close()
        _producer = None
    if _event_loop is not None:
        _event_loop.close()
        _event_loop = None


def route_event(message: Dict[str, Any]) -> None:
    """
    Service handler — route a single audit event to the appropriate
    destination topic based on its ``service`` field.

    This function is designed to be passed as the ``service_handler``
    argument to :class:`KafkaConsumerAdapter`.

    Args:
        message: Deserialized audit event dict from the source Kafka topic.

    Raises:
        RuntimeError: If the producer has not been initialised.
    """
    if _producer is None or _event_loop is None:
        raise RuntimeError(
            "Kafka producer not initialised. Call init_producer() first."
        )

    service = message.get("service")
    if service is None:
        logger.warning(
            "Skipping message without service field: event_id=%s",
            message.get("event_id"),
        )
        return

    destination_topic = _routing_table.get(service)
    if destination_topic is None:
        logger.warning(
            "No route configured for service=%s: event_id=%s",
            service,
            message.get("event_id"),
        )
        return

    try:
        _event_loop.run_until_complete(
            _producer.send_message(
                topic=destination_topic,
                value=message,
                key=message.get("tenant_id"),
                headers={"event_type": message.get("event_type", service)},
            )
        )
        logger.info(
            "Routed event_id=%s service=%s -> topic=%s",
            message.get("event_id"),
            service,
            destination_topic,
        )
    except Exception as exc:
        logger.error(
            "Failed to route event_id=%s to topic=%s: %s",
            message.get("event_id"),
            destination_topic,
            exc,
        )
