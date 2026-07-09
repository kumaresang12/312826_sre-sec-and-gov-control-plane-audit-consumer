"""
Signal consumer application entry point.

Starts two Kafka consumers — one for opa_create, one for opa_update —
each running in its own daemon thread.  Both consumers log received
messages to the console only; no database writes.

Run with: python local_signal_main.py
"""

import logging
import signal
import threading

from config.config import get_config
from data.kafkaConsumerAdapter import KafkaConsumerAdapter
from service.signalEventService import process_signal_event

logger = logging.getLogger(__name__)

_consumers: list = []
_stop_event = threading.Event()


def _build_signal_consumer(topic: str, group_id: str) -> KafkaConsumerAdapter:
    """Create a KafkaConsumerAdapter wired to the given topic and group."""
    config = get_config()
    kafka_base = config["kafka"]
    consumer_section = kafka_base["consumer"]

    config_override = {
        "bootstrapServers": kafka_base["bootstrapServers"],
        "consumer": {
            "topic": topic,
            "groupId": group_id,
            "autoOffsetReset": consumer_section["autoOffsetReset"],
            "enableAutoCommit": consumer_section["enableAutoCommit"],
            "maxPollIntervalMs": consumer_section["maxPollIntervalMs"],
            "sessionTimeoutMs": consumer_section["sessionTimeoutMs"],
            "heartbeatIntervalMs": consumer_section["heartbeatIntervalMs"],
            "pollTimeoutSeconds": consumer_section["pollTimeoutSeconds"],
        },
        "security": kafka_base["security"],
    }
    return KafkaConsumerAdapter(
        service_handler=process_signal_event,
        config_override=config_override,
    )


def _shutdown_all(signum, frame) -> None:
    logger.info("Shutdown signal %s received — stopping signal consumers...", signum)
    for consumer in _consumers:
        consumer.close()
    _stop_event.set()


def run() -> None:
    """Bootstrap and run the OPA signal consumers."""
    config = get_config()
    logging.basicConfig(
        level=config.get("logLevel", "INFO"),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    logger.info("Initialising signal consumers...")

    consumer_section = config["kafka"]["consumer"]
    create_topic = consumer_section.get("signalTopicCreate", "opa_create")
    update_topic = consumer_section.get("signalTopicUpdate", "opa_update")

    consumer_create = _build_signal_consumer(create_topic, "signal-create-consumer-group")
    consumer_update = _build_signal_consumer(update_topic, "signal-update-consumer-group")

    _consumers.extend([consumer_create, consumer_update])

    signal.signal(signal.SIGINT, _shutdown_all)
    signal.signal(signal.SIGTERM, _shutdown_all)

    threads = [
        threading.Thread(target=consumer_create.start, name="signal-create", daemon=True),
        threading.Thread(target=consumer_update.start, name="signal-update", daemon=True),
    ]

    for t in threads:
        t.start()

    logger.info("Signal consumers started — listening on '%s' and '%s'.", create_topic, update_topic)

    try:
        _stop_event.wait()
    except KeyboardInterrupt:
        logger.info("Interrupted by user.")
        for consumer in _consumers:
            consumer.close()

    for t in threads:
        t.join(timeout=10)

    logger.info("Signal consumers shut down.")
