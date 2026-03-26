"""
Consumer application entry point.

Initialises the PostgreSQL adapter, creates the Kafka consumer
adapter with the audit event service handler, and starts the blocking poll loop.
"""

import logging

from config.config import get_config
from data.kafkaConsumerAdapter import KafkaConsumerAdapter
from service.auditEventService import init_db, close_db, process_audit_event

logger = logging.getLogger(__name__)


def run() -> None:
    """Bootstrap and run the audit-events consumer."""
    config = get_config()
    logging.basicConfig(
        level=config.get("logLevel", "INFO"),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    logger.info("Initialising audit-events consumer...")

    # Initialise PostgreSQL adapter
    init_db(config["postgres"])

    # Create Kafka consumer adapter with the audit event service handler
    consumer = KafkaConsumerAdapter(
        service_handler=process_audit_event,
    )

    try:
        consumer.start()
    except KeyboardInterrupt:
        logger.info("Interrupted by user.")
    finally:
        consumer.close()
        close_db()
        logger.info("Audit-events consumer shut down.")
