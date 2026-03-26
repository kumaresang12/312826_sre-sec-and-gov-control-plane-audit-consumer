"""
Domain Event Router — consumer application entry point.

Initialises the Kafka producer, creates the Kafka consumer adapter with
the router service handler, and starts the blocking poll loop.
"""

import logging

from config.config import get_config
from data.kafkaConsumerAdapter import KafkaConsumerAdapter
from service.routerService import init_producer, close_producer, route_event

logger = logging.getLogger(__name__)


def run() -> None:
    """Bootstrap and run the domain event router."""
    config = get_config()
    logging.basicConfig(
        level=config.get("logLevel", "INFO"),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    logger.info("Initialising domain event router...")

    # Initialise the Kafka producer and dedicated event loop
    init_producer()

    # Create Kafka consumer adapter with the router service handler
    consumer = KafkaConsumerAdapter(
        service_handler=route_event,
    )

    try:
        consumer.start()
    except KeyboardInterrupt:
        logger.info("Interrupted by user.")
    finally:
        consumer.close()
        close_producer()
        logger.info("Domain event router shut down.")
