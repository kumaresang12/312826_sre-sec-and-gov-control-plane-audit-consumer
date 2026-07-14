"""
Consumer application entry point.

Initialises the GitHub write adapter and Kafka producer, creates the Kafka
consumer adapter with the OPA management service handler, and starts the
blocking poll loop.
"""

import logging

from config.config import get_config
from data.kafkaConsumerAdapter import KafkaConsumerAdapter
from service.opaMgmtService import init_adapters, close_adapters, process_opa_signal

logger = logging.getLogger(__name__)


def run() -> None:
    """Bootstrap and run the OPA management consumer."""
    config = get_config()
    logging.basicConfig(
        level=config.get("logLevel", "INFO"),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    logger.info("Initialising opa-management-consumer...")

    init_adapters(
        github_cfg=config["github"],
        kafka_cfg=config["kafka"],
    )

    consumer = KafkaConsumerAdapter(
        service_handler=process_opa_signal,
    )

    try:
        consumer.start()
    except KeyboardInterrupt:
        logger.info("Interrupted by user.")
    finally:
        consumer.close()
        close_adapters()
        logger.info("OPA management consumer shut down.")
