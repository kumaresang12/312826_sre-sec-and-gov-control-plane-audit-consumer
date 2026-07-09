"""
Signal Event Service — logs OPA signal messages received from Kafka.

Sample/diagnostic consumer handler for the opa_create and opa_update
topics.  No persistence — messages are written to the console only.
"""

import logging
from typing import Any, Dict

logger = logging.getLogger(__name__)


def process_signal_event(message: Dict[str, Any]) -> None:
    """
    Service handler — logs the received signal message to console.

    Args:
        message: Deserialized message dict from Kafka.
    """
    logger.info(
        ">>>>>>>>>>>[SIGNAL] Message received | message=%s",
        message,
    )
