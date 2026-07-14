"""
Synchronous Kafka Producer Adapter.

Provides a simple synchronous producer used by opaMgmtService to emit audit
events after each GitHub operation.  The producer flushes after every message
to guarantee delivery before returning.

Usage:
    adapter = KafkaProducerAdapter()
    adapter.send_message("secgov.audit.events", {"event_type": "opamanagement.github.create", ...})
    adapter.close()
"""
from __future__ import annotations

import json
import logging
from typing import Any, Dict, Optional

from confluent_kafka import Producer as ConfluentProducer

logger = logging.getLogger(__name__)


class KafkaProducerError(Exception):
    """Raised when a Kafka produce or delivery operation fails."""


class KafkaProducerAdapter:
    """
    Synchronous Kafka producer adapter.

    Configurable properties (via config dict ``kafka`` section):
        - ``bootstrapServers``             — Kafka broker addresses
        - ``producer.flushTimeoutSeconds`` — max seconds to wait for delivery
        - ``security.*``                   — SASL / SSL authentication settings
    """

    def __init__(
        self,
        config_override: Optional[Dict[str, Any]] = None,
    ) -> None:
        kafka_cfg = self._load_config(config_override)
        producer_conf = self._build_producer_config(kafka_cfg)
        self._flush_timeout: float = float(
            kafka_cfg.get("producer", {}).get("flushTimeoutSeconds", 10.0)
        )
        self._producer: Optional[ConfluentProducer] = ConfluentProducer(producer_conf)
        logger.info(
            "Kafka producer initialised — servers=%s",
            kafka_cfg.get("bootstrapServers"),
        )

    # ── Public interface ─────────────────────────────────────────────────────

    def send_message(
        self,
        topic: str,
        value: Dict[str, Any],
        key: Optional[str] = None,
    ) -> None:
        """Produce *value* (serialised as JSON) to *topic* and flush synchronously.

        Args:
            topic: Target Kafka topic name.
            value: Message payload serialised to JSON.
            key:   Optional message key for partition assignment.

        Raises:
            KafkaProducerError: On serialisation or delivery failure.
        """
        if self._producer is None:
            raise KafkaProducerError(
                "Producer is closed. Create a new KafkaProducerAdapter instance."
            )

        delivery_error: list[Optional[Exception]] = [None]

        def _on_delivery(err, msg):
            if err is not None:
                delivery_error[0] = KafkaProducerError(f"Delivery failed: {err}")
            else:
                logger.debug(
                    "Message delivered to %s [%d] @ offset %d",
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                )

        try:
            serialized = json.dumps(value, default=str).encode("utf-8")
            encoded_key = key.encode("utf-8") if isinstance(key, str) else key
            self._producer.produce(
                topic=topic,
                value=serialized,
                key=encoded_key,
                callback=_on_delivery,
            )
            remaining = self._producer.flush(timeout=self._flush_timeout)
            if remaining > 0:
                raise KafkaProducerError(
                    f"Flush timed out: {remaining} message(s) undelivered after "
                    f"{self._flush_timeout}s."
                )
            if delivery_error[0] is not None:
                raise delivery_error[0]
        except KafkaProducerError:
            raise
        except Exception as exc:
            logger.error("Failed to produce message to '%s': %s", topic, exc)
            raise KafkaProducerError(f"Failed to produce message: {exc}") from exc

    def close(self) -> None:
        """Flush any outstanding messages and release the underlying producer."""
        if self._producer is not None:
            remaining = self._producer.flush(timeout=self._flush_timeout)
            if remaining > 0:
                logger.warning(
                    "%d message(s) not delivered on producer close.", remaining
                )
            self._producer = None
            logger.info("Kafka producer closed.")

    # ── Private helpers ──────────────────────────────────────────────────────

    @staticmethod
    def _load_config(
        config_override: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        if config_override is not None:
            return config_override
        try:
            from config.config import get_config

            return get_config().get("kafka", {})
        except ImportError:
            logger.warning(
                "config.config not available; falling back to default Kafka "
                "producer configuration."
            )
            return {"bootstrapServers": "127.0.0.1:9092"}

    @staticmethod
    def _build_producer_config(kafka_cfg: Dict[str, Any]) -> Dict[str, Any]:
        conf: Dict[str, Any] = {
            "bootstrap.servers": kafka_cfg.get("bootstrapServers", "127.0.0.1:9092"),
        }

        producer_cfg = kafka_cfg.get("producer", {})
        if producer_cfg.get("enableIdempotence"):
            conf["enable.idempotence"] = producer_cfg["enableIdempotence"]
        if producer_cfg.get("acks"):
            conf["acks"] = producer_cfg["acks"]
        if producer_cfg.get("retries") is not None:
            conf["retries"] = producer_cfg["retries"]
        if producer_cfg.get("lingerMs") is not None:
            conf["linger.ms"] = producer_cfg["lingerMs"]
        if producer_cfg.get("batchSize") is not None:
            conf["batch.size"] = producer_cfg["batchSize"]
        if producer_cfg.get("compressionType"):
            conf["compression.type"] = producer_cfg["compressionType"]

        security = kafka_cfg.get("security", {})
        protocol = security.get("protocol", "PLAINTEXT")
        conf["security.protocol"] = protocol

        if protocol in ("SASL_PLAINTEXT", "SASL_SSL"):
            conf["sasl.mechanism"] = security.get("saslMechanism", "PLAIN")
            if security.get("saslUsername"):
                conf["sasl.username"] = security["saslUsername"]
            if security.get("saslPassword"):
                conf["sasl.password"] = security["saslPassword"]

        if protocol in ("SSL", "SASL_SSL"):
            if security.get("sslCaLocation"):
                conf["ssl.ca.location"] = security["sslCaLocation"]
            if security.get("sslCertificateLocation"):
                conf["ssl.certificate.location"] = security["sslCertificateLocation"]
            if security.get("sslKeyLocation"):
                conf["ssl.key.location"] = security["sslKeyLocation"]
            if security.get("sslKeyPassword"):
                conf["ssl.key.password"] = security["sslKeyPassword"]

        return conf
