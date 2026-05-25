"""
Generic, configurable Kafka Consumer Adapter.

Provides a reusable consumer that polls a Kafka topic and delegates each
message to a pluggable service handler.  Configuration is driven by
environment variables (via ``app.config``) or an explicit override dict.

Usage:
    from data.kafkaConsumerAdapter import KafkaConsumerAdapter

    adapter = KafkaConsumerAdapter(
        service_handler=my_processing_function,
        config_override={"bootstrapServers": "broker:9092", ...},
    )
    adapter.start()   # blocking poll loop — call from main thread
    adapter.close()   # graceful shutdown (also triggered by SIGINT/SIGTERM)
"""

import json
import logging
import signal
import threading
from typing import Any, Callable, Dict, Optional

from confluent_kafka import Consumer as ConfluentConsumer, KafkaError, KafkaException

logger = logging.getLogger(__name__)


# ── Custom exception ─────────────────────────────────────────────────────────

class KafkaConsumerError(Exception):
    """Raised when a Kafka consumer operation fails."""


# ── Adapter ──────────────────────────────────────────────────────────────────

class KafkaConsumerAdapter:
    """
    Generic Kafka consumer adapter.

    Configurable properties:
        - ``topic``              — Kafka topic to subscribe to
        - ``service_handler``    — callable invoked per message: ``fn(dict) -> None``
        - ``consumerGroup``      — consumer group ID
        - ``autoOffsetReset``    — ``earliest`` | ``latest``
        - ``enableAutoCommit``   — manual commit by default (at-least-once)
        - ``maxPollIntervalMs``  — max interval between polls before rebalance
        - ``sessionTimeoutMs``   — session timeout for group membership
        - ``heartbeatIntervalMs``— heartbeat frequency to the broker
        - ``pollTimeoutSeconds`` — ``poll()`` timeout per iteration
        - ``security.*``         — SASL / SSL authentication settings
    """

    def __init__(
        self,
        service_handler: Callable[[Dict[str, Any]], None],
        config_override: Optional[Dict[str, Any]] = None,
    ) -> None:
        self._service_handler = service_handler
        self._consumer: Optional[ConfluentConsumer] = None
        self._running = False
        self._poll_timeout: float = 1.0

        kafka_cfg = self._load_config(config_override)
        self._topic = kafka_cfg.get("consumer", {}).get("topic", "secgov.decision.audit.events")
        self._initialize(kafka_cfg)

    # ── Public interface ─────────────────────────────────────────────────────

    def start(self) -> None:
        """
        Subscribe to the configured topic and enter the blocking poll loop.

        Each successfully deserialized message is passed to the
        ``service_handler``.  The offset is committed **only** after the
        handler returns without raising an exception (at-least-once
        semantics).  Deserialization or handler errors are logged and the
        message is skipped.

        The loop exits on ``close()`` or when a termination signal
        (SIGINT / SIGTERM) is received.
        """
        self._running = True
        self._register_signal_handlers()
        self._consumer.subscribe([self._topic])

        logger.info(
            "Consumer started — topic=%s, group=%s",
            self._topic,
            self._consumer_group,
        )

        while self._running:
            try:
                msg = self._consumer.poll(timeout=self._poll_timeout)
                if msg is None:
                    continue

                if msg.error():
                    self._handle_consumer_error(msg.error())
                    continue

                # Deserialize
                value = self._deserialize(msg)
                if value is None:
                    continue

                # Delegate to service handler
                try:
                    self._service_handler(value)
                except Exception as exc:
                    logger.error(
                        "Service handler failed for message at "
                        "partition=%s offset=%s: %s",
                        msg.partition(),
                        msg.offset(),
                        exc,
                    )
                    continue

                # Commit after successful processing
                if not self._auto_commit:
                    self._consumer.commit(message=msg, asynchronous=False)

            except KafkaException as exc:
                logger.error("Kafka exception during poll loop: %s", exc)
            except Exception as exc:
                logger.error("Unexpected error in poll loop: %s", exc)

        logger.info("Consumer poll loop exited.")

    def close(self) -> None:
        """Signal the poll loop to stop and close the underlying consumer."""
        self._running = False
        if self._consumer is not None:
            try:
                self._consumer.close()
                logger.info("Kafka consumer closed.")
            except Exception as exc:
                logger.error("Error closing consumer: %s", exc)
            finally:
                self._consumer = None

    # ── Private helpers ──────────────────────────────────────────────────────

    def _initialize(self, kafka_cfg: Dict[str, Any]) -> None:
        consumer_conf = self._build_consumer_config(kafka_cfg)
        consumer_section = kafka_cfg.get("consumer", {})

        self._poll_timeout = consumer_section.get("pollTimeoutSeconds", 1.0)
        self._auto_commit = consumer_section.get("enableAutoCommit", False)
        self._consumer_group = consumer_conf["group.id"]

        self._consumer = ConfluentConsumer(consumer_conf)

        logger.info(
            "Kafka consumer initialised — servers=%s, group=%s, topic=%s, "
            "protocol=%s, mechanism=%s, sasl_username=%s",
            kafka_cfg.get("bootstrapServers"),
            self._consumer_group,
            self._topic,
            consumer_conf.get("security.protocol", "PLAINTEXT"),
            consumer_conf.get("sasl.mechanism", "N/A"),
            consumer_conf.get("sasl.username", "(none)"),
        )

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
                "app.config not available; falling back to default Kafka "
                "consumer configuration."
            )
            return {
                "bootstrapServers": "127.0.0.1:9092",
                "consumer": {
                    "topic": "secgov.decision.audit.events",
                    "groupId": "audit-consumer-group",
                    "autoOffsetReset": "earliest",
                    "enableAutoCommit": False,
                },
            }

    @staticmethod
    def _build_consumer_config(kafka_cfg: Dict[str, Any]) -> Dict[str, str]:
        c = kafka_cfg.get("consumer", {})
        conf: Dict[str, Any] = {
            "bootstrap.servers": kafka_cfg.get("bootstrapServers", "127.0.0.1:9092"),
            "group.id": c.get("groupId", "audit-consumer-group"),
            "auto.offset.reset": c.get("autoOffsetReset", "earliest"),
            "enable.auto.commit": c.get("enableAutoCommit", False),
            "max.poll.interval.ms": c.get("maxPollIntervalMs", 300000),
            "session.timeout.ms": c.get("sessionTimeoutMs", 45000),
            "heartbeat.interval.ms": c.get("heartbeatIntervalMs", 3000),
        }

        # ── SASL / SSL authentication ──────────────────────────────────── 
        security = kafka_cfg.get("security", {})
        # Strip and normalise to guard against trailing whitespace / newlines
        # that AWS SSM parameters frequently carry when fetched by the pipeline.
        protocol = str(security.get("protocol", "PLAINTEXT"))
        conf["security.protocol"] = protocol

        if protocol in ("SASL_PLAINTEXT", "SASL_SSL"):
            # If JAAS config is provided, use it directly (preferred method)
            jaas_config = str(security.get("saslJaasConfig", "")).strip()
            if jaas_config:
                conf["sasl.jaas.config"] = jaas_config
                logger.info("Using JAAS configuration for SASL authentication")
            else:
                # Fallback to individual SASL properties
                conf["sasl.mechanism"] = str(security.get("saslMechanism", "PLAIN"))
                username = str(security.get("saslUsername", ""))
                password = str(security.get("saslPassword", ""))
                if username:
                    conf["sasl.username"] = username
                if password:
                    conf["sasl.password"] = password
                    logger.debug("SASL password length: %d chars, first 10 chars: %s", 
                                 len(password), password[:10])
                else:
                    logger.warning("SASL password is empty or not set")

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

    @staticmethod
    def _deserialize(msg) -> Optional[Dict[str, Any]]:
        try:
            raw = msg.value()
            if raw is None:
                return None
            return json.loads(raw.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            logger.error(
                "Failed to deserialize message at partition=%s offset=%s: %s",
                msg.partition(),
                msg.offset(),
                exc,
            )
            return None

    @staticmethod
    def _handle_consumer_error(error) -> None:
        if error.code() == KafkaError._PARTITION_EOF:
            logger.debug("Reached end of partition.")
        else:
            logger.error("Consumer error: %s", error)

    def _register_signal_handlers(self) -> None:
        """Register SIGINT/SIGTERM handlers for graceful shutdown."""
        if threading.current_thread() is threading.main_thread():
            def _shutdown(signum, frame):
                logger.info("Received signal %s — shutting down consumer...", signum)
                self._running = False

            signal.signal(signal.SIGINT, _shutdown)
            signal.signal(signal.SIGTERM, _shutdown)
