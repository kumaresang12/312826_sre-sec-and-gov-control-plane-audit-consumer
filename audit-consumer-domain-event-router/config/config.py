"""
Application configuration using environment variables with defaults.
"""
import os
import json
import logging

logger = logging.getLogger(__name__)

CONFIG = {
    "logLevel": os.getenv("LOG_LEVEL", "INFO"),
    "kafka": {
        "bootstrapServers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        "consumer": {
            "topic": os.getenv("KAFKA_CONSUMER_TOPIC", "secgov.audit.events"),
            "groupId": os.getenv("KAFKA_CONSUMER_GROUP_ID", "domain-event-router-group"),
            "autoOffsetReset": os.getenv("KAFKA_CONSUMER_AUTO_OFFSET_RESET", "earliest"),
            "enableAutoCommit": os.getenv("KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", "false").lower() == "true",
            "maxPollIntervalMs": int(os.getenv("KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS", "300000")),
            "sessionTimeoutMs": int(os.getenv("KAFKA_CONSUMER_SESSION_TIMEOUT_MS", "45000")),
            "heartbeatIntervalMs": int(os.getenv("KAFKA_CONSUMER_HEARTBEAT_INTERVAL_MS", "3000")),
            "pollTimeoutSeconds": float(os.getenv("KAFKA_CONSUMER_POLL_TIMEOUT_SECONDS", "1.0")),
        },
        "producer": {
            "enableIdempotence": os.getenv("KAFKA_PRODUCER_ENABLE_IDEMPOTENCE", "true").lower() == "true",
            "acks": os.getenv("KAFKA_PRODUCER_ACKS", "all"),
            "retries": int(os.getenv("KAFKA_PRODUCER_RETRIES", "3")),
            "retryBackoffMs": int(os.getenv("KAFKA_PRODUCER_RETRY_BACKOFF_MS", "100")),
            "lingerMs": int(os.getenv("KAFKA_PRODUCER_LINGER_MS", "5")),
            "batchSize": int(os.getenv("KAFKA_PRODUCER_BATCH_SIZE", "16384")),
            "compressionType": os.getenv("KAFKA_PRODUCER_COMPRESSION_TYPE", "snappy"),
            "flushTimeoutSeconds": float(os.getenv("KAFKA_PRODUCER_FLUSH_TIMEOUT_SECONDS", "10.0")),
        },
        "security": {
            "protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
            "saslMechanism": os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
            "saslUsername": os.getenv("KAFKA_SASL_USERNAME", "secgov-app"),
            "saslPassword": os.getenv("KAFKA_SASL_PASSWORD", ""),
            "saslJaasConfig": os.getenv("KAFKA_SASL_JAAS_CONFIG", ""),
            "sslCaLocation": os.getenv("KAFKA_SSL_CA_LOCATION", ""),
            "sslCertificateLocation": os.getenv("KAFKA_SSL_CERTIFICATE_LOCATION", ""),
            "sslKeyLocation": os.getenv("KAFKA_SSL_KEY_LOCATION", ""),
            "sslKeyPassword": os.getenv("KAFKA_SSL_KEY_PASSWORD", ""),
        },
    },
    "routing": json.loads(
        os.getenv(
            "ROUTER_ROUTING_TABLE",
            '{"decision-service": "secgov.decision.audit.events"}',
        )
    ),
}


def get_config():
    """Return the application configuration dictionary."""
    return CONFIG
