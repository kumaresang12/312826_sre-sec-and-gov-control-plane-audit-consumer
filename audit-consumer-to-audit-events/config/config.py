"""
Application configuration using environment variables with defaults.
"""
import os
import logging

logger = logging.getLogger(__name__)

CONFIG = {
    "logLevel": os.getenv("LOG_LEVEL", "INFO"),
    "kafka": {
        "bootstrapServers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        "consumer": {
            "topic": os.getenv("KAFKA_CONSUMER_TOPIC", "secgov.audit.events"),
            "groupId": os.getenv("KAFKA_CONSUMER_GROUP_ID", "audit-events-consumer-group"),
            "autoOffsetReset": os.getenv("KAFKA_CONSUMER_AUTO_OFFSET_RESET", "earliest"),
            "enableAutoCommit": os.getenv("KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", "false").lower() == "true",
            "maxPollIntervalMs": int(os.getenv("KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS", "300000")),
            "sessionTimeoutMs": int(os.getenv("KAFKA_CONSUMER_SESSION_TIMEOUT_MS", "45000")),
            "heartbeatIntervalMs": int(os.getenv("KAFKA_CONSUMER_HEARTBEAT_INTERVAL_MS", "3000")),
            "pollTimeoutSeconds": float(os.getenv("KAFKA_CONSUMER_POLL_TIMEOUT_SECONDS", "1.0")),
            "signalTopicCreate": os.getenv("KAFKA_SIGNAL_CREATE", "opa_create"),
            "signalTopicUpdate": os.getenv("KAFKA_SIGNAL_UPDATE", "opa_update"),
        },
        "security": {
            "protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
            "saslMechanism": os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
            "saslUsername": os.getenv("KAFKA_SASL_USERNAME", ""),
            "saslPassword": os.getenv("KAFKA_SASL_PASSWORD", ""),
            "sslCaLocation": os.getenv("KAFKA_SSL_CA_LOCATION", ""),
            "sslCertificateLocation": os.getenv("KAFKA_SSL_CERTIFICATE_LOCATION", ""),
            "sslKeyLocation": os.getenv("KAFKA_SSL_KEY_LOCATION", ""),
            "sslKeyPassword": os.getenv("KAFKA_SSL_KEY_PASSWORD", ""),
        },
    },
    "postgres": {
        "host": os.getenv("POSTGRES_HOST", "127.0.0.1"),
        "port": int(os.getenv("POSTGRES_PORT", "5433")),
        "database": os.getenv("POSTGRES_DB", "audit_events"),
        "user": os.getenv("POSTGRES_USER", "audit"),
        "password": os.getenv("POSTGRES_PASSWORD", "password"),
        "schema": os.getenv("POSTGRES_SCHEMA", "secgov_audit"),
        "minConnections": int(os.getenv("POSTGRES_MIN_CONNECTIONS", "1")),
        "maxConnections": int(os.getenv("POSTGRES_MAX_CONNECTIONS", "5")),
    },
}


def get_config():
    """Return the application configuration dictionary."""
    return CONFIG
