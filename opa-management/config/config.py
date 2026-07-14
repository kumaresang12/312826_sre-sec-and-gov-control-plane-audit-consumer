"""
Application configuration using environment variables with defaults.
"""
import os
import logging

logger = logging.getLogger(__name__)

CONFIG = {
    "logLevel": os.getenv("LOG_LEVEL", "INFO"),
    "github": {
        # Choose auth method: 'pat' or 'github_app(default)'
        "authMethod": os.getenv("GITHUB_AUTH_METHOD", "github_app"),
        "apiUrl": os.getenv("GITHUB_API_URL", "https://api.github.com"),
        "owner": os.getenv("GITHUB_OWNER", "Accenture-NEU"),
        "repo": os.getenv("GITHUB_REPO", "312826_OPA_Policies"),
        "targetBranch": os.getenv("GITHUB_TARGET_BRANCH", "dev"),
        # GitHub App auth must be set in the environment; never hardcode it here.
        "appId": os.getenv("GITHUB_APP_ID", ""),
        "appPrivateKeyPath": os.getenv("GITHUB_APP_PRIVATE_KEY_PATH", ""),
        "appPrivateKey": os.getenv("GITHUB_APP_PRIVATE_KEY", ""),
        "appInstallationId": os.getenv("GITHUB_APP_INSTALLATION_ID", ""),
        # GITHUB_PAT (alternative to App auth)
        "pat": os.getenv("GITHUB_PAT", ""),
        # GitHub App JWT lifetime in seconds (must be <= 600 for GitHub).
        "appJwtLifetimeSeconds": os.getenv("GITHUB_APP_JWT_LIFETIME_SECONDS", "540"),
        # Renew token N minutes before GitHub's reported expiry.
        "appTokenRefreshSkewMinutes": os.getenv("GITHUB_APP_TOKEN_REFRESH_SKEW_MINUTES", "5"),
    },
    "kafka": {
        "bootstrapServers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        "consumer": {
            "topics": [
                t.strip()
                for t in os.getenv(
                    "KAFKA_CONSUMER_TOPICS", "opa_create,opa_update,opa_delete"
                ).split(",")
                if t.strip()
            ],
            "groupId": os.getenv("KAFKA_CONSUMER_GROUP_ID", "opa-management-consumer-group"),
            "autoOffsetReset": os.getenv("KAFKA_CONSUMER_AUTO_OFFSET_RESET", "earliest"),
            "enableAutoCommit": os.getenv("KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", "false").lower() == "true",
            "maxPollIntervalMs": int(os.getenv("KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS", "300000")),
            "sessionTimeoutMs": int(os.getenv("KAFKA_CONSUMER_SESSION_TIMEOUT_MS", "45000")),
            "heartbeatIntervalMs": int(os.getenv("KAFKA_CONSUMER_HEARTBEAT_INTERVAL_MS", "3000")),
            "pollTimeoutSeconds": float(os.getenv("KAFKA_CONSUMER_POLL_TIMEOUT_SECONDS", "1.0")),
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
        "auditTopic": os.getenv("KAFKA_AUDIT_TOPIC", "secgov.audit.events"),
    },
}


def get_config() -> dict:
    """Return the application configuration dictionary."""
    return CONFIG
