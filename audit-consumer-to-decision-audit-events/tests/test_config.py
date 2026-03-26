"""
Tests for config.config — environment-variable driven configuration.
"""
import importlib
import os

import pytest


class TestGetConfig:
    """Verify that get_config() returns the expected configuration shape."""

    def test_returns_dict(self):
        from config.config import get_config
        config = get_config()
        assert isinstance(config, dict)

    def test_has_top_level_keys(self):
        from config.config import get_config
        config = get_config()
        assert "logLevel" in config
        assert "kafka" in config
        assert "postgres" in config

    def test_kafka_has_subsections(self):
        from config.config import get_config
        kafka = get_config()["kafka"]
        assert "bootstrapServers" in kafka
        assert "consumer" in kafka
        assert "security" in kafka

    def test_postgres_has_required_keys(self):
        from config.config import get_config
        pg = get_config()["postgres"]
        for key in ("host", "port", "database", "user", "password",
                     "schema", "minConnections", "maxConnections"):
            assert key in pg


class TestConfigDefaults:
    """Verify default values when no environment variables are set."""

    def _reload_config(self):
        """Force re-import so env var reads are re-evaluated."""
        import config.config as cfg_mod
        importlib.reload(cfg_mod)
        return cfg_mod.get_config()

    def test_default_log_level(self, monkeypatch):
        monkeypatch.delenv("LOG_LEVEL", raising=False)
        config = self._reload_config()
        assert config["logLevel"] == "INFO"

    def test_default_kafka_bootstrap_servers(self, monkeypatch):
        monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
        config = self._reload_config()
        assert config["kafka"]["bootstrapServers"] == "127.0.0.1:9092"

    def test_default_consumer_topic(self, monkeypatch):
        monkeypatch.delenv("KAFKA_CONSUMER_TOPIC", raising=False)
        config = self._reload_config()
        assert config["kafka"]["consumer"]["topic"] == "secgov.decision.audit.events"

    def test_default_consumer_group_id(self, monkeypatch):
        monkeypatch.delenv("KAFKA_CONSUMER_GROUP_ID", raising=False)
        config = self._reload_config()
        assert config["kafka"]["consumer"]["groupId"] == "decision-audit-consumer-group"

    def test_default_auto_offset_reset(self, monkeypatch):
        monkeypatch.delenv("KAFKA_CONSUMER_AUTO_OFFSET_RESET", raising=False)
        config = self._reload_config()
        assert config["kafka"]["consumer"]["autoOffsetReset"] == "earliest"

    def test_default_enable_auto_commit_is_false(self, monkeypatch):
        monkeypatch.delenv("KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", raising=False)
        config = self._reload_config()
        assert config["kafka"]["consumer"]["enableAutoCommit"] is False

    def test_default_security_protocol(self, monkeypatch):
        monkeypatch.delenv("KAFKA_SECURITY_PROTOCOL", raising=False)
        config = self._reload_config()
        assert config["kafka"]["security"]["protocol"] == "PLAINTEXT"

    def test_default_postgres_host(self, monkeypatch):
        monkeypatch.delenv("POSTGRES_HOST", raising=False)
        config = self._reload_config()
        assert config["postgres"]["host"] == "127.0.0.1"

    def test_default_postgres_port(self, monkeypatch):
        monkeypatch.delenv("POSTGRES_PORT", raising=False)
        config = self._reload_config()
        assert config["postgres"]["port"] == 5433

    def test_default_postgres_database(self, monkeypatch):
        monkeypatch.delenv("POSTGRES_DB", raising=False)
        config = self._reload_config()
        assert config["postgres"]["database"] == "audit_events"

    def test_default_postgres_schema(self, monkeypatch):
        monkeypatch.delenv("POSTGRES_SCHEMA", raising=False)
        config = self._reload_config()
        assert config["postgres"]["schema"] == "secgov_audit"


class TestConfigEnvOverrides:
    """Verify that environment variables correctly override defaults."""

    def _reload_config(self):
        import config.config as cfg_mod
        importlib.reload(cfg_mod)
        return cfg_mod.get_config()

    def test_custom_bootstrap_servers(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:19092")
        config = self._reload_config()
        assert config["kafka"]["bootstrapServers"] == "broker:19092"

    def test_custom_consumer_topic(self, monkeypatch):
        monkeypatch.setenv("KAFKA_CONSUMER_TOPIC", "custom-topic")
        config = self._reload_config()
        assert config["kafka"]["consumer"]["topic"] == "custom-topic"

    def test_custom_consumer_group_id(self, monkeypatch):
        monkeypatch.setenv("KAFKA_CONSUMER_GROUP_ID", "custom-group")
        config = self._reload_config()
        assert config["kafka"]["consumer"]["groupId"] == "custom-group"

    def test_enable_auto_commit_true(self, monkeypatch):
        monkeypatch.setenv("KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", "true")
        config = self._reload_config()
        assert config["kafka"]["consumer"]["enableAutoCommit"] is True

    def test_enable_auto_commit_TRUE_case_insensitive(self, monkeypatch):
        monkeypatch.setenv("KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", "TRUE")
        config = self._reload_config()
        assert config["kafka"]["consumer"]["enableAutoCommit"] is True

    def test_enable_auto_commit_false(self, monkeypatch):
        monkeypatch.setenv("KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", "false")
        config = self._reload_config()
        assert config["kafka"]["consumer"]["enableAutoCommit"] is False

    def test_custom_security_protocol(self, monkeypatch):
        monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
        config = self._reload_config()
        assert config["kafka"]["security"]["protocol"] == "SASL_PLAINTEXT"

    def test_custom_sasl_credentials(self, monkeypatch):
        monkeypatch.setenv("KAFKA_SASL_USERNAME", "admin")
        monkeypatch.setenv("KAFKA_SASL_PASSWORD", "secret")
        config = self._reload_config()
        assert config["kafka"]["security"]["saslUsername"] == "admin"
        assert config["kafka"]["security"]["saslPassword"] == "secret"

    def test_custom_postgres_host_and_port(self, monkeypatch):
        monkeypatch.setenv("POSTGRES_HOST", "db.example.com")
        monkeypatch.setenv("POSTGRES_PORT", "5432")
        config = self._reload_config()
        assert config["postgres"]["host"] == "db.example.com"
        assert config["postgres"]["port"] == 5432

    def test_custom_postgres_database(self, monkeypatch):
        monkeypatch.setenv("POSTGRES_DB", "custom_db")
        config = self._reload_config()
        assert config["postgres"]["database"] == "custom_db"

    def test_custom_postgres_schema(self, monkeypatch):
        monkeypatch.setenv("POSTGRES_SCHEMA", "custom_schema")
        config = self._reload_config()
        assert config["postgres"]["schema"] == "custom_schema"

    def test_custom_log_level(self, monkeypatch):
        monkeypatch.setenv("LOG_LEVEL", "DEBUG")
        config = self._reload_config()
        assert config["logLevel"] == "DEBUG"

    def test_numeric_consumer_settings(self, monkeypatch):
        monkeypatch.setenv("KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS", "600000")
        monkeypatch.setenv("KAFKA_CONSUMER_SESSION_TIMEOUT_MS", "30000")
        monkeypatch.setenv("KAFKA_CONSUMER_HEARTBEAT_INTERVAL_MS", "5000")
        monkeypatch.setenv("KAFKA_CONSUMER_POLL_TIMEOUT_SECONDS", "2.5")
        config = self._reload_config()
        assert config["kafka"]["consumer"]["maxPollIntervalMs"] == 600000
        assert config["kafka"]["consumer"]["sessionTimeoutMs"] == 30000
        assert config["kafka"]["consumer"]["heartbeatIntervalMs"] == 5000
        assert config["kafka"]["consumer"]["pollTimeoutSeconds"] == 2.5
