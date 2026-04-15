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
        assert "routing" in config

    def test_kafka_has_subsections(self):
        from config.config import get_config
        kafka = get_config()["kafka"]
        assert "bootstrapServers" in kafka
        assert "consumer" in kafka
        assert "producer" in kafka
        assert "security" in kafka

    def test_routing_has_default_entry(self):
        from config.config import get_config
        routing = get_config()["routing"]
        assert "decision-service" in routing
        assert routing["decision-service"] == "secgov.decision.audit.events"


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
        assert config["kafka"]["consumer"]["topic"] == "secgov.audit.events"

    def test_default_consumer_group_id(self, monkeypatch):
        monkeypatch.delenv("KAFKA_CONSUMER_GROUP_ID", raising=False)
        config = self._reload_config()
        assert config["kafka"]["consumer"]["groupId"] == "domain-event-router-group"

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

    def test_default_producer_acks(self, monkeypatch):
        monkeypatch.delenv("KAFKA_PRODUCER_ACKS", raising=False)
        config = self._reload_config()
        assert config["kafka"]["producer"]["acks"] == "all"

    def test_default_producer_idempotence(self, monkeypatch):
        monkeypatch.delenv("KAFKA_PRODUCER_ENABLE_IDEMPOTENCE", raising=False)
        config = self._reload_config()
        assert config["kafka"]["producer"]["enableIdempotence"] is True

    def test_default_routing_table(self, monkeypatch):
        monkeypatch.delenv("ROUTER_ROUTING_TABLE", raising=False)
        config = self._reload_config()
        assert config["routing"] == {"decision-service": "secgov.decision.audit.events"}


class TestConfigEnvOverrides:
    """Verify that environment variables override defaults."""

    def _reload_config(self):
        import config.config as cfg_mod
        importlib.reload(cfg_mod)
        return cfg_mod.get_config()

    def test_custom_bootstrap_servers(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:19092")
        config = self._reload_config()
        assert config["kafka"]["bootstrapServers"] == "broker:19092"

    def test_custom_consumer_topic(self, monkeypatch):
        monkeypatch.setenv("KAFKA_CONSUMER_TOPIC", "my.custom.topic")
        config = self._reload_config()
        assert config["kafka"]["consumer"]["topic"] == "my.custom.topic"

    def test_custom_consumer_group_id(self, monkeypatch):
        monkeypatch.setenv("KAFKA_CONSUMER_GROUP_ID", "my-group")
        config = self._reload_config()
        assert config["kafka"]["consumer"]["groupId"] == "my-group"

    def test_enable_auto_commit_true(self, monkeypatch):
        monkeypatch.setenv("KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", "true")
        config = self._reload_config()
        assert config["kafka"]["consumer"]["enableAutoCommit"] is True

    def test_enable_auto_commit_TRUE_case_insensitive(self, monkeypatch):
        monkeypatch.setenv("KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", "TRUE")
        config = self._reload_config()
        assert config["kafka"]["consumer"]["enableAutoCommit"] is True

    def test_enable_auto_commit_false(self, monkeypatch):
        monkeypatch.setenv("KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", "no")
        config = self._reload_config()
        assert config["kafka"]["consumer"]["enableAutoCommit"] is False

    def test_custom_security_protocol(self, monkeypatch):
        monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
        config = self._reload_config()
        assert config["kafka"]["security"]["protocol"] == "SASL_SSL"

    def test_custom_sasl_credentials(self, monkeypatch):
        monkeypatch.setenv("KAFKA_SASL_USERNAME", "myuser")
        monkeypatch.setenv("KAFKA_SASL_PASSWORD", "mypass")
        config = self._reload_config()
        assert config["kafka"]["security"]["saslUsername"] == "myuser"
        assert config["kafka"]["security"]["saslPassword"] == "mypass"

    def test_custom_log_level(self, monkeypatch):
        monkeypatch.setenv("LOG_LEVEL", "DEBUG")
        config = self._reload_config()
        assert config["logLevel"] == "DEBUG"

    def test_custom_routing_table(self, monkeypatch):
        monkeypatch.setenv(
            "ROUTER_ROUTING_TABLE",
            '{"decision-service": "topic-a", "compliance-service": "topic-b"}'
        )
        config = self._reload_config()
        assert config["routing"] == {"decision-service": "topic-a", "compliance-service": "topic-b"}

    def test_numeric_consumer_settings(self, monkeypatch):
        monkeypatch.setenv("KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS", "600000")
        monkeypatch.setenv("KAFKA_CONSUMER_SESSION_TIMEOUT_MS", "90000")
        monkeypatch.setenv("KAFKA_CONSUMER_HEARTBEAT_INTERVAL_MS", "6000")
        monkeypatch.setenv("KAFKA_CONSUMER_POLL_TIMEOUT_SECONDS", "2.0")
        config = self._reload_config()
        c = config["kafka"]["consumer"]
        assert c["maxPollIntervalMs"] == 600000
        assert c["sessionTimeoutMs"] == 90000
        assert c["heartbeatIntervalMs"] == 6000
        assert c["pollTimeoutSeconds"] == 2.0

    def test_numeric_producer_settings(self, monkeypatch):
        monkeypatch.setenv("KAFKA_PRODUCER_RETRIES", "5")
        monkeypatch.setenv("KAFKA_PRODUCER_RETRY_BACKOFF_MS", "200")
        monkeypatch.setenv("KAFKA_PRODUCER_LINGER_MS", "10")
        monkeypatch.setenv("KAFKA_PRODUCER_BATCH_SIZE", "32768")
        monkeypatch.setenv("KAFKA_PRODUCER_FLUSH_TIMEOUT_SECONDS", "15.0")
        config = self._reload_config()
        p = config["kafka"]["producer"]
        assert p["retries"] == 5
        assert p["retryBackoffMs"] == 200
        assert p["lingerMs"] == 10
        assert p["batchSize"] == 32768
        assert p["flushTimeoutSeconds"] == 15.0
