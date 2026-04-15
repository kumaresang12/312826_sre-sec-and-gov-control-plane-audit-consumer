"""
Tests for data.kafkaConsumerAdapter — generic Kafka consumer adapter.
"""
import json
from unittest.mock import MagicMock, patch, PropertyMock

import pytest
from confluent_kafka import KafkaError, KafkaException

from data.kafkaConsumerAdapter import KafkaConsumerAdapter, KafkaConsumerError


# ── Helpers ──────────────────────────────────────────────────────────────────

def _make_mock_message(value_dict=None, error=None, partition=0, offset=0):
    """Build a mock Kafka message."""
    msg = MagicMock()
    if error is not None:
        msg.error.return_value = error
    else:
        msg.error.return_value = None

    if value_dict is not None:
        msg.value.return_value = json.dumps(value_dict).encode("utf-8")
    else:
        msg.value.return_value = None

    msg.partition.return_value = partition
    msg.offset.return_value = offset
    return msg


def _make_adapter(kafka_cfg=None, handler=None):
    """Create a KafkaConsumerAdapter with the ConfluentConsumer mocked."""
    if handler is None:
        handler = MagicMock()
    if kafka_cfg is None:
        kafka_cfg = {
            "bootstrapServers": "127.0.0.1:9092",
            "consumer": {
                "topic": "test-topic",
                "groupId": "test-group",
                "autoOffsetReset": "earliest",
                "enableAutoCommit": False,
                "pollTimeoutSeconds": 0.01,
            },
            "security": {"protocol": "PLAINTEXT"},
        }

    with patch("data.kafkaConsumerAdapter.ConfluentConsumer"):
        adapter = KafkaConsumerAdapter(
            service_handler=handler,
            config_override=kafka_cfg,
        )
    return adapter, handler


# ═══════════════════════════════════════════════════════════════════════════
# Construction & configuration
# ═══════════════════════════════════════════════════════════════════════════

class TestKafkaConsumerAdapterInit:
    """Constructor and _load_config / _build_consumer_config tests."""

    def test_constructor_with_config_override(self):
        adapter, _ = _make_adapter()
        assert adapter._topic == "test-topic"
        assert adapter._consumer_group == "test-group"
        assert adapter._auto_commit is False

    def test_constructor_uses_app_config_when_no_override(self):
        mock_config = {
            "kafka": {
                "bootstrapServers": "app-broker:9092",
                "consumer": {
                    "topic": "app-topic",
                    "groupId": "app-group",
                    "autoOffsetReset": "latest",
                    "enableAutoCommit": False,
                },
                "security": {"protocol": "PLAINTEXT"},
            }
        }
        with patch("data.kafkaConsumerAdapter.ConfluentConsumer"):
            with patch(
                "data.kafkaConsumerAdapter.KafkaConsumerAdapter._load_config",
                return_value=mock_config["kafka"],
            ):
                adapter = KafkaConsumerAdapter(service_handler=MagicMock())
        assert adapter._topic == "app-topic"

    def test_load_config_returns_override_when_provided(self):
        cfg = {"bootstrapServers": "override:9092", "consumer": {"topic": "t"}}
        result = KafkaConsumerAdapter._load_config(cfg)
        assert result is cfg

    def test_load_config_falls_back_to_defaults_on_import_error(self):
        with patch.dict("sys.modules", {"app": None, "app.config": None}):
            result = KafkaConsumerAdapter._load_config(None)
        assert result["bootstrapServers"] == "127.0.0.1:9092"
        assert result["consumer"]["topic"] == "secgov.decision.audit.events"

    def test_topic_defaults_when_not_in_config(self):
        cfg = {
            "bootstrapServers": "b:9092",
            "consumer": {"groupId": "g"},
            "security": {"protocol": "PLAINTEXT"},
        }
        with patch("data.kafkaConsumerAdapter.ConfluentConsumer"):
            adapter = KafkaConsumerAdapter(
                service_handler=MagicMock(), config_override=cfg
            )
        assert adapter._topic == "secgov.decision.audit.events"


class TestBuildConsumerConfig:
    """Verify _build_consumer_config produces correct confluent-kafka dicts."""

    def test_plaintext_config(self):
        cfg = {
            "bootstrapServers": "broker:9092",
            "consumer": {
                "groupId": "grp",
                "autoOffsetReset": "earliest",
                "enableAutoCommit": False,
                "maxPollIntervalMs": 300000,
                "sessionTimeoutMs": 45000,
                "heartbeatIntervalMs": 3000,
            },
            "security": {"protocol": "PLAINTEXT"},
        }
        result = KafkaConsumerAdapter._build_consumer_config(cfg)
        assert result["bootstrap.servers"] == "broker:9092"
        assert result["group.id"] == "grp"
        assert result["security.protocol"] == "PLAINTEXT"
        assert "sasl.mechanism" not in result
        assert "ssl.ca.location" not in result

    def test_sasl_plaintext_config(self):
        cfg = {
            "bootstrapServers": "broker:9092",
            "consumer": {"groupId": "grp"},
            "security": {
                "protocol": "SASL_PLAINTEXT",
                "saslMechanism": "PLAIN",
                "saslUsername": "admin",
                "saslPassword": "admin-secret",
            },
        }
        result = KafkaConsumerAdapter._build_consumer_config(cfg)
        assert result["security.protocol"] == "SASL_PLAINTEXT"
        assert result["sasl.mechanism"] == "PLAIN"
        assert result["sasl.username"] == "admin"
        assert result["sasl.password"] == "admin-secret"
        assert "ssl.ca.location" not in result

    def test_sasl_ssl_config(self):
        cfg = {
            "bootstrapServers": "broker:9092",
            "consumer": {"groupId": "grp"},
            "security": {
                "protocol": "SASL_SSL",
                "saslMechanism": "PLAIN",
                "saslUsername": "u",
                "saslPassword": "p",
                "sslCaLocation": "/ca.pem",
                "sslCertificateLocation": "/cert.pem",
                "sslKeyLocation": "/key.pem",
                "sslKeyPassword": "keypass",
            },
        }
        result = KafkaConsumerAdapter._build_consumer_config(cfg)
        assert result["security.protocol"] == "SASL_SSL"
        assert result["sasl.mechanism"] == "PLAIN"
        assert result["ssl.ca.location"] == "/ca.pem"
        assert result["ssl.certificate.location"] == "/cert.pem"
        assert result["ssl.key.location"] == "/key.pem"
        assert result["ssl.key.password"] == "keypass"

    def test_ssl_only_config(self):
        cfg = {
            "bootstrapServers": "broker:9092",
            "consumer": {"groupId": "grp"},
            "security": {
                "protocol": "SSL",
                "sslCaLocation": "/ca.pem",
            },
        }
        result = KafkaConsumerAdapter._build_consumer_config(cfg)
        assert result["security.protocol"] == "SSL"
        assert result["ssl.ca.location"] == "/ca.pem"
        assert "sasl.mechanism" not in result

    def test_partial_ssl_only_ca(self):
        cfg = {
            "bootstrapServers": "broker:9092",
            "consumer": {"groupId": "grp"},
            "security": {
                "protocol": "SSL",
                "sslCaLocation": "/ca.pem",
            },
        }
        result = KafkaConsumerAdapter._build_consumer_config(cfg)
        assert "ssl.ca.location" in result
        assert "ssl.certificate.location" not in result
        assert "ssl.key.location" not in result

    def test_sasl_without_credentials_omits_keys(self):
        cfg = {
            "bootstrapServers": "broker:9092",
            "consumer": {"groupId": "grp"},
            "security": {
                "protocol": "SASL_PLAINTEXT",
                "saslMechanism": "PLAIN",
                "saslUsername": "",
                "saslPassword": "",
            },
        }
        result = KafkaConsumerAdapter._build_consumer_config(cfg)
        assert "sasl.username" not in result
        assert "sasl.password" not in result

    def test_defaults_for_missing_consumer_keys(self):
        cfg = {
            "bootstrapServers": "broker:9092",
            "consumer": {},
            "security": {"protocol": "PLAINTEXT"},
        }
        result = KafkaConsumerAdapter._build_consumer_config(cfg)
        assert result["group.id"] == "audit-consumer-group"
        assert result["auto.offset.reset"] == "earliest"
        assert result["enable.auto.commit"] is False


# ═══════════════════════════════════════════════════════════════════════════
# start() — poll loop behaviour
# ═══════════════════════════════════════════════════════════════════════════

class TestKafkaConsumerAdapterStart:
    """Tests for the blocking poll loop inside start()."""

    def test_processes_valid_message_and_commits(self):
        adapter, handler = _make_adapter()
        msg = _make_mock_message({"key": "value"})

        # poll returns one message then stops
        adapter._consumer.poll.side_effect = [msg, None]
        # Stop after second poll
        def stop_on_second_call(*a, **kw):
            adapter._running = False
            return None
        adapter._consumer.poll.side_effect = [msg, stop_on_second_call]

        # Run with a simple side-effect to stop after first message
        call_count = 0
        def handler_and_stop(val):
            nonlocal call_count
            call_count += 1
            adapter._running = False

        adapter._service_handler = handler_and_stop
        adapter.start()

        assert call_count == 1
        adapter._consumer.commit.assert_called_once()

    def test_skips_none_poll_result(self):
        adapter, handler = _make_adapter()
        call_count = 0

        def poll_side_effect(timeout):
            nonlocal call_count
            call_count += 1
            if call_count >= 3:
                adapter._running = False
            return None

        adapter._consumer.poll.side_effect = poll_side_effect
        adapter.start()

        handler.assert_not_called()
        adapter._consumer.commit.assert_not_called()

    def test_handles_partition_eof_error(self):
        adapter, handler = _make_adapter()
        error = MagicMock()
        error.code.return_value = KafkaError._PARTITION_EOF
        msg = _make_mock_message(error=error)

        call_count = 0
        def poll_side_effect(timeout):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return msg
            adapter._running = False
            return None

        adapter._consumer.poll.side_effect = poll_side_effect
        adapter.start()

        handler.assert_not_called()

    def test_handles_non_eof_consumer_error(self):
        adapter, handler = _make_adapter()
        error = MagicMock()
        error.code.return_value = KafkaError._ALL_BROKERS_DOWN
        msg = _make_mock_message(error=error)

        call_count = 0
        def poll_side_effect(timeout):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return msg
            adapter._running = False
            return None

        adapter._consumer.poll.side_effect = poll_side_effect
        adapter.start()

        handler.assert_not_called()

    def test_skips_on_deserialization_failure(self):
        adapter, handler = _make_adapter()
        msg = MagicMock()
        msg.error.return_value = None
        msg.value.return_value = b"not-valid-json{{"
        msg.partition.return_value = 0
        msg.offset.return_value = 0

        call_count = 0
        def poll_side_effect(timeout):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return msg
            adapter._running = False
            return None

        adapter._consumer.poll.side_effect = poll_side_effect
        adapter.start()

        handler.assert_not_called()
        adapter._consumer.commit.assert_not_called()

    def test_skips_when_message_value_is_none(self):
        adapter, handler = _make_adapter()
        msg = _make_mock_message(value_dict=None)
        # value() returns None for tombstone
        msg.value.return_value = None

        call_count = 0
        def poll_side_effect(timeout):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return msg
            adapter._running = False
            return None

        adapter._consumer.poll.side_effect = poll_side_effect
        adapter.start()

        handler.assert_not_called()

    def test_logs_and_skips_on_handler_exception(self):
        adapter, _ = _make_adapter()
        handler = MagicMock(side_effect=ValueError("handler boom"))
        adapter._service_handler = handler
        msg = _make_mock_message({"key": "val"})

        call_count = 0
        def poll_side_effect(timeout):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return msg
            adapter._running = False
            return None

        adapter._consumer.poll.side_effect = poll_side_effect
        adapter.start()

        handler.assert_called_once()
        adapter._consumer.commit.assert_not_called()

    def test_skips_commit_when_auto_commit_enabled(self):
        cfg = {
            "bootstrapServers": "127.0.0.1:9092",
            "consumer": {
                "topic": "test-topic",
                "groupId": "test-group",
                "enableAutoCommit": True,
                "pollTimeoutSeconds": 0.01,
            },
            "security": {"protocol": "PLAINTEXT"},
        }
        adapter, _ = _make_adapter(kafka_cfg=cfg)
        handler = MagicMock(side_effect=lambda v: setattr(adapter, "_running", False))
        adapter._service_handler = handler
        msg = _make_mock_message({"key": "val"})

        adapter._consumer.poll.side_effect = [msg]
        adapter.start()

        handler.assert_called_once()
        adapter._consumer.commit.assert_not_called()

    def test_catches_kafka_exception_in_loop(self):
        adapter, handler = _make_adapter()
        call_count = 0

        def poll_side_effect(timeout):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise KafkaException(KafkaError._ALL_BROKERS_DOWN)
            adapter._running = False
            return None

        adapter._consumer.poll.side_effect = poll_side_effect
        adapter.start()  # Should not raise

        handler.assert_not_called()

    def test_catches_generic_exception_in_loop(self):
        adapter, handler = _make_adapter()
        call_count = 0

        def poll_side_effect(timeout):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise RuntimeError("unexpected")
            adapter._running = False
            return None

        adapter._consumer.poll.side_effect = poll_side_effect
        adapter.start()  # Should not raise

        handler.assert_not_called()


# ═══════════════════════════════════════════════════════════════════════════
# close()
# ═══════════════════════════════════════════════════════════════════════════

class TestKafkaConsumerAdapterClose:
    """Tests for close() — graceful shutdown."""

    def test_close_stops_loop_and_closes_consumer(self):
        adapter, _ = _make_adapter()
        adapter._running = True
        adapter.close()

        assert adapter._running is False
        assert adapter._consumer is None

    def test_close_handles_exception_during_consumer_close(self):
        adapter, _ = _make_adapter()
        adapter._consumer.close.side_effect = RuntimeError("close error")
        adapter.close()

        assert adapter._consumer is None

    def test_close_noop_when_consumer_is_none(self):
        adapter, _ = _make_adapter()
        adapter._consumer = None
        adapter.close()  # Should not raise
        assert adapter._consumer is None


# ═══════════════════════════════════════════════════════════════════════════
# Deserialization
# ═══════════════════════════════════════════════════════════════════════════

class TestDeserialize:
    """Tests for _deserialize static method."""

    def test_valid_json_message(self):
        msg = _make_mock_message({"hello": "world"})
        result = KafkaConsumerAdapter._deserialize(msg)
        assert result == {"hello": "world"}

    def test_none_value_returns_none(self):
        msg = MagicMock()
        msg.value.return_value = None
        result = KafkaConsumerAdapter._deserialize(msg)
        assert result is None

    def test_invalid_json_returns_none(self):
        msg = MagicMock()
        msg.value.return_value = b"not json"
        msg.partition.return_value = 0
        msg.offset.return_value = 0
        result = KafkaConsumerAdapter._deserialize(msg)
        assert result is None

    def test_invalid_utf8_returns_none(self):
        msg = MagicMock()
        msg.value.return_value = b"\xff\xfe"
        msg.partition.return_value = 0
        msg.offset.return_value = 0
        result = KafkaConsumerAdapter._deserialize(msg)
        assert result is None
