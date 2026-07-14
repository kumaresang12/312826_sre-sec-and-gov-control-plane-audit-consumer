"""
Tests for data.kafkaProducerAdapter — synchronous Kafka producer adapter.

Target coverage: >= 80 %
"""
from __future__ import annotations

from unittest.mock import MagicMock, call, patch

import pytest

from data.kafkaProducerAdapter import KafkaProducerAdapter, KafkaProducerError


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_adapter(kafka_cfg=None):
    """Construct a KafkaProducerAdapter with ConfluentProducer mocked out."""
    if kafka_cfg is None:
        kafka_cfg = {"bootstrapServers": "127.0.0.1:9092"}
    with patch("data.kafkaProducerAdapter.ConfluentProducer") as mock_cls:
        mock_producer = MagicMock()
        mock_cls.return_value = mock_producer
        adapter = KafkaProducerAdapter(config_override=kafka_cfg)
    # adapter._producer now holds mock_producer
    return adapter, mock_producer


def _delivery_error_produce(mock_err):
    """Return a side-effect for produce() that immediately invokes the callback with *mock_err*."""
    def _produce(**kwargs):
        kwargs["callback"](mock_err, MagicMock())
    return _produce


def _delivery_ok_produce():
    """Return a side-effect for produce() that immediately invokes the callback with no error."""
    def _produce(**kwargs):
        kwargs["callback"](None, MagicMock())
    return _produce


# ═══════════════════════════════════════════════════════════════════════════
# Construction
# ═══════════════════════════════════════════════════════════════════════════

class TestKafkaProducerAdapterInit:
    def test_flush_timeout_default(self):
        adapter, _ = _make_adapter()
        assert adapter._flush_timeout == 10.0

    def test_flush_timeout_from_config(self):
        cfg = {"bootstrapServers": "b:9092", "producer": {"flushTimeoutSeconds": 30}}
        adapter, _ = _make_adapter(kafka_cfg=cfg)
        assert adapter._flush_timeout == 30.0

    def test_producer_instance_is_set(self):
        adapter, mock_producer = _make_adapter()
        assert adapter._producer is mock_producer


# ═══════════════════════════════════════════════════════════════════════════
# send_message
# ═══════════════════════════════════════════════════════════════════════════

class TestSendMessage:
    def test_raises_when_producer_is_closed(self):
        adapter, _ = _make_adapter()
        adapter._producer = None
        with pytest.raises(KafkaProducerError, match="closed"):
            adapter.send_message("topic", {"k": "v"})

    def test_produces_and_flushes_successfully(self):
        adapter, mock_producer = _make_adapter()
        mock_producer.produce.side_effect = _delivery_ok_produce()
        mock_producer.flush.return_value = 0

        adapter.send_message("my-topic", {"event": "create"})

        mock_producer.produce.assert_called_once()
        mock_producer.flush.assert_called_once_with(timeout=10.0)

    def test_string_key_is_encoded_to_bytes(self):
        adapter, mock_producer = _make_adapter()
        mock_producer.produce.side_effect = _delivery_ok_produce()
        mock_producer.flush.return_value = 0

        adapter.send_message("my-topic", {"k": "v"}, key="partition-key")

        _, kwargs = mock_producer.produce.call_args
        assert kwargs["key"] == b"partition-key"

    def test_none_key_passed_through_unchanged(self):
        adapter, mock_producer = _make_adapter()
        mock_producer.produce.side_effect = _delivery_ok_produce()
        mock_producer.flush.return_value = 0

        adapter.send_message("my-topic", {"k": "v"}, key=None)

        _, kwargs = mock_producer.produce.call_args
        assert kwargs["key"] is None

    def test_delivery_callback_error_raises_kafka_producer_error(self):
        adapter, mock_producer = _make_adapter()
        mock_err = MagicMock()
        mock_producer.produce.side_effect = _delivery_error_produce(mock_err)
        mock_producer.flush.return_value = 0

        with pytest.raises(KafkaProducerError, match="Delivery failed"):
            adapter.send_message("my-topic", {"k": "v"})

    def test_flush_timeout_raises_kafka_producer_error(self):
        adapter, mock_producer = _make_adapter()
        mock_producer.produce.side_effect = _delivery_ok_produce()
        mock_producer.flush.return_value = 3  # 3 messages undelivered

        with pytest.raises(KafkaProducerError, match="Flush timed out"):
            adapter.send_message("my-topic", {"k": "v"})

    def test_unexpected_exception_wrapped_in_kafka_producer_error(self):
        adapter, mock_producer = _make_adapter()
        mock_producer.produce.side_effect = RuntimeError("network gone")

        with pytest.raises(KafkaProducerError, match="Failed to produce message"):
            adapter.send_message("my-topic", {"k": "v"})

    def test_message_value_is_json_serialized(self):
        adapter, mock_producer = _make_adapter()
        mock_producer.produce.side_effect = _delivery_ok_produce()
        mock_producer.flush.return_value = 0
        payload = {"event_type": "create", "id": 42}

        adapter.send_message("t", payload)

        import json
        _, kwargs = mock_producer.produce.call_args
        assert json.loads(kwargs["value"].decode("utf-8")) == payload

    def test_non_serializable_values_use_str_fallback(self):
        """default=str in json.dumps should handle non-serializable types."""
        adapter, mock_producer = _make_adapter()
        mock_producer.produce.side_effect = _delivery_ok_produce()
        mock_producer.flush.return_value = 0
        from datetime import datetime

        # Should not raise even with a datetime object in the payload
        adapter.send_message("t", {"ts": datetime(2026, 1, 1)})


# ═══════════════════════════════════════════════════════════════════════════
# close
# ═══════════════════════════════════════════════════════════════════════════

class TestClose:
    def test_flushes_and_nulls_producer(self):
        adapter, mock_producer = _make_adapter()
        mock_producer.flush.return_value = 0

        adapter.close()

        mock_producer.flush.assert_called_once_with(timeout=10.0)
        assert adapter._producer is None

    def test_logs_warning_when_messages_undelivered_on_close(self):
        adapter, mock_producer = _make_adapter()
        mock_producer.flush.return_value = 2

        with patch("data.kafkaProducerAdapter.logger") as mock_logger:
            adapter.close()

        mock_logger.warning.assert_called_once()
        assert adapter._producer is None

    def test_close_is_idempotent_when_already_none(self):
        adapter, _ = _make_adapter()
        adapter._producer = None
        adapter.close()  # must not raise
        assert adapter._producer is None


# ═══════════════════════════════════════════════════════════════════════════
# _load_config
# ═══════════════════════════════════════════════════════════════════════════

class TestLoadConfig:
    def test_returns_override_unchanged(self):
        cfg = {"bootstrapServers": "custom:9092"}
        assert KafkaProducerAdapter._load_config(cfg) is cfg

    def test_falls_back_to_defaults_on_import_error(self):
        with patch.dict("sys.modules", {"config": None, "config.config": None}):
            result = KafkaProducerAdapter._load_config(None)
        assert result["bootstrapServers"] == "127.0.0.1:9092"


# ═══════════════════════════════════════════════════════════════════════════
# _build_producer_config
# ═══════════════════════════════════════════════════════════════════════════

class TestBuildProducerConfig:
    @staticmethod
    def _build(security=None, producer=None, bootstrap="broker:9092"):
        cfg = {
            "bootstrapServers": bootstrap,
            "producer": producer or {},
            "security": security or {},
        }
        return KafkaProducerAdapter._build_producer_config(cfg)

    def test_bootstrap_servers_set(self):
        conf = self._build(bootstrap="b1:9092,b2:9092")
        assert conf["bootstrap.servers"] == "b1:9092,b2:9092"

    def test_plaintext_has_no_sasl_keys(self):
        conf = self._build(security={"protocol": "PLAINTEXT"})
        assert conf["security.protocol"] == "PLAINTEXT"
        assert "sasl.mechanism" not in conf

    def test_sasl_plaintext_sets_credentials(self):
        conf = self._build(security={
            "protocol": "SASL_PLAINTEXT",
            "saslMechanism": "PLAIN",
            "saslUsername": "user",
            "saslPassword": "pass",
        })
        assert conf["security.protocol"] == "SASL_PLAINTEXT"
        assert conf["sasl.mechanism"] == "PLAIN"
        assert conf["sasl.username"] == "user"
        assert conf["sasl.password"] == "pass"

    def test_sasl_ssl_sets_both_sasl_and_ssl(self):
        conf = self._build(security={
            "protocol": "SASL_SSL",
            "saslMechanism": "SCRAM-SHA-256",
            "saslUsername": "u",
            "saslPassword": "p",
            "sslCaLocation": "/ca.pem",
            "sslCertificateLocation": "/cert.pem",
            "sslKeyLocation": "/key.pem",
            "sslKeyPassword": "kp",
        })
        assert conf["ssl.ca.location"] == "/ca.pem"
        assert conf["ssl.key.password"] == "kp"

    def test_ssl_only_protocol(self):
        conf = self._build(security={"protocol": "SSL", "sslCaLocation": "/ca.pem"})
        assert conf["security.protocol"] == "SSL"
        assert conf["ssl.ca.location"] == "/ca.pem"
        assert "sasl.mechanism" not in conf

    def test_optional_producer_params_applied(self):
        conf = self._build(producer={
            "enableIdempotence": True,
            "acks": "all",
            "retries": 5,
            "lingerMs": 10,
            "batchSize": 16384,
            "compressionType": "lz4",
        })
        assert conf["enable.idempotence"] is True
        assert conf["acks"] == "all"
        assert conf["retries"] == 5
        assert conf["linger.ms"] == 10
        assert conf["batch.size"] == 16384
        assert conf["compression.type"] == "lz4"

    def test_optional_producer_params_absent_when_not_configured(self):
        conf = self._build()
        for key in ("enable.idempotence", "acks", "retries", "linger.ms",
                    "batch.size", "compression.type"):
            assert key not in conf

    def test_sasl_without_credentials_omits_username_password(self):
        conf = self._build(security={"protocol": "SASL_PLAINTEXT"})
        assert "sasl.username" not in conf
        assert "sasl.password" not in conf

    def test_ssl_without_certs_omits_location_keys(self):
        conf = self._build(security={"protocol": "SSL"})
        assert "ssl.ca.location" not in conf
        assert "ssl.key.location" not in conf
