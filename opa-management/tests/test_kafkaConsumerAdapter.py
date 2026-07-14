"""
Tests for data.kafkaConsumerAdapter — generic Kafka consumer adapter
(multi-topic variant).

Target coverage: >= 80 %

IMPORTANT — poll-loop safety
    Every test that calls adapter.start() MUST use _one_shot_poll (or an
    equivalent closure that sets adapter._running = False) so the loop exits
    deterministically.  Never pass a plain MagicMock(return_value=None) to
    adapter._consumer.poll — start() resets _running to True and an
    always-None poll will spin forever.
"""
import json
import signal
import threading
from unittest.mock import MagicMock, patch

import pytest
from confluent_kafka import KafkaError, KafkaException

from data.kafkaConsumerAdapter import KafkaConsumerAdapter, KafkaConsumerError


# ── Helpers ──────────────────────────────────────────────────────────────────

def _make_mock_message(value_dict=None, error=None, partition=0, offset=0):
    msg = MagicMock()
    msg.error.return_value = error
    if value_dict is not None:
        msg.value.return_value = json.dumps(value_dict).encode("utf-8")
    else:
        msg.value.return_value = None
    msg.partition.return_value = partition
    msg.offset.return_value = offset
    return msg


def _make_adapter(kafka_cfg=None, handler=None):
    if handler is None:
        handler = MagicMock()
    if kafka_cfg is None:
        kafka_cfg = {
            "bootstrapServers": "127.0.0.1:9092",
            "consumer": {
                "topics": ["opa_create", "opa_update", "opa_delete"],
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


def _one_shot_poll(adapter, messages):
    """
    Return a poll callable that yields each item in *messages* once, then sets
    adapter._running = False and returns None, ending the loop cleanly.
    """
    it = iter(messages)

    def _poll(timeout):
        try:
            return next(it)
        except StopIteration:
            adapter._running = False
            return None

    return _poll


# ═══════════════════════════════════════════════════════════════════════════
# Construction & configuration
# ═══════════════════════════════════════════════════════════════════════════

class TestKafkaConsumerAdapterInit:
    def test_constructor_with_multi_topic_config(self):
        adapter, _ = _make_adapter()
        assert adapter._topics == ["opa_create", "opa_update", "opa_delete"]
        assert adapter._consumer_group == "test-group"
        assert adapter._auto_commit is False

    def test_constructor_with_single_topic_fallback(self):
        cfg = {
            "bootstrapServers": "127.0.0.1:9092",
            "consumer": {
                "topic": "opa_create",
                "groupId": "grp",
                "autoOffsetReset": "earliest",
                "enableAutoCommit": False,
            },
            "security": {"protocol": "PLAINTEXT"},
        }
        adapter, _ = _make_adapter(kafka_cfg=cfg)
        assert adapter._topics == ["opa_create"]

    def test_constructor_stores_custom_poll_timeout(self):
        cfg = {
            "bootstrapServers": "127.0.0.1:9092",
            "consumer": {"topics": ["t1"], "groupId": "grp", "pollTimeoutSeconds": 2.5},
        }
        adapter, _ = _make_adapter(kafka_cfg=cfg)
        assert adapter._poll_timeout == 2.5

    def test_constructor_auto_commit_true(self):
        cfg = {
            "bootstrapServers": "127.0.0.1:9092",
            "consumer": {"topics": ["t1"], "groupId": "grp", "enableAutoCommit": True},
        }
        adapter, _ = _make_adapter(kafka_cfg=cfg)
        assert adapter._auto_commit is True


# ═══════════════════════════════════════════════════════════════════════════
# _resolve_topics
# ═══════════════════════════════════════════════════════════════════════════

class TestResolveTopics:
    def test_list_of_topics(self):
        assert KafkaConsumerAdapter._resolve_topics(
            {"consumer": {"topics": ["t1", "t2"]}}
        ) == ["t1", "t2"]

    def test_single_string_passed_as_topics_value(self):
        # topics key holds a plain string instead of a list
        assert KafkaConsumerAdapter._resolve_topics(
            {"consumer": {"topics": "only_one"}}
        ) == ["only_one"]

    def test_single_topic_key_fallback(self):
        assert KafkaConsumerAdapter._resolve_topics(
            {"consumer": {"topic": "single_topic"}}
        ) == ["single_topic"]

    def test_default_topic_when_no_consumer_section(self):
        assert KafkaConsumerAdapter._resolve_topics({}) == ["opa_create"]

    def test_empty_strings_filtered_from_list(self):
        assert KafkaConsumerAdapter._resolve_topics(
            {"consumer": {"topics": ["t1", "", "t2"]}}
        ) == ["t1", "t2"]


# ═══════════════════════════════════════════════════════════════════════════
# _load_config
# ═══════════════════════════════════════════════════════════════════════════

class TestLoadConfig:
    def test_returns_override_dict_unchanged(self):
        cfg = {"bootstrapServers": "override:9092"}
        assert KafkaConsumerAdapter._load_config(cfg) is cfg

    def test_falls_back_to_defaults_on_import_error(self):
        with patch.dict("sys.modules", {"config": None, "config.config": None}):
            result = KafkaConsumerAdapter._load_config(None)
        assert result["bootstrapServers"] == "127.0.0.1:9092"
        assert "opa_create" in result["consumer"]["topics"]
        assert result["consumer"]["enableAutoCommit"] is False


# ═══════════════════════════════════════════════════════════════════════════
# _build_consumer_config
# ═══════════════════════════════════════════════════════════════════════════

class TestBuildConsumerConfig:
    @staticmethod
    def _build(security=None, consumer=None, bootstrap="broker:9092"):
        cfg = {
            "bootstrapServers": bootstrap,
            "consumer": consumer or {},
            "security": security or {},
        }
        return KafkaConsumerAdapter._build_consumer_config(cfg)

    def test_plaintext_has_no_sasl_keys(self):
        conf = self._build(security={"protocol": "PLAINTEXT"})
        assert conf["security.protocol"] == "PLAINTEXT"
        assert "sasl.mechanism" not in conf
        assert "sasl.username" not in conf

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
            "sslKeyPassword": "keypass",
        })
        assert conf["security.protocol"] == "SASL_SSL"
        assert conf["sasl.mechanism"] == "SCRAM-SHA-256"
        assert conf["ssl.ca.location"] == "/ca.pem"
        assert conf["ssl.certificate.location"] == "/cert.pem"
        assert conf["ssl.key.location"] == "/key.pem"
        assert conf["ssl.key.password"] == "keypass"

    def test_ssl_only_protocol(self):
        conf = self._build(security={"protocol": "SSL", "sslCaLocation": "/ca.pem"})
        assert conf["security.protocol"] == "SSL"
        assert conf["ssl.ca.location"] == "/ca.pem"
        assert "sasl.mechanism" not in conf

    def test_defaults_when_config_is_empty(self):
        conf = KafkaConsumerAdapter._build_consumer_config({})
        assert conf["group.id"] == "opa-management-consumer-group"
        assert conf["bootstrap.servers"] == "127.0.0.1:9092"
        assert conf["auto.offset.reset"] == "earliest"

    def test_custom_tuning_params_are_applied(self):
        conf = self._build(consumer={
            "groupId": "my-group",
            "autoOffsetReset": "latest",
            "enableAutoCommit": True,
            "maxPollIntervalMs": 60000,
            "sessionTimeoutMs": 10000,
            "heartbeatIntervalMs": 1000,
        })
        assert conf["group.id"] == "my-group"
        assert conf["auto.offset.reset"] == "latest"
        assert conf["enable.auto.commit"] is True
        assert conf["max.poll.interval.ms"] == 60000
        assert conf["session.timeout.ms"] == 10000
        assert conf["heartbeat.interval.ms"] == 1000

    def test_sasl_without_credentials_omits_username_password(self):
        conf = self._build(security={"protocol": "SASL_PLAINTEXT"})
        assert "sasl.username" not in conf
        assert "sasl.password" not in conf

    def test_ssl_without_cert_paths_omits_location_keys(self):
        conf = self._build(security={"protocol": "SSL"})
        assert "ssl.ca.location" not in conf
        assert "ssl.certificate.location" not in conf
        assert "ssl.key.location" not in conf


# ═══════════════════════════════════════════════════════════════════════════
# Poll loop behaviour
# ═══════════════════════════════════════════════════════════════════════════

class TestKafkaConsumerAdapterPollLoop:
    def test_subscribes_to_all_configured_topics(self):
        adapter, _ = _make_adapter()
        adapter._consumer.subscribe = MagicMock()
        adapter._consumer.poll = _one_shot_poll(adapter, [])
        adapter.start()
        adapter._consumer.subscribe.assert_called_once_with(
            ["opa_create", "opa_update", "opa_delete"]
        )

    def test_handler_called_with_deserialized_payload(self):
        handler = MagicMock()
        adapter, _ = _make_adapter(handler=handler)
        payload = {"signal_type": "opa_create", "data": {"filepath": "f.json"}}
        msg = _make_mock_message(value_dict=payload)
        adapter._consumer.poll = _one_shot_poll(adapter, [msg])
        adapter._consumer.commit = MagicMock()
        adapter.start()
        handler.assert_called_once_with(payload)

    def test_offset_committed_after_successful_handler(self):
        adapter, handler = _make_adapter()
        msg = _make_mock_message(value_dict={"signal_type": "opa_delete", "data": {}})
        adapter._consumer.poll = _one_shot_poll(adapter, [msg])
        adapter._consumer.commit = MagicMock()
        adapter.start()
        adapter._consumer.commit.assert_called_once_with(message=msg, asynchronous=False)

    def test_commit_skipped_when_auto_commit_enabled(self):
        cfg = {
            "bootstrapServers": "127.0.0.1:9092",
            "consumer": {"topics": ["t1"], "groupId": "grp", "enableAutoCommit": True},
        }
        adapter, _ = _make_adapter(kafka_cfg=cfg)
        msg = _make_mock_message(value_dict={"k": "v"})
        adapter._consumer.poll = _one_shot_poll(adapter, [msg])
        adapter._consumer.commit = MagicMock()
        adapter.start()
        adapter._consumer.commit.assert_not_called()

    def test_handler_exception_skips_commit_and_loop_continues(self):
        handler = MagicMock(side_effect=ValueError("bad message"))
        adapter, _ = _make_adapter(handler=handler)
        msg = _make_mock_message(value_dict={"signal_type": "opa_create", "data": {}})
        adapter._consumer.poll = _one_shot_poll(adapter, [msg])
        adapter._consumer.commit = MagicMock()
        adapter.start()
        adapter._consumer.commit.assert_not_called()

    def test_none_poll_result_is_skipped(self):
        handler = MagicMock()
        adapter, _ = _make_adapter(handler=handler)
        # _one_shot_poll with [None] yields None once then stops the loop
        adapter._consumer.poll = _one_shot_poll(adapter, [None])
        adapter._consumer.commit = MagicMock()
        adapter.start()
        handler.assert_not_called()
        adapter._consumer.commit.assert_not_called()

    def test_message_with_consumer_error_is_skipped(self):
        handler = MagicMock()
        adapter, _ = _make_adapter(handler=handler)
        mock_error = MagicMock()  # truthy — triggers _handle_consumer_error branch
        msg = _make_mock_message(error=mock_error)
        adapter._consumer.poll = _one_shot_poll(adapter, [msg])
        adapter._consumer.commit = MagicMock()
        adapter.start()
        handler.assert_not_called()

    def test_none_deserialized_value_skips_handler(self):
        handler = MagicMock()
        adapter, _ = _make_adapter(handler=handler)
        msg = MagicMock()
        msg.error.return_value = None
        msg.value.return_value = None  # _deserialize returns None
        adapter._consumer.poll = _one_shot_poll(adapter, [msg])
        adapter._consumer.commit = MagicMock()
        adapter.start()
        handler.assert_not_called()

    def test_kafka_exception_during_poll_sleeps_and_continues(self):
        adapter, handler = _make_adapter()
        call_count = [0]

        def _poll(timeout):
            call_count[0] += 1
            if call_count[0] == 1:
                raise KafkaException("broker gone")
            adapter._running = False
            return None

        adapter._consumer.poll = _poll
        with patch("data.kafkaConsumerAdapter.time") as mock_time:
            adapter.start()
        mock_time.sleep.assert_called_once_with(1.0)
        handler.assert_not_called()

    def test_generic_exception_during_poll_sleeps_and_continues(self):
        adapter, _ = _make_adapter()
        call_count = [0]

        def _poll(timeout):
            call_count[0] += 1
            if call_count[0] == 1:
                raise RuntimeError("unexpected failure")
            adapter._running = False
            return None

        adapter._consumer.poll = _poll
        with patch("data.kafkaConsumerAdapter.time") as mock_time:
            adapter.start()
        mock_time.sleep.assert_called_once_with(1.0)

    def test_multiple_messages_all_processed_in_sequence(self):
        handler = MagicMock()
        adapter, _ = _make_adapter(handler=handler)
        payloads = [
            {"signal_type": "opa_create", "id": 1},
            {"signal_type": "opa_update", "id": 2},
            {"signal_type": "opa_delete", "id": 3},
        ]
        msgs = [_make_mock_message(value_dict=p) for p in payloads]
        adapter._consumer.poll = _one_shot_poll(adapter, msgs)
        adapter._consumer.commit = MagicMock()
        adapter.start()
        assert handler.call_count == 3
        for p in payloads:
            handler.assert_any_call(p)


# ═══════════════════════════════════════════════════════════════════════════
# Graceful shutdown
# ═══════════════════════════════════════════════════════════════════════════

class TestClose:
    def test_close_sets_running_false_and_nulls_consumer(self):
        adapter, _ = _make_adapter()
        adapter.close()
        assert adapter._consumer is None
        assert adapter._running is False

    def test_close_is_idempotent(self):
        adapter, _ = _make_adapter()
        adapter.close()
        adapter.close()  # second call must not raise
        assert adapter._consumer is None

    def test_close_logs_error_when_consumer_close_raises(self):
        adapter, _ = _make_adapter()
        adapter._consumer.close = MagicMock(side_effect=Exception("close failed"))
        adapter.close()  # exception is caught; _consumer still nulled via finally
        assert adapter._consumer is None


# ═══════════════════════════════════════════════════════════════════════════
# Deserialization
# ═══════════════════════════════════════════════════════════════════════════

class TestDeserialize:
    def test_valid_json_returns_dict(self):
        msg = _make_mock_message(value_dict={"k": "v"})
        assert KafkaConsumerAdapter._deserialize(msg) == {"k": "v"}

    def test_none_value_returns_none(self):
        msg = MagicMock()
        msg.value.return_value = None
        assert KafkaConsumerAdapter._deserialize(msg) is None

    def test_invalid_json_returns_none(self):
        msg = MagicMock()
        msg.value.return_value = b"not-json"
        msg.partition.return_value = 0
        msg.offset.return_value = 0
        assert KafkaConsumerAdapter._deserialize(msg) is None

    def test_invalid_utf8_returns_none(self):
        msg = MagicMock()
        msg.value.return_value = b"\x80\x81\x82"  # not valid UTF-8
        msg.partition.return_value = 0
        msg.offset.return_value = 0
        assert KafkaConsumerAdapter._deserialize(msg) is None

    def test_nested_json_structure_is_preserved(self):
        data = {"outer": {"inner": [1, 2, 3]}, "flag": True}
        msg = _make_mock_message(value_dict=data)
        assert KafkaConsumerAdapter._deserialize(msg) == data


# ═══════════════════════════════════════════════════════════════════════════
# Consumer error handling
# ═══════════════════════════════════════════════════════════════════════════

class TestHandleConsumerError:
    def test_partition_eof_logged_at_debug_level(self):
        error = MagicMock()
        error.code.return_value = KafkaError._PARTITION_EOF
        with patch("data.kafkaConsumerAdapter.logger") as mock_logger:
            KafkaConsumerAdapter._handle_consumer_error(error)
        mock_logger.debug.assert_called_once()
        mock_logger.error.assert_not_called()

    def test_non_eof_error_logged_at_error_level(self):
        error = MagicMock()
        # default MagicMock return value from code() != KafkaError._PARTITION_EOF
        with patch("data.kafkaConsumerAdapter.logger") as mock_logger:
            KafkaConsumerAdapter._handle_consumer_error(error)
        mock_logger.error.assert_called_once()
        mock_logger.debug.assert_not_called()


# ═══════════════════════════════════════════════════════════════════════════
# Signal handler registration
# ═══════════════════════════════════════════════════════════════════════════

class TestRegisterSignalHandlers:
    def test_handlers_registered_when_called_from_main_thread(self):
        adapter, _ = _make_adapter()
        registered = {}

        def _fake_signal(sig, handler):
            registered[sig] = handler

        with patch("signal.signal", _fake_signal):
            adapter._register_signal_handlers()

        assert signal.SIGINT in registered
        assert signal.SIGTERM in registered

    def test_handlers_not_registered_from_non_main_thread(self):
        adapter, _ = _make_adapter()
        registered = []

        def _run():
            def _fake_signal(sig, handler):
                registered.append(sig)
            with patch("signal.signal", _fake_signal):
                adapter._register_signal_handlers()

        t = threading.Thread(target=_run)
        t.start()
        t.join()

        assert registered == []

    def test_signal_handler_sets_running_to_false(self):
        adapter, _ = _make_adapter()
        adapter._running = True
        registered = {}

        def _fake_signal(sig, handler):
            registered[sig] = handler

        with patch("signal.signal", _fake_signal):
            adapter._register_signal_handlers()

        registered[signal.SIGINT](signal.SIGINT, None)
        assert adapter._running is False
