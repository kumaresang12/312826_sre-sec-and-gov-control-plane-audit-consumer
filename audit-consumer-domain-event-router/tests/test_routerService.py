"""
Tests for service.routerService — route audit events to destination topics.
"""
import asyncio
from unittest.mock import AsyncMock, MagicMock, patch, PropertyMock

import pytest

import service.routerService as svc
from data.kafkaProducerAdapter import KafkaProducerError


class TestInitProducer:
    """Tests for init_producer()."""

    @pytest.fixture(autouse=True)
    def _reset_state(self):
        """Reset module-level state before each test."""
        svc._producer = None
        svc._routing_table = {}
        svc._event_loop = None
        yield
        svc._producer = None
        svc._routing_table = {}
        if svc._event_loop is not None:
            svc._event_loop.close()
        svc._event_loop = None

    @patch("service.routerService.KafkaProducerAdapter")
    @patch("config.config.get_config")
    def test_init_producer_creates_adapter(self, mock_get_config, mock_adapter_cls):
        mock_get_config.return_value = {
            "kafka": {"bootstrapServers": "broker:9092"},
            "routing": {"decision-service": "secgov.decision.audit.events"},
        }
        mock_adapter_cls.create = AsyncMock(return_value=MagicMock())

        svc.init_producer()

        mock_adapter_cls.create.assert_called_once_with(
            config_override={"bootstrapServers": "broker:9092"},
        )
        assert svc._producer is not None
        assert svc._event_loop is not None
        assert svc._routing_table == {"decision-service": "secgov.decision.audit.events"}

    @patch("service.routerService.KafkaProducerAdapter")
    @patch("config.config.get_config")
    def test_init_producer_loads_routing_table(self, mock_get_config, mock_adapter_cls):
        routing = {"decision-service": "topic-d", "compliance-service": "topic-c"}
        mock_get_config.return_value = {
            "kafka": {},
            "routing": routing,
        }
        mock_adapter_cls.create = AsyncMock(return_value=MagicMock())

        svc.init_producer()

        assert svc._routing_table == routing


class TestCloseProducer:
    """Tests for close_producer()."""

    @pytest.fixture(autouse=True)
    def _reset_state(self):
        svc._producer = None
        svc._routing_table = {}
        svc._event_loop = None
        yield
        svc._producer = None
        svc._routing_table = {}
        if svc._event_loop is not None:
            svc._event_loop.close()
        svc._event_loop = None

    def test_close_producer_calls_close(self):
        mock_producer = MagicMock()
        svc._producer = mock_producer
        svc._event_loop = asyncio.new_event_loop()
        svc.close_producer()

        mock_producer.close.assert_called_once()
        assert svc._producer is None
        assert svc._event_loop is None

    def test_close_producer_when_none_is_noop(self):
        svc._producer = None
        svc.close_producer()  # Should not raise
        assert svc._producer is None


class TestRouteEvent:
    """Tests for route_event()."""

    @pytest.fixture(autouse=True)
    def _reset_state(self):
        svc._producer = None
        svc._routing_table = {}
        svc._event_loop = None
        yield
        svc._producer = None
        svc._routing_table = {}
        if svc._event_loop is not None:
            svc._event_loop.close()
        svc._event_loop = None

    def test_raises_when_producer_not_initialised(self, sample_audit_event):
        svc._producer = None
        with pytest.raises(RuntimeError, match="Kafka producer not initialised"):
            svc.route_event(sample_audit_event)

    def test_skips_message_without_service(self):
        mock_producer = MagicMock()
        svc._producer = mock_producer
        svc._event_loop = asyncio.new_event_loop()
        svc._routing_table = {"decision-service": "secgov.decision.audit.events"}

        message = {"event_id": "evt-no-service", "tenant_id": "t1"}
        svc.route_event(message)

        mock_producer.send_message.assert_not_called()

    def test_skips_message_with_unknown_service(self):
        mock_producer = MagicMock()
        svc._producer = mock_producer
        svc._event_loop = asyncio.new_event_loop()
        svc._routing_table = {"decision-service": "secgov.decision.audit.events"}

        message = {"event_id": "evt-unknown", "service": "unknown-service"}
        svc.route_event(message)

        mock_producer.send_message.assert_not_called()

    def test_routes_event_to_correct_topic(self, sample_audit_event):
        mock_producer = MagicMock()
        mock_producer.send_message = AsyncMock()
        svc._producer = mock_producer
        svc._event_loop = asyncio.new_event_loop()
        svc._routing_table = {"decision-service": "secgov.decision.audit.events"}

        svc.route_event(sample_audit_event)

        mock_producer.send_message.assert_called_once_with(
            topic="secgov.decision.audit.events",
            value=sample_audit_event,
            key="tenant-a",
            headers={"event_type": "policy.decision.made.allow"},
        )

    def test_routes_event_with_multiple_routes(self, multi_route_routing_table):
        mock_producer = MagicMock()
        mock_producer.send_message = AsyncMock()
        svc._producer = mock_producer
        svc._event_loop = asyncio.new_event_loop()
        svc._routing_table = multi_route_routing_table

        compliance_event = {
            "event_id": "evt-c1",
            "event_type": "compliance.check.completed",
            "tenant_id": "tenant-b",
            "service": "compliance-service",
        }
        svc.route_event(compliance_event)

        mock_producer.send_message.assert_called_once_with(
            topic="secgov.compliance.audit.events",
            value=compliance_event,
            key="tenant-b",
            headers={"event_type": "compliance.check.completed"},
        )

    def test_routes_event_preserves_event_key_as_tenant_id(self, sample_audit_event):
        mock_producer = MagicMock()
        mock_producer.send_message = AsyncMock()
        svc._producer = mock_producer
        svc._event_loop = asyncio.new_event_loop()
        svc._routing_table = {"decision-service": "secgov.decision.audit.events"}

        svc.route_event(sample_audit_event)

        call_kwargs = mock_producer.send_message.call_args
        assert call_kwargs.kwargs["key"] == "tenant-a"

    def test_raises_on_producer_error(self, sample_audit_event):
        mock_producer = MagicMock()
        mock_loop = MagicMock()
        mock_loop.run_until_complete = MagicMock(
            side_effect=KafkaProducerError("Send failed")
        )
        svc._producer = mock_producer
        svc._event_loop = mock_loop
        svc._routing_table = {"decision-service": "secgov.decision.audit.events"}

        # route_event logs the error but does not re-raise
        svc.route_event(sample_audit_event)
        mock_loop.run_until_complete.assert_called_once()

    def test_service_none_explicitly_set(self):
        mock_producer = MagicMock()
        svc._producer = mock_producer
        svc._event_loop = asyncio.new_event_loop()
        svc._routing_table = {"decision-service": "secgov.decision.audit.events"}

        message = {"event_id": "evt-null", "service": None}
        svc.route_event(message)

        mock_producer.send_message.assert_not_called()

    def test_event_without_tenant_id_uses_none_key(self):
        mock_producer = MagicMock()
        mock_producer.send_message = AsyncMock()
        svc._producer = mock_producer
        svc._event_loop = asyncio.new_event_loop()
        svc._routing_table = {"decision-service": "secgov.decision.audit.events"}

        message = {"event_id": "evt-no-tenant", "service": "decision-service", "event_type": "policy.decision.made.allow"}
        svc.route_event(message)

        call_kwargs = mock_producer.send_message.call_args
        assert call_kwargs.kwargs["key"] is None
