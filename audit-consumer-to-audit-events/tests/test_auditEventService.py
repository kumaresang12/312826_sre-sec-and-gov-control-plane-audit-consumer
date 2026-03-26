"""
Tests for service.auditEventService — unified audit event mapping and persistence.
"""
import json
from unittest.mock import MagicMock, patch

import pytest

import service.auditEventService as svc_mod
from service.auditEventService import (
    init_db,
    close_db,
    process_audit_event,
    _map_message_to_params,
    _to_jsonb,
    _INSERT_SQL,
)


# ── Fixtures ─────────────────────────────────────────────────────────────────

@pytest.fixture(autouse=True)
def reset_db():
    """Ensure _db is reset to None before and after every test."""
    svc_mod._db = None
    yield
    svc_mod._db = None


# ═══════════════════════════════════════════════════════════════════════════
# init_db / close_db
# ═══════════════════════════════════════════════════════════════════════════

class TestInitCloseDb:
    """Lifecycle tests for the module-level PostgreSQL adapter."""

    @patch("service.auditEventService.PostgreSQLAdapter")
    def test_init_db_creates_adapter(self, MockAdapter, sample_postgres_config):
        init_db(sample_postgres_config)
        MockAdapter.assert_called_once_with(config_override=sample_postgres_config)
        assert svc_mod._db is MockAdapter.return_value

    @patch("service.auditEventService.PostgreSQLAdapter")
    def test_close_db_closes_adapter(self, MockAdapter, sample_postgres_config):
        init_db(sample_postgres_config)
        close_db()
        MockAdapter.return_value.close.assert_called_once()
        assert svc_mod._db is None

    def test_close_db_noop_when_none(self):
        close_db()  # Should not raise
        assert svc_mod._db is None


# ═══════════════════════════════════════════════════════════════════════════
# process_audit_event
# ═══════════════════════════════════════════════════════════════════════════

class TestProcessAuditEvent:
    """Tests for the service handler passed to the consumer adapter."""

    def test_raises_runtime_error_if_not_initialised(self, sample_audit_event):
        with pytest.raises(RuntimeError, match="PostgreSQL adapter not initialised"):
            process_audit_event(sample_audit_event)

    def test_happy_path_calls_execute(self, sample_audit_event):
        mock_db = MagicMock()
        svc_mod._db = mock_db

        process_audit_event(sample_audit_event)

        mock_db.execute.assert_called_once()
        args, _ = mock_db.execute.call_args
        assert args[0] == _INSERT_SQL
        params = args[1]
        assert params["event_id"] == "evt-1234-5678-abcd"
        assert params["tenant_id"] == "tenant-alpha"
        assert params["event_type"] == "policy.decision.made.allow"

    def test_event_type_read_from_message(self, sample_audit_event):
        mock_db = MagicMock()
        svc_mod._db = mock_db

        process_audit_event(sample_audit_event)

        params = mock_db.execute.call_args[0][1]
        assert params["event_type"] == "policy.decision.made.allow"

    def test_event_version_read_from_message(self, sample_audit_event):
        mock_db = MagicMock()
        svc_mod._db = mock_db

        process_audit_event(sample_audit_event)

        params = mock_db.execute.call_args[0][1]
        assert params["event_version"] == "1.0"

    def test_service_read_from_message(self, sample_audit_event):
        mock_db = MagicMock()
        svc_mod._db = mock_db

        process_audit_event(sample_audit_event)

        params = mock_db.execute.call_args[0][1]
        assert params["service"] == "decision-service"

    def test_actor_id_read_from_message(self, sample_audit_event):
        mock_db = MagicMock()
        svc_mod._db = mock_db

        process_audit_event(sample_audit_event)

        params = mock_db.execute.call_args[0][1]
        assert params["actor_id"] == "jane.doe@example.com"

    def test_region_read_from_message(self, sample_audit_event):
        mock_db = MagicMock()
        svc_mod._db = mock_db

        process_audit_event(sample_audit_event)

        params = mock_db.execute.call_args[0][1]
        assert params["region"] == "eu-west-1"

    def test_minimal_message_uses_defaults(self, minimal_audit_event):
        mock_db = MagicMock()
        svc_mod._db = mock_db

        process_audit_event(minimal_audit_event)

        params = mock_db.execute.call_args[0][1]
        assert params["event_id"] == "evt-minimal-0001"
        assert params["tenant_id"] == "unknown"
        assert params["actor_id"] == "unknown"
        assert params["trace_id"] == "unknown"
        assert params["region"] == "unknown"
        assert params["resource_type"] == "unknown"
        assert params["resource_id"] == "unknown"

    def test_propagates_db_exception(self, sample_audit_event):
        mock_db = MagicMock()
        mock_db.execute.side_effect = RuntimeError("db boom")
        svc_mod._db = mock_db

        with pytest.raises(RuntimeError, match="db boom"):
            process_audit_event(sample_audit_event)

    def test_payload_is_json_string(self, sample_audit_event):
        mock_db = MagicMock()
        svc_mod._db = mock_db

        process_audit_event(sample_audit_event)

        params = mock_db.execute.call_args[0][1]
        payload = json.loads(params["payload"])
        assert payload["decision_id"] == "dec-0001-0002-0003"
        assert payload["decision"] == "allow"
        assert payload["api_uri"] == "/v1/authorize"

    def test_resource_type_read_from_message(self, sample_audit_event):
        mock_db = MagicMock()
        svc_mod._db = mock_db

        process_audit_event(sample_audit_event)

        params = mock_db.execute.call_args[0][1]
        assert params["resource_type"] == "api"

    def test_resource_id_read_from_message(self, sample_audit_event):
        mock_db = MagicMock()
        svc_mod._db = mock_db

        process_audit_event(sample_audit_event)

        params = mock_db.execute.call_args[0][1]
        assert params["resource_id"] == "/v1/authorize"

    def test_action_read_from_message(self, sample_audit_event):
        mock_db = MagicMock()
        svc_mod._db = mock_db

        process_audit_event(sample_audit_event)

        params = mock_db.execute.call_args[0][1]
        assert params["action"] == "POST"

    def test_previous_event_hash_is_none(self, sample_audit_event):
        mock_db = MagicMock()
        svc_mod._db = mock_db

        process_audit_event(sample_audit_event)

        params = mock_db.execute.call_args[0][1]
        assert params["previous_event_hash"] is None

    def test_signature_is_none(self, sample_audit_event):
        mock_db = MagicMock()
        svc_mod._db = mock_db

        process_audit_event(sample_audit_event)

        params = mock_db.execute.call_args[0][1]
        assert params["signature"] is None


# ═══════════════════════════════════════════════════════════════════════════
# _map_message_to_params
# ═══════════════════════════════════════════════════════════════════════════

class TestMapMessageToParams:
    """Tests for the internal field mapping function."""

    def test_all_expected_keys_present(self, sample_audit_event):
        params = _map_message_to_params(sample_audit_event)
        expected_keys = {
            "event_id", "event_type", "event_version",
            "tenant_id", "timestamp",
            "actor_id", "actor_roles",
            "resource_type", "resource_id", "action",
            "payload",
            "trace_id", "request_id",
            "service", "region",
            "previous_event_hash", "signature",
        }
        assert set(params.keys()) == expected_keys

    def test_direct_field_mappings(self, sample_audit_event):
        params = _map_message_to_params(sample_audit_event)
        assert params["event_id"] == "evt-1234-5678-abcd"
        assert params["tenant_id"] == "tenant-alpha"
        assert params["timestamp"] == "2026-03-06T12:00:00Z"
        assert params["trace_id"] == "trc-aaaa-bbbb-cccc"
        assert params["request_id"] == "req-1111-2222-3333"

    def test_actor_id_and_region_direct(self, sample_audit_event):
        params = _map_message_to_params(sample_audit_event)
        assert params["actor_id"] == "jane.doe@example.com"
        assert params["region"] == "eu-west-1"

    def test_envelope_fields(self, sample_audit_event):
        params = _map_message_to_params(sample_audit_event)
        assert params["event_type"] == "policy.decision.made.allow"
        assert params["event_version"] == "1.0"
        assert params["service"] == "decision-service"

    def test_defaults_for_missing_keys(self):
        params = _map_message_to_params({})
        assert params["tenant_id"] == "unknown"
        assert params["actor_id"] == "unknown"
        assert params["trace_id"] == "unknown"
        assert params["region"] == "unknown"
        assert params["resource_type"] == "unknown"
        assert params["resource_id"] == "unknown"
        assert params["action"] == "unknown"
        assert params["service"] == "unknown"
        assert params["event_type"] == "unknown"
        assert params["event_id"] is None
        assert params["timestamp"] is None
        assert params["request_id"] is None

    def test_actor_roles_serialized_as_jsonb(self, sample_audit_event):
        params = _map_message_to_params(sample_audit_event)
        parsed = json.loads(params["actor_roles"])
        assert parsed == ["admin", "viewer"]

    def test_payload_contains_decision_fields(self, sample_audit_event):
        params = _map_message_to_params(sample_audit_event)
        payload = json.loads(params["payload"])
        assert payload["decision_id"] == "dec-0001-0002-0003"
        assert payload["decision"] == "allow"
        assert payload["evaluation_time_ms"] == 42


# ═══════════════════════════════════════════════════════════════════════════
# _to_jsonb
# ═══════════════════════════════════════════════════════════════════════════

class TestToJsonb:
    """Tests for the JSONB serialization helper."""

    def test_dict_serialization(self):
        result = _to_jsonb({"key": "value"})
        assert result == '{"key": "value"}'

    def test_list_serialization(self):
        result = _to_jsonb(["a", "b"])
        assert result == '["a", "b"]'

    def test_none_returns_none(self):
        result = _to_jsonb(None)
        assert result is None

    def test_string_value(self):
        result = _to_jsonb("hello")
        assert result == '"hello"'

    def test_nested_structure(self):
        val = {"a": [1, 2], "b": {"c": True}}
        result = _to_jsonb(val)
        parsed = json.loads(result)
        assert parsed == val

    def test_empty_dict(self):
        result = _to_jsonb({})
        assert result == "{}"

    def test_empty_list(self):
        result = _to_jsonb([])
        assert result == "[]"
