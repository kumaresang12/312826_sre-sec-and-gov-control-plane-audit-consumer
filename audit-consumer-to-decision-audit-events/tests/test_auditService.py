"""
Tests for service.auditService — audit event mapping and persistence.
"""
import json
from unittest.mock import MagicMock, patch

import pytest

import service.auditService as audit_mod
from service.auditService import (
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
    audit_mod._db = None
    yield
    audit_mod._db = None


# ═══════════════════════════════════════════════════════════════════════════
# init_db / close_db
# ═══════════════════════════════════════════════════════════════════════════

class TestInitCloseDb:
    """Lifecycle tests for the module-level PostgreSQL adapter."""

    @patch("service.auditService.PostgreSQLAdapter")
    def test_init_db_creates_adapter(self, MockAdapter, sample_postgres_config):
        init_db(sample_postgres_config)
        MockAdapter.assert_called_once_with(config_override=sample_postgres_config)
        assert audit_mod._db is MockAdapter.return_value

    @patch("service.auditService.PostgreSQLAdapter")
    def test_close_db_closes_adapter(self, MockAdapter, sample_postgres_config):
        init_db(sample_postgres_config)
        close_db()
        MockAdapter.return_value.close.assert_called_once()
        assert audit_mod._db is None

    def test_close_db_noop_when_none(self):
        close_db()  # Should not raise
        assert audit_mod._db is None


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
        audit_mod._db = mock_db

        process_audit_event(sample_audit_event)

        mock_db.execute.assert_called_once()
        args, kwargs = mock_db.execute.call_args
        assert args[0] == _INSERT_SQL
        params = args[1]
        assert params["event_id"] == "evt-1234-5678-abcd"
        assert params["tenant_id"] == "tenant-alpha"
        assert params["decision"] == "allow"

    def test_minimal_message_uses_defaults(self, minimal_audit_event):
        mock_db = MagicMock()
        audit_mod._db = mock_db

        process_audit_event(minimal_audit_event)

        params = mock_db.execute.call_args[0][1]
        assert params["event_id"] == "evt-minimal-0001"
        assert params["tenant_id"] == "unknown"
        assert params["decision"] == "deny"
        assert params["policy_version"] == "v1.0.0"

    def test_propagates_db_exception(self, sample_audit_event):
        mock_db = MagicMock()
        mock_db.execute.side_effect = RuntimeError("db boom")
        audit_mod._db = mock_db

        with pytest.raises(RuntimeError, match="db boom"):
            process_audit_event(sample_audit_event)

    def test_jsonb_fields_are_serialized(self, sample_audit_event):
        mock_db = MagicMock()
        audit_mod._db = mock_db

        process_audit_event(sample_audit_event)

        params = mock_db.execute.call_args[0][1]
        # JSONB columns should be JSON strings
        assert params["request_payload"] == json.dumps(
            {"resource": "/api/data", "action": "read"}
        )
        assert params["response_payload"] == json.dumps({"allowed": True})
        assert params["actor_roles"] == json.dumps(["admin", "viewer"])
        assert params["denial_reasons"] == json.dumps([])
        assert params["client_aud"] == json.dumps(["api://default"])

    def test_null_jsonb_fields_remain_none(self):
        mock_db = MagicMock()
        audit_mod._db = mock_db
        msg = {"event_id": "e1", "client_aud": None}

        process_audit_event(msg)

        params = mock_db.execute.call_args[0][1]
        assert params["client_aud"] is None


# ═══════════════════════════════════════════════════════════════════════════
# _map_message_to_params
# ═══════════════════════════════════════════════════════════════════════════

class TestMapMessageToParams:
    """Tests for the internal field mapping function."""

    def test_all_fields_mapped(self, sample_audit_event):
        params = _map_message_to_params(sample_audit_event)
        expected_keys = {
            "event_id", "decision_id", "trace_id", "request_id", "tenant_id",
            "decision", "policy_version",
            "request_payload", "response_payload",
            "actor_username", "actor_roles",
            "api_uri", "api_verb",
            "graphql_type", "graphql_operation",
            "data_class", "target_region",
            "denial_reasons",
            "client_azp", "client_aud", "source_region",
            "timestamp", "evaluation_time_ms",
        }
        assert set(params.keys()) == expected_keys

    def test_string_fields_passed_through(self, sample_audit_event):
        params = _map_message_to_params(sample_audit_event)
        assert params["event_id"] == "evt-1234-5678-abcd"
        assert params["actor_username"] == "jane.doe@example.com"
        assert params["api_uri"] == "/v1/authorize"
        assert params["api_verb"] == "POST"
        assert params["source_region"] == "eu-west-1"

    def test_numeric_field_passed_through(self, sample_audit_event):
        params = _map_message_to_params(sample_audit_event)
        assert params["evaluation_time_ms"] == 42

    def test_defaults_for_missing_keys(self):
        params = _map_message_to_params({})
        assert params["tenant_id"] == "unknown"
        assert params["decision"] == "deny"
        assert params["policy_version"] == "v1.0.0"
        assert params["event_id"] is None
        assert params["actor_username"] is None

    def test_jsonb_dict_serialized(self, sample_audit_event):
        params = _map_message_to_params(sample_audit_event)
        # request_payload is a dict → should be JSON string
        parsed = json.loads(params["request_payload"])
        assert parsed == {"resource": "/api/data", "action": "read"}

    def test_jsonb_list_serialized(self, sample_audit_event):
        params = _map_message_to_params(sample_audit_event)
        parsed = json.loads(params["actor_roles"])
        assert parsed == ["admin", "viewer"]

    def test_empty_jsonb_defaults(self):
        params = _map_message_to_params({})
        # Missing request_payload defaults to {}
        assert json.loads(params["request_payload"]) == {}
        assert json.loads(params["response_payload"]) == {}
        assert json.loads(params["actor_roles"]) == []
        assert json.loads(params["denial_reasons"]) == []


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
