"""
Tests for service.opaMgmtService — OPA management signal processing.
"""
from unittest.mock import MagicMock, patch, call

import pytest

import service.opaMgmtService as svc_mod
from service.opaMgmtService import (
    init_adapters,
    close_adapters,
    process_opa_signal,
    _handle_create,
    _handle_update,
    _handle_delete,
    _parse_filepath,
    _emit_audit_event,
)


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture(autouse=True)
def reset_adapters():
    """Reset module-level adapters before and after every test."""
    svc_mod._github = None
    svc_mod._producer = None
    yield
    svc_mod._github = None
    svc_mod._producer = None


@pytest.fixture
def mock_github():
    return MagicMock()


@pytest.fixture
def mock_producer():
    return MagicMock()


@pytest.fixture
def wired(mock_github, mock_producer):
    """Wire the module with mock adapters."""
    svc_mod._github = mock_github
    svc_mod._producer = mock_producer
    return mock_github, mock_producer


# ═══════════════════════════════════════════════════════════════════════════
# init_adapters / close_adapters
# ═══════════════════════════════════════════════════════════════════════════

class TestLifecycle:
    @patch("service.opaMgmtService.GitHubWriteAdapter")
    @patch("service.opaMgmtService.KafkaProducerAdapter")
    def test_init_creates_adapters(self, MockProducer, MockGitHub, sample_github_config, sample_kafka_config):
        init_adapters(github_cfg=sample_github_config, kafka_cfg=sample_kafka_config)

        MockGitHub.assert_called_once_with(
            owner="Accenture-NEU",
            repo="312826_OPA_Policies",
            branch="dev",
        )
        MockProducer.assert_called_once_with(config_override=sample_kafka_config)
        assert svc_mod._github is MockGitHub.return_value
        assert svc_mod._producer is MockProducer.return_value

    @patch("service.opaMgmtService.GitHubWriteAdapter")
    @patch("service.opaMgmtService.KafkaProducerAdapter")
    def test_close_adapters_closes_producer(self, MockProducer, MockGitHub, sample_github_config, sample_kafka_config):
        init_adapters(github_cfg=sample_github_config, kafka_cfg=sample_kafka_config)
        close_adapters()

        MockProducer.return_value.close.assert_called_once()
        assert svc_mod._github is None
        assert svc_mod._producer is None

    def test_close_adapters_noop_when_none(self):
        close_adapters()  # Must not raise


# ═══════════════════════════════════════════════════════════════════════════
# process_opa_signal — dispatch
# ═══════════════════════════════════════════════════════════════════════════

class TestProcessOpaSignal:
    def test_raises_if_not_initialised(self, opa_create_message):
        with pytest.raises(RuntimeError, match="GitHub adapter not initialised"):
            process_opa_signal(opa_create_message)

    def test_skips_message_with_no_filepath(self, wired):
        process_opa_signal({"signal_type": "opa_create", "data": {}})
        mock_github, _ = wired
        mock_github.get_file_sha.assert_not_called()

    def test_skips_unknown_signal_type(self, wired):
        process_opa_signal({"signal_type": "opa_unknown", "data": {"filepath": "f.json"}})
        mock_github, _ = wired
        mock_github.get_file_sha.assert_not_called()

    def test_dispatches_create(self, wired, opa_create_message):
        mock_github, _ = wired
        mock_github.get_file_sha.return_value = None

        with patch("service.opaMgmtService._handle_create") as mock_handle:
            process_opa_signal(opa_create_message)
            mock_handle.assert_called_once_with(
                "data/v1/tenants/riai-sec/product-rules/canvas.json",
                {"canvas": {"allow": True}},
                opa_create_message["data"],
            )

    def test_dispatches_update(self, wired, opa_update_message):
        with patch("service.opaMgmtService._handle_update") as mock_handle:
            process_opa_signal(opa_update_message)
            mock_handle.assert_called_once_with(
                "data/v1/tenants/riai-sec/product-rules/canvas.json",
                {"canvas": {"allow": False}},
                opa_update_message["data"],
            )

    def test_dispatches_delete(self, wired, opa_delete_message):
        with patch("service.opaMgmtService._handle_delete") as mock_handle:
            process_opa_signal(opa_delete_message)
            mock_handle.assert_called_once_with(
                "data/v1/tenants/riai-sec/product-rules/canvas.json",
                opa_delete_message["data"],
            )


# ═══════════════════════════════════════════════════════════════════════════
# _handle_create
# ═══════════════════════════════════════════════════════════════════════════

class TestHandleCreate:
    def test_creates_file_when_not_exists(self, wired):
        mock_github, mock_producer = wired
        mock_github.get_file_sha.return_value = None

        _handle_create("data/v1/tenants/t1/rules/file.json", {"k": "v"}, {})

        mock_github.create_or_update_file.assert_called_once_with(
            filepath="data/v1/tenants/t1/rules/file.json",
            content={"k": "v"},
            sha=None,
            commit_message="opa-management-consumer: create data/v1/tenants/t1/rules/file.json",
        )

    def test_emits_create_audit_event_on_create(self, wired):
        mock_github, mock_producer = wired
        mock_github.get_file_sha.return_value = None

        _handle_create("data/v1/tenants/t1/rules/file.json", {"k": "v"}, {})

        mock_producer.send_message.assert_called_once()
        _, kwargs = mock_producer.send_message.call_args
        assert kwargs["value"]["event_type"] == "opamanagement.github.create"

    def test_promotes_to_update_when_file_exists(self, wired):
        mock_github, mock_producer = wired
        mock_github.get_file_sha.return_value = "abc123"

        _handle_create("data/v1/tenants/t1/rules/file.json", {"k": "v"}, {})

        mock_github.create_or_update_file.assert_called_once_with(
            filepath="data/v1/tenants/t1/rules/file.json",
            content={"k": "v"},
            sha="abc123",
            commit_message="opa-management-consumer: update data/v1/tenants/t1/rules/file.json (create→update)",
        )

    def test_emits_update_audit_event_when_promoted(self, wired):
        mock_github, mock_producer = wired
        mock_github.get_file_sha.return_value = "abc123"

        _handle_create("data/v1/tenants/t1/rules/file.json", {"k": "v"}, {})

        _, kwargs = mock_producer.send_message.call_args
        assert kwargs["value"]["event_type"] == "opamanagement.github.update"
        assert kwargs["value"]["payload"]["converted_from"] == "create"


# ═══════════════════════════════════════════════════════════════════════════
# _handle_update
# ═══════════════════════════════════════════════════════════════════════════

class TestHandleUpdate:
    def test_updates_file_when_exists(self, wired):
        mock_github, mock_producer = wired
        mock_github.get_file_sha.return_value = "sha_existing"

        _handle_update("data/v1/tenants/t1/rules/file.json", {"k": "v2"}, {})

        mock_github.create_or_update_file.assert_called_once_with(
            filepath="data/v1/tenants/t1/rules/file.json",
            content={"k": "v2"},
            sha="sha_existing",
            commit_message="opa-management-consumer: update data/v1/tenants/t1/rules/file.json",
        )

    def test_emits_update_audit_event(self, wired):
        mock_github, mock_producer = wired
        mock_github.get_file_sha.return_value = "sha_existing"

        _handle_update("data/v1/tenants/t1/rules/file.json", {"k": "v2"}, {})

        _, kwargs = mock_producer.send_message.call_args
        assert kwargs["value"]["event_type"] == "opamanagement.github.update"

    def test_promotes_to_create_when_file_missing(self, wired):
        mock_github, mock_producer = wired
        mock_github.get_file_sha.return_value = None

        _handle_update("data/v1/tenants/t1/rules/file.json", {"k": "v2"}, {})

        mock_github.create_or_update_file.assert_called_once_with(
            filepath="data/v1/tenants/t1/rules/file.json",
            content={"k": "v2"},
            sha=None,
            commit_message="opa-management-consumer: create data/v1/tenants/t1/rules/file.json (update→create)",
        )

    def test_emits_create_audit_event_when_promoted(self, wired):
        mock_github, mock_producer = wired
        mock_github.get_file_sha.return_value = None

        _handle_update("data/v1/tenants/t1/rules/file.json", {"k": "v2"}, {})

        _, kwargs = mock_producer.send_message.call_args
        assert kwargs["value"]["event_type"] == "opamanagement.github.create"
        assert kwargs["value"]["payload"]["converted_from"] == "update"


# ═══════════════════════════════════════════════════════════════════════════
# _handle_delete
# ═══════════════════════════════════════════════════════════════════════════

class TestHandleDelete:
    def test_deletes_file_when_exists(self, wired):
        mock_github, mock_producer = wired
        mock_github.get_file_sha.return_value = "sha_del"

        _handle_delete("data/v1/tenants/t1/rules/file.json", {})

        mock_github.delete_file.assert_called_once_with(
            filepath="data/v1/tenants/t1/rules/file.json",
            sha="sha_del",
            commit_message="opa-management-consumer: delete data/v1/tenants/t1/rules/file.json",
        )

    def test_emits_delete_audit_event(self, wired):
        mock_github, mock_producer = wired
        mock_github.get_file_sha.return_value = "sha_del"

        _handle_delete("data/v1/tenants/t1/rules/file.json", {})

        _, kwargs = mock_producer.send_message.call_args
        assert kwargs["value"]["event_type"] == "opamanagement.github.delete"

    def test_aborts_when_file_missing(self, wired):
        mock_github, mock_producer = wired
        mock_github.get_file_sha.return_value = None

        _handle_delete("data/v1/tenants/t1/rules/file.json", {})

        mock_github.delete_file.assert_not_called()
        mock_producer.send_message.assert_not_called()


# ═══════════════════════════════════════════════════════════════════════════
# _emit_audit_event
# ═══════════════════════════════════════════════════════════════════════════

class TestEmitAuditEvent:
    def test_noop_when_producer_none(self):
        svc_mod._producer = None
        _emit_audit_event("opamanagement.github.create", "path/rules/file.json", {})
        # No exception raised

    def test_audit_event_payload_fields(self, wired):
        _, mock_producer = wired

        _emit_audit_event("opamanagement.github.create", "data/v1/tenants/t1/product-rules/canvas.json", {})

        _, kwargs = mock_producer.send_message.call_args
        ev = kwargs["value"]
        assert ev["event_type"] == "opamanagement.github.create"
        assert ev["actor_id"] == "opa-management-consumer"
        assert ev["resource_type"] == "opa_rule"
        assert ev["resource_id"] == "product-rules/canvas"
        assert ev["action"] == "create"
        assert ev["payload"]["rule_type"] == "product-rules"
        assert ev["payload"]["rule"] == "canvas"
        assert "event_id" in ev
        assert "timestamp" in ev

    def test_converted_from_in_payload(self, wired):
        _, mock_producer = wired

        _emit_audit_event(
            "opamanagement.github.update",
            "data/v1/tenants/t1/rules/file.json",
            {},
            converted_from="create",
        )

        _, kwargs = mock_producer.send_message.call_args
        assert kwargs["value"]["payload"]["converted_from"] == "create"

    def test_producer_error_does_not_propagate(self, wired):
        _, mock_producer = wired
        mock_producer.send_message.side_effect = Exception("broker down")

        # Must not raise — audit failure should not cause reprocessing
        _emit_audit_event("opamanagement.github.create", "path/rules/file.json", {})


# ═══════════════════════════════════════════════════════════════════════════
# _parse_filepath
# ═══════════════════════════════════════════════════════════════════════════

class TestParseFilepath:
    def test_standard_path(self):
        tenant_id, rule_type, rule = _parse_filepath(
            "data/v1/tenants/riai-sec/product-rules/canvas.json"
        )
        assert tenant_id == "riai-sec"
        assert rule_type == "product-rules"
        assert rule == "canvas"

    def test_leading_slash(self):
        tenant_id, rule_type, rule = _parse_filepath(
            "/data/v1/tenants/riai-sec/agent-rules/marketplace.json"
        )
        assert tenant_id == "riai-sec"
        assert rule_type == "agent-rules"
        assert rule == "marketplace"

    def test_single_segment(self):
        tenant_id, rule_type, rule = _parse_filepath("file.json")
        assert rule == "file"
        assert rule_type == "unknown"
        assert tenant_id == "unknown"

    def test_two_segments(self):
        tenant_id, rule_type, rule = _parse_filepath("rules/file.json")
        assert rule_type == "rules"
        assert rule == "file"
        assert tenant_id == "unknown"
