"""
Pytest configuration and shared fixtures for the domain event router tests.
"""
import pytest
from typing import Any, Dict


@pytest.fixture
def sample_audit_event() -> Dict[str, Any]:
    """Sample audit event with a 'decision-service' service."""
    return {
        "event_id": "evt-001",
        "event_type": "policy.decision.made.allow",
        "event_version": "1.0",
        "tenant_id": "tenant-a",
        "timestamp": "2026-03-10T12:00:00+00:00",
        "actor_id": "user@example.com",
        "actor_roles": ["admin"],
        "resource_type": "api",
        "resource_id": "/api/test",
        "action": "GET",
        "payload": {
            "decision_id": "dec-001",
            "decision": "allow",
            "policy_version": "v1.0.0",
            "evaluation_time_ms": 5,
            "denial_reasons": [],
            "waivers_applied": [],
            "request_payload": {"data": {"api": {"uri": "/api/test", "verb": "GET"}}},
            "response_payload": {"decision": "allow", "reasons": []},
            "api_uri": "/api/test",
            "api_verb": "GET",
        },
        "trace_id": "trace-001",
        "request_id": "req-001",
        "service": "decision-service",
        "region": "us-east-1",
        "previous_event_hash": None,
        "signature": None,
    }


@pytest.fixture
def sample_routing_table() -> Dict[str, str]:
    """Sample routing table."""
    return {
        "decision-service": "secgov.decision.audit.events",
    }


@pytest.fixture
def multi_route_routing_table() -> Dict[str, str]:
    """Routing table with multiple routes for future expansion tests."""
    return {
        "decision-service": "secgov.decision.audit.events",
        "compliance-service": "secgov.compliance.audit.events",
        "access-service": "secgov.access.audit.events",
    }
