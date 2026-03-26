"""
Shared fixtures for audit-consumer-to-audit-events tests.
"""
import pytest


@pytest.fixture
def sample_audit_event():
    """A fully-populated audit event message as it arrives from Kafka."""
    return {
        "event_id": "evt-1234-5678-abcd",
        "event_type": "policy.decision.made.allow",
        "event_version": "1.0",
        "tenant_id": "tenant-alpha",
        "timestamp": "2026-03-06T12:00:00Z",
        "actor_id": "jane.doe@example.com",
        "actor_roles": ["admin", "viewer"],
        "resource_type": "api",
        "resource_id": "/v1/authorize",
        "action": "POST",
        "payload": {
            "decision_id": "dec-0001-0002-0003",
            "decision": "allow",
            "policy_version": "v2.1.0",
            "evaluation_time_ms": 42,
            "denial_reasons": [],
            "waivers_applied": [],
            "client_azp": "my-client-app",
            "client_aud": ["api://default"],
            "data_class": "confidential",
            "target_region": "us-east-1",
            "request_payload": {"resource": "/api/data", "action": "read"},
            "response_payload": {"allowed": True},
            "api_uri": "/v1/authorize",
            "api_verb": "POST",
            "graphql_type": "query",
            "graphql_operation": "GetUser",
        },
        "trace_id": "trc-aaaa-bbbb-cccc",
        "request_id": "req-1111-2222-3333",
        "service": "decision-service",
        "region": "eu-west-1",
        "previous_event_hash": None,
        "signature": None,
    }


@pytest.fixture
def minimal_audit_event():
    """An audit event with only required fields — tests default handling."""
    return {
        "event_id": "evt-minimal-0001",
    }


@pytest.fixture
def sample_kafka_config():
    """A complete Kafka config dict (as produced by app.config)."""
    return {
        "bootstrapServers": "127.0.0.1:9092",
        "consumer": {
            "topic": "test-topic",
            "groupId": "test-group",
            "autoOffsetReset": "earliest",
            "enableAutoCommit": False,
            "maxPollIntervalMs": 300000,
            "sessionTimeoutMs": 45000,
            "heartbeatIntervalMs": 3000,
            "pollTimeoutSeconds": 1.0,
        },
        "security": {
            "protocol": "PLAINTEXT",
        },
    }


@pytest.fixture
def sample_postgres_config():
    """A complete Postgres config dict (as produced by app.config)."""
    return {
        "host": "127.0.0.1",
        "port": 5433,
        "database": "audit_events",
        "user": "audit",
        "password": "password",
        "schema": "secgov_audit",
        "minConnections": 1,
        "maxConnections": 5,
    }
