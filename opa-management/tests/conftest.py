"""
Shared fixtures for opa-management-consumer tests.
"""
import pytest


@pytest.fixture
def sample_github_config():
    """GitHub config dict as produced by config.config."""
    return {
        "pat": "ghp_test_token",
        "owner": "Accenture-NEU",
        "repo": "312826_OPA_Policies",
        "targetBranch": "dev",
        "appId": "",
        "appPrivateKeyPath": "",
        "appPrivateKey": "",
        "appInstallationId": "",
        "appJwtLifetimeSeconds": "540",
        "appTokenRefreshSkewMinutes": "5",
    }


@pytest.fixture
def sample_kafka_config():
    """Kafka config dict as produced by config.config."""
    return {
        "bootstrapServers": "127.0.0.1:9092",
        "consumer": {
            "topics": ["opa_create", "opa_update", "opa_delete"],
            "groupId": "opa-management-consumer-group",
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
        "auditTopic": "secgov.audit.events",
    }


@pytest.fixture
def opa_create_message():
    """A fully-populated opa_create Kafka signal."""
    return {
        "signal_type": "opa_create",
        "data": {
            "timestamp": 1768905388315571000,
            "filepath": "data/v1/tenants/riai-sec/product-rules/canvas.json",
            "content": {"canvas": {"allow": True}},
        },
    }


@pytest.fixture
def opa_update_message():
    """A fully-populated opa_update Kafka signal."""
    return {
        "signal_type": "opa_update",
        "data": {
            "timestamp": 1768905388315571000,
            "filepath": "data/v1/tenants/riai-sec/product-rules/canvas.json",
            "content": {"canvas": {"allow": False}},
        },
    }


@pytest.fixture
def opa_delete_message():
    """A fully-populated opa_delete Kafka signal."""
    return {
        "signal_type": "opa_delete",
        "data": {
            "timestamp": 1768905388315571000,
            "filepath": "data/v1/tenants/riai-sec/product-rules/canvas.json",
        },
    }
