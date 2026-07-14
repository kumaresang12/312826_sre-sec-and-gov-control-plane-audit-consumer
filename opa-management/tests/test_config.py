"""
Tests for config.config — environment-variable configuration.
"""
import os
from unittest.mock import patch

import pytest

from config.config import get_config, CONFIG


class TestConfig:
    def test_get_config_returns_dict(self):
        cfg = get_config()
        assert isinstance(cfg, dict)

    def test_github_section_present(self):
        cfg = get_config()
        assert "github" in cfg

    def test_github_defaults(self):
        github = get_config()["github"]
        assert github["owner"] == "Accenture-NEU"
        assert github["repo"] == "312826_OPA_Policies"
        assert github["targetBranch"] == "dev"

    def test_kafka_section_present(self):
        cfg = get_config()
        assert "kafka" in cfg

    def test_kafka_consumer_topics_default(self):
        topics = get_config()["kafka"]["consumer"]["topics"]
        assert "opa_create" in topics
        assert "opa_update" in topics
        assert "opa_delete" in topics

    def test_kafka_consumer_group_id_default(self):
        group = get_config()["kafka"]["consumer"]["groupId"]
        assert group == "opa-management-consumer-group"

    def test_kafka_audit_topic_default(self):
        assert get_config()["kafka"]["auditTopic"] == "secgov.audit.events"

    def test_kafka_enable_auto_commit_default_false(self):
        assert get_config()["kafka"]["consumer"]["enableAutoCommit"] is False

    def test_log_level_default(self):
        assert get_config()["logLevel"] == "INFO"

    def test_env_var_override_github_owner(self):
        with patch.dict(os.environ, {"GITHUB_OWNER": "MyOrg"}):
            # Re-import to pick up env change (CONFIG is module-level)
            import importlib
            import config.config as cfg_mod
            importlib.reload(cfg_mod)
            assert cfg_mod.CONFIG["github"]["owner"] == "MyOrg"
            # Restore
            importlib.reload(cfg_mod)

    def test_env_var_override_kafka_topics(self):
        with patch.dict(os.environ, {"KAFKA_CONSUMER_TOPICS": "topic_a,topic_b"}):
            import importlib
            import config.config as cfg_mod
            importlib.reload(cfg_mod)
            assert "topic_a" in cfg_mod.CONFIG["kafka"]["consumer"]["topics"]
            assert "topic_b" in cfg_mod.CONFIG["kafka"]["consumer"]["topics"]
            importlib.reload(cfg_mod)
