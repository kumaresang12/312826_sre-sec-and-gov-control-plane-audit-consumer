"""
Tests for app.main — consumer application entry point.
"""
from unittest.mock import patch

import pytest


class TestRun:
    @patch("app.main.close_adapters")
    @patch("app.main.init_adapters")
    @patch("app.main.KafkaConsumerAdapter")
    @patch("app.main.get_config")
    def test_happy_path_lifecycle(
        self, mock_get_config, MockAdapter, mock_init_adapters, mock_close_adapters
    ):
        mock_config = {
            "logLevel": "INFO",
            "github": {
                "owner": "Accenture-NEU",
                "repo": "312826_OPA_Policies",
                "targetBranch": "dev",
            },
            "kafka": {
                "bootstrapServers": "broker:9092",
                "consumer": {"topics": ["opa_create"]},
            },
        }
        mock_get_config.return_value = mock_config
        mock_consumer = MockAdapter.return_value
        mock_consumer.start.side_effect = lambda: None

        from app.main import run
        run()

        mock_init_adapters.assert_called_once_with(
            github_cfg=mock_config["github"],
            kafka_cfg=mock_config["kafka"],
        )
        MockAdapter.assert_called_once()
        mock_consumer.start.assert_called_once()
        mock_consumer.close.assert_called_once()
        mock_close_adapters.assert_called_once()

    @patch("app.main.close_adapters")
    @patch("app.main.init_adapters")
    @patch("app.main.KafkaConsumerAdapter")
    @patch("app.main.get_config")
    def test_keyboard_interrupt_handled(
        self, mock_get_config, MockAdapter, mock_init_adapters, mock_close_adapters
    ):
        mock_get_config.return_value = {
            "logLevel": "INFO",
            "github": {"owner": "o", "repo": "r", "targetBranch": "dev"},
            "kafka": {},
        }
        mock_consumer = MockAdapter.return_value
        mock_consumer.start.side_effect = KeyboardInterrupt

        from app.main import run
        run()

        mock_consumer.close.assert_called_once()
        mock_close_adapters.assert_called_once()

    @patch("app.main.close_adapters")
    @patch("app.main.init_adapters")
    @patch("app.main.KafkaConsumerAdapter")
    @patch("app.main.get_config")
    def test_cleanup_runs_even_on_exception(
        self, mock_get_config, MockAdapter, mock_init_adapters, mock_close_adapters
    ):
        mock_get_config.return_value = {
            "logLevel": "INFO",
            "github": {"owner": "o", "repo": "r", "targetBranch": "dev"},
            "kafka": {},
        }
        mock_consumer = MockAdapter.return_value
        mock_consumer.start.side_effect = RuntimeError("broker unavailable")

        from app.main import run
        with pytest.raises(RuntimeError):
            run()

        mock_consumer.close.assert_called_once()
        mock_close_adapters.assert_called_once()
