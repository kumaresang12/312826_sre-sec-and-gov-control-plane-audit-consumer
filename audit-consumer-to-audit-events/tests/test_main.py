"""
Tests for app.main — consumer application entry point.
"""
from unittest.mock import MagicMock, patch, call

import pytest


class TestRun:
    """Tests for the run() bootstrap function."""

    @patch("app.main.close_db")
    @patch("app.main.init_db")
    @patch("app.main.KafkaConsumerAdapter")
    @patch("app.main.get_config")
    def test_happy_path_lifecycle(
        self, mock_get_config, MockAdapter, mock_init_db, mock_close_db
    ):
        """run() should: get config → init_db → create consumer → start → close → close_db."""
        mock_config = {
            "logLevel": "INFO",
            "postgres": {"host": "localhost"},
            "kafka": {"bootstrapServers": "broker:9092"},
        }
        mock_get_config.return_value = mock_config
        mock_consumer = MockAdapter.return_value
        mock_consumer.start.side_effect = lambda: None  # Non-blocking

        from app.main import run
        run()

        mock_init_db.assert_called_once_with(mock_config["postgres"])
        MockAdapter.assert_called_once()
        mock_consumer.start.assert_called_once()
        mock_consumer.close.assert_called_once()
        mock_close_db.assert_called_once()

    @patch("app.main.close_db")
    @patch("app.main.init_db")
    @patch("app.main.KafkaConsumerAdapter")
    @patch("app.main.get_config")
    def test_keyboard_interrupt_handled(
        self, mock_get_config, MockAdapter, mock_init_db, mock_close_db
    ):
        """Ctrl+C in start() should be caught; cleanup still runs."""
        mock_get_config.return_value = {
            "logLevel": "INFO",
            "postgres": {"host": "localhost"},
        }
        mock_consumer = MockAdapter.return_value
        mock_consumer.start.side_effect = KeyboardInterrupt

        from app.main import run
        run()

        mock_consumer.close.assert_called_once()
        mock_close_db.assert_called_once()

    @patch("app.main.close_db")
    @patch("app.main.init_db")
    @patch("app.main.KafkaConsumerAdapter")
    @patch("app.main.get_config")
    def test_cleanup_runs_on_unexpected_exception(
        self, mock_get_config, MockAdapter, mock_init_db, mock_close_db
    ):
        """If start() raises an unexpected error, close/close_db still run."""
        mock_get_config.return_value = {
            "logLevel": "INFO",
            "postgres": {"host": "localhost"},
        }
        mock_consumer = MockAdapter.return_value
        mock_consumer.start.side_effect = RuntimeError("unexpected")

        from app.main import run
        with pytest.raises(RuntimeError, match="unexpected"):
            run()

        mock_consumer.close.assert_called_once()
        mock_close_db.assert_called_once()

    @patch("app.main.close_db")
    @patch("app.main.init_db")
    @patch("app.main.KafkaConsumerAdapter")
    @patch("app.main.get_config")
    @patch("app.main.logging.basicConfig")
    def test_configures_logging(
        self, mock_basic_config, mock_get_config, MockAdapter,
        mock_init_db, mock_close_db
    ):
        mock_get_config.return_value = {
            "logLevel": "DEBUG",
            "postgres": {"host": "localhost"},
        }
        MockAdapter.return_value.start.side_effect = lambda: None

        from app.main import run
        run()

        mock_basic_config.assert_called_once_with(
            level="DEBUG",
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        )

    @patch("app.main.close_db")
    @patch("app.main.init_db")
    @patch("app.main.KafkaConsumerAdapter")
    @patch("app.main.get_config")
    def test_passes_postgres_config_to_init_db(
        self, mock_get_config, MockAdapter, mock_init_db, mock_close_db
    ):
        pg_cfg = {
            "host": "db.example.com",
            "port": 5432,
            "database": "prod_db",
            "user": "prod_user",
            "password": "prod_pass",
        }
        mock_get_config.return_value = {
            "logLevel": "INFO",
            "postgres": pg_cfg,
        }
        MockAdapter.return_value.start.side_effect = lambda: None

        from app.main import run
        run()

        mock_init_db.assert_called_once_with(pg_cfg)
