"""
Tests for app.main — domain event router entry point.
"""
from unittest.mock import MagicMock, patch, call

import pytest


class TestRun:
    """Tests for the run() function."""

    @patch("app.main.close_producer")
    @patch("app.main.KafkaConsumerAdapter")
    @patch("app.main.init_producer")
    @patch("app.main.get_config")
    def test_happy_path(
        self,
        mock_get_config,
        mock_init_producer,
        mock_consumer_cls,
        mock_close_producer,
    ):
        from app.main import run

        mock_get_config.return_value = {"logLevel": "INFO", "kafka": {}}
        mock_consumer = MagicMock()
        mock_consumer_cls.return_value = mock_consumer

        run()

        mock_get_config.assert_called_once()
        mock_init_producer.assert_called_once()
        mock_consumer_cls.assert_called_once()
        mock_consumer.start.assert_called_once()
        mock_consumer.close.assert_called_once()
        mock_close_producer.assert_called_once()

    @patch("app.main.close_producer")
    @patch("app.main.KafkaConsumerAdapter")
    @patch("app.main.init_producer")
    @patch("app.main.get_config")
    def test_keyboard_interrupt_cleanup(
        self,
        mock_get_config,
        mock_init_producer,
        mock_consumer_cls,
        mock_close_producer,
    ):
        from app.main import run

        mock_get_config.return_value = {"logLevel": "INFO", "kafka": {}}
        mock_consumer = MagicMock()
        mock_consumer.start.side_effect = KeyboardInterrupt
        mock_consumer_cls.return_value = mock_consumer

        run()  # Should not raise

        mock_consumer.close.assert_called_once()
        mock_close_producer.assert_called_once()

    @patch("app.main.close_producer")
    @patch("app.main.KafkaConsumerAdapter")
    @patch("app.main.init_producer")
    @patch("app.main.get_config")
    def test_unexpected_exception_cleanup(
        self,
        mock_get_config,
        mock_init_producer,
        mock_consumer_cls,
        mock_close_producer,
    ):
        from app.main import run

        mock_get_config.return_value = {"logLevel": "INFO", "kafka": {}}
        mock_consumer = MagicMock()
        mock_consumer.start.side_effect = RuntimeError("boom")
        mock_consumer_cls.return_value = mock_consumer

        with pytest.raises(RuntimeError, match="boom"):
            run()

        mock_consumer.close.assert_called_once()
        mock_close_producer.assert_called_once()

    @patch("app.main.close_producer")
    @patch("app.main.KafkaConsumerAdapter")
    @patch("app.main.init_producer")
    @patch("app.main.get_config")
    def test_consumer_receives_route_event_handler(
        self,
        mock_get_config,
        mock_init_producer,
        mock_consumer_cls,
        mock_close_producer,
    ):
        from app.main import run, route_event

        mock_get_config.return_value = {"logLevel": "INFO", "kafka": {}}
        mock_consumer_cls.return_value = MagicMock()

        run()

        call_kwargs = mock_consumer_cls.call_args
        assert call_kwargs.kwargs.get("service_handler") == route_event or \
               (call_kwargs.args and call_kwargs.args[0] == route_event) or \
               call_kwargs[1].get("service_handler") == route_event

    @patch("app.main.close_producer")
    @patch("app.main.KafkaConsumerAdapter")
    @patch("app.main.init_producer")
    @patch("app.main.get_config")
    def test_logging_configured(
        self,
        mock_get_config,
        mock_init_producer,
        mock_consumer_cls,
        mock_close_producer,
    ):
        from app.main import run

        mock_get_config.return_value = {"logLevel": "DEBUG", "kafka": {}}
        mock_consumer_cls.return_value = MagicMock()

        with patch("app.main.logging") as mock_logging:
            run()
            mock_logging.basicConfig.assert_called_once()
            call_kwargs = mock_logging.basicConfig.call_args
            assert call_kwargs.kwargs.get("level") == "DEBUG" or \
                   (call_kwargs[1] and call_kwargs[1].get("level") == "DEBUG")
