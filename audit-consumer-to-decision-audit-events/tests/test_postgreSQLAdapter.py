"""
Tests for data.postgreSQLAdapter — generic PostgreSQL adapter.
"""
from unittest.mock import MagicMock, patch

import pytest

from data.postgreSQLAdapter import PostgreSQLAdapter, PostgreSQLAdapterError


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_adapter(pg_cfg=None):
    """Create a PostgreSQLAdapter with psycopg3 ConnectionPool fully mocked."""
    if pg_cfg is None:
        pg_cfg = {
            "host": "127.0.0.1",
            "port": 5433,
            "database": "audit_events",
            "user": "audit",
            "password": "password",
            "schema": "secgov_audit",
            "minConnections": 1,
            "maxConnections": 5,
        }
    with patch("data.postgreSQLAdapter.ConnectionPool") as mock_pool_cls:
        mock_pool = MagicMock()
        mock_pool_cls.return_value = mock_pool
        adapter = PostgreSQLAdapter(config_override=pg_cfg)
    return adapter, mock_pool


def _make_conn_mock(cursor_attrs=None):
    """Build a mock connection context manager with a nested cursor context manager."""
    mock_cursor = MagicMock()
    if cursor_attrs:
        for attr, value in cursor_attrs.items():
            setattr(mock_cursor, attr, value)
    mock_cursor.__enter__ = MagicMock(return_value=mock_cursor)
    mock_cursor.__exit__ = MagicMock(return_value=False)

    mock_conn = MagicMock()
    mock_conn.cursor.return_value = mock_cursor
    mock_conn.__enter__ = MagicMock(return_value=mock_conn)
    mock_conn.__exit__ = MagicMock(return_value=False)
    return mock_conn, mock_cursor


# ═══════════════════════════════════════════════════════════════════════════
# Construction & _load_config
# ═══════════════════════════════════════════════════════════════════════════

class TestPostgreSQLAdapterInit:
    """Constructor and _load_config tests."""

    def test_constructor_with_config_override(self):
        adapter, mock_pool = _make_adapter()
        assert adapter._pool is mock_pool

    def test_constructor_creates_pool_with_correct_params(self):
        pg_cfg = {
            "host": "db.example.com",
            "port": 5432,
            "database": "mydb",
            "user": "myuser",
            "password": "mypass",
            "schema": "my_schema",
            "minConnections": 2,
            "maxConnections": 10,
        }
        with patch("data.postgreSQLAdapter.ConnectionPool") as mock_pool_cls:
            PostgreSQLAdapter(config_override=pg_cfg)
        expected_conninfo = (
            "host=db.example.com port=5432 dbname=mydb "
            "user=myuser password=mypass options='-c search_path=my_schema'"
        )
        mock_pool_cls.assert_called_once_with(
            expected_conninfo,
            min_size=2,
            max_size=10,
            open=True,
        )

    def test_load_config_returns_override_when_provided(self):
        cfg = {"host": "override"}
        result = PostgreSQLAdapter._load_config(cfg)
        assert result is cfg

    def test_load_config_falls_back_to_defaults_on_import_error(self):
        with patch.dict("sys.modules", {"app": None, "app.config": None}):
            result = PostgreSQLAdapter._load_config(None)
        assert result["host"] == "127.0.0.1"
        assert result["port"] == 5433
        assert result["database"] == "audit_events"
        assert result["schema"] == "secgov_audit"

    def test_constructor_uses_defaults_for_missing_keys(self):
        with patch("data.postgreSQLAdapter.ConnectionPool") as mock_pool_cls:
            PostgreSQLAdapter(config_override={})
        expected_conninfo = (
            "host=127.0.0.1 port=5433 dbname=audit_events "
            "user=audit password=password options='-c search_path=secgov_audit'"
        )
        mock_pool_cls.assert_called_once_with(
            expected_conninfo,
            min_size=1,
            max_size=5,
            open=True,
        )

    def test_constructor_no_schema_omits_options(self):
        with patch("data.postgreSQLAdapter.ConnectionPool") as mock_pool_cls:
            PostgreSQLAdapter(config_override={"schema": ""})
        conninfo = mock_pool_cls.call_args.args[0]
        # options should not appear in conninfo when schema is empty
        assert "options" not in conninfo


# ═══════════════════════════════════════════════════════════════════════════
# execute()
# ═══════════════════════════════════════════════════════════════════════════

class TestExecute:
    """Tests for execute() — write operations."""

    def test_execute_success_returns_rowcount(self):
        adapter, mock_pool = _make_adapter()
        mock_conn, mock_cursor = _make_conn_mock({"rowcount": 1})
        mock_pool.connection.return_value = mock_conn

        result = adapter.execute("INSERT INTO t VALUES (%(v)s)", {"v": 1})

        assert result == 1
        mock_cursor.execute.assert_called_once_with(
            "INSERT INTO t VALUES (%(v)s)", {"v": 1}
        )

    def test_execute_propagates_exception(self):
        adapter, mock_pool = _make_adapter()
        mock_conn, mock_cursor = _make_conn_mock()
        mock_cursor.execute.side_effect = Exception("db error")
        mock_pool.connection.return_value = mock_conn

        with pytest.raises(Exception, match="db error"):
            adapter.execute("INSERT INTO t VALUES (1)")

    def test_execute_exits_context_manager_on_exception(self):
        adapter, mock_pool = _make_adapter()
        mock_conn, mock_cursor = _make_conn_mock()
        mock_cursor.execute.side_effect = RuntimeError("boom")
        mock_pool.connection.return_value = mock_conn

        with pytest.raises(RuntimeError):
            adapter.execute("BAD SQL")

        mock_conn.__exit__.assert_called_once()

    def test_execute_raises_when_pool_closed(self):
        adapter, _ = _make_adapter()
        adapter._pool = None

        with pytest.raises(PostgreSQLAdapterError, match="Connection pool is closed"):
            adapter.execute("SELECT 1")

    def test_execute_with_no_params(self):
        adapter, mock_pool = _make_adapter()
        mock_conn, mock_cursor = _make_conn_mock({"rowcount": 0})
        mock_pool.connection.return_value = mock_conn

        result = adapter.execute("DELETE FROM t WHERE 1=0")

        assert result == 0
        mock_cursor.execute.assert_called_once_with("DELETE FROM t WHERE 1=0", None)


# ═══════════════════════════════════════════════════════════════════════════
# query()
# ═══════════════════════════════════════════════════════════════════════════

class TestQuery:
    """Tests for query() — read operations returning all rows."""

    def test_query_returns_rows(self):
        adapter, mock_pool = _make_adapter()
        mock_conn, mock_cursor = _make_conn_mock()
        mock_cursor.fetchall.return_value = [(1, "a"), (2, "b")]
        mock_pool.connection.return_value = mock_conn

        result = adapter.query("SELECT * FROM t")

        assert result == [(1, "a"), (2, "b")]

    def test_query_returns_empty_list(self):
        adapter, mock_pool = _make_adapter()
        mock_conn, mock_cursor = _make_conn_mock()
        mock_cursor.fetchall.return_value = []
        mock_pool.connection.return_value = mock_conn

        result = adapter.query("SELECT * FROM t WHERE 1=0")

        assert result == []

    def test_query_exits_context_manager_on_exception(self):
        adapter, mock_pool = _make_adapter()
        mock_conn, mock_cursor = _make_conn_mock()
        mock_cursor.execute.side_effect = RuntimeError("query error")
        mock_pool.connection.return_value = mock_conn

        with pytest.raises(RuntimeError):
            adapter.query("BAD SQL")

        mock_conn.__exit__.assert_called_once()

    def test_query_raises_when_pool_closed(self):
        adapter, _ = _make_adapter()
        adapter._pool = None

        with pytest.raises(PostgreSQLAdapterError, match="Connection pool is closed"):
            adapter.query("SELECT 1")

    def test_query_with_params(self):
        adapter, mock_pool = _make_adapter()
        mock_conn, mock_cursor = _make_conn_mock()
        mock_cursor.fetchall.return_value = [(1,)]
        mock_pool.connection.return_value = mock_conn

        result = adapter.query("SELECT * FROM t WHERE id=%(id)s", {"id": 1})

        assert result == [(1,)]
        mock_cursor.execute.assert_called_once_with(
            "SELECT * FROM t WHERE id=%(id)s", {"id": 1}
        )


# ═══════════════════════════════════════════════════════════════════════════
# query_one()
# ═══════════════════════════════════════════════════════════════════════════

class TestQueryOne:
    """Tests for query_one() — read operations returning a single row."""

    def test_query_one_returns_single_row(self):
        adapter, mock_pool = _make_adapter()
        mock_conn, mock_cursor = _make_conn_mock()
        mock_cursor.fetchone.return_value = (1, "alice")
        mock_pool.connection.return_value = mock_conn

        result = adapter.query_one("SELECT * FROM t LIMIT 1")

        assert result == (1, "alice")

    def test_query_one_returns_none_when_no_match(self):
        adapter, mock_pool = _make_adapter()
        mock_conn, mock_cursor = _make_conn_mock()
        mock_cursor.fetchone.return_value = None
        mock_pool.connection.return_value = mock_conn

        result = adapter.query_one("SELECT * FROM t WHERE 1=0")

        assert result is None

    def test_query_one_raises_when_pool_closed(self):
        adapter, _ = _make_adapter()
        adapter._pool = None

        with pytest.raises(PostgreSQLAdapterError, match="Connection pool is closed"):
            adapter.query_one("SELECT 1")

    def test_query_one_exits_context_manager_on_exception(self):
        adapter, mock_pool = _make_adapter()
        mock_conn, mock_cursor = _make_conn_mock()
        mock_cursor.execute.side_effect = RuntimeError("err")
        mock_pool.connection.return_value = mock_conn

        with pytest.raises(RuntimeError):
            adapter.query_one("BAD")

        mock_conn.__exit__.assert_called_once()


# ═══════════════════════════════════════════════════════════════════════════
# close()
# ═══════════════════════════════════════════════════════════════════════════

class TestClose:
    """Tests for close() — pool cleanup."""

    def test_close_closes_pool_and_sets_none(self):
        adapter, mock_pool = _make_adapter()
        adapter.close()

        mock_pool.close.assert_called_once()
        assert adapter._pool is None

    def test_close_noop_when_already_none(self):
        adapter, _ = _make_adapter()
        adapter._pool = None
        adapter.close()  # Should not raise
        assert adapter._pool is None
