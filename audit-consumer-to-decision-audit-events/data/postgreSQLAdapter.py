"""
Generic, configurable PostgreSQL Adapter.

Provides a reusable adapter that manages a connection pool and exposes
standard database operations (execute, query, etc.).  Configuration is
driven by environment variables (via ``app.config``) or an explicit
override dict.

Usage:
    from data.postgreSQLAdapter import PostgreSQLAdapter

    adapter = PostgreSQLAdapter(config_override={"host": "localhost", ...})
    adapter.execute(sql, params)          # INSERT / UPDATE / DELETE
    rows = adapter.query(sql, params)     # SELECT → list of tuples
    row  = adapter.query_one(sql, params) # SELECT → single tuple or None
    adapter.close()
"""

import logging
from typing import Any, Dict, List, Optional, Tuple

import psycopg2
from psycopg2 import pool as pg_pool

logger = logging.getLogger(__name__)


class PostgreSQLAdapterError(Exception):
    """Raised when a PostgreSQL adapter operation fails."""


class PostgreSQLAdapter:
    """
    Generic PostgreSQL adapter backed by a ``SimpleConnectionPool``.

    Configurable properties (via config dict):
        - ``host``             — database hostname (default ``127.0.0.1``)
        - ``port``             — database port (default ``5433``)
        - ``database``         — database name (default ``audit_events``)
        - ``user``             — database user (default ``audit``)
        - ``password``         — database password
        - ``schema``           — PostgreSQL schema / search_path (default ``secgov_audit``)
        - ``minConnections``   — pool minimum connections (default ``1``)
        - ``maxConnections``   — pool maximum connections (default ``5``)
    """

    def __init__(
        self,
        config_override: Optional[Dict[str, Any]] = None,
    ) -> None:
        pg_cfg = self._load_config(config_override)

        pool_kwargs: Dict[str, Any] = dict(
            minconn=pg_cfg.get("minConnections", 1),
            maxconn=pg_cfg.get("maxConnections", 5),
            host=pg_cfg.get("host", "127.0.0.1"),
            port=pg_cfg.get("port", 5433),
            dbname=pg_cfg.get("database", "audit_events"),
            user=pg_cfg.get("user", "audit"),
            password=pg_cfg.get("password", "password"),
        )

        schema = pg_cfg.get("schema", "secgov_audit")
        if schema:
            pool_kwargs["options"] = f'-c search_path={schema}'

        self._pool: Optional[pg_pool.SimpleConnectionPool] = pg_pool.SimpleConnectionPool(
            **pool_kwargs
        )
        logger.info(
            "PostgreSQL adapter initialised — host=%s:%s db=%s schema=%s",
            pg_cfg.get("host"),
            pg_cfg.get("port"),
            pg_cfg.get("database"),
            schema,
        )

    # ── Public interface ─────────────────────────────────────────────────────

    def execute(
        self,
        sql: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> int:
        """
        Execute a write statement (INSERT / UPDATE / DELETE).

        Returns the number of rows affected (``cursor.rowcount``).
        Automatically commits on success and rolls back on failure.
        """
        self._ensure_pool()
        conn = self._pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                rowcount = cur.rowcount
            conn.commit()
            return rowcount
        except Exception:
            conn.rollback()
            raise
        finally:
            self._pool.putconn(conn)

    def query(
        self,
        sql: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> List[Tuple]:
        """
        Execute a read statement and return all rows.

        Returns a list of tuples (empty list if no rows match).
        """
        self._ensure_pool()
        conn = self._pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return cur.fetchall()
        finally:
            self._pool.putconn(conn)

    def query_one(
        self,
        sql: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> Optional[Tuple]:
        """
        Execute a read statement and return a single row (or ``None``).
        """
        self._ensure_pool()
        conn = self._pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return cur.fetchone()
        finally:
            self._pool.putconn(conn)

    def close(self) -> None:
        """Close all connections in the pool."""
        if self._pool is not None:
            self._pool.closeall()
            self._pool = None
            logger.info("PostgreSQL adapter closed.")

    # ── Private helpers ──────────────────────────────────────────────────────

    def _ensure_pool(self) -> None:
        if self._pool is None:
            raise PostgreSQLAdapterError(
                "Connection pool is closed. Create a new PostgreSQLAdapter instance."
            )

    @staticmethod
    def _load_config(
        config_override: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        if config_override is not None:
            return config_override
        try:
            from config.config import get_config
            return get_config().get("postgres", {})
        except ImportError:
            logger.warning(
                "app.config not available; falling back to default PostgreSQL "
                "configuration."
            )
            return {
                "host": "127.0.0.1",
                "port": 5433,
                "database": "audit_events",
                "user": "audit",
                "password": "password",
                "schema": "secgov_audit",
            }
