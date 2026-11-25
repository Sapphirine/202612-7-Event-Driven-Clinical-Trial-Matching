"""A small read-only PostgreSQL connection pool (psycopg 3, no extra dependency).

Every connection is opened with ``default_transaction_read_only = on`` and a statement timeout,
so the web API cannot write even by mistake. FastAPI runs sync endpoints in a thread pool;
connections are handed out one per request and returned afterwards.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager
from typing import Iterator

import psycopg
from psycopg.rows import dict_row


class DatabaseUnavailable(RuntimeError):
    pass


class Pool:
    def __init__(self, dsn: str, size: int = 8, statement_timeout_ms: int = 5000, connect_timeout: int = 3):
        self._dsn = dsn
        self._size = size
        self._opts = f"-c default_transaction_read_only=on -c statement_timeout={int(statement_timeout_ms)}"
        self._connect_timeout = connect_timeout
        self._idle: list[psycopg.Connection] = []
        self._lock = threading.Lock()
        self._sem = threading.BoundedSemaphore(size)

    def _new(self) -> psycopg.Connection:
        try:
            return psycopg.connect(self._dsn, options=self._opts, autocommit=True, row_factory=dict_row,
                                   connect_timeout=self._connect_timeout)
        except psycopg.OperationalError as e:
            # the message can contain the host but never the password; keep it short anyway
            raise DatabaseUnavailable("PostgreSQL is not reachable") from e

    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection]:
        if not self._sem.acquire(timeout=10):
            raise DatabaseUnavailable("no free database connection")
        conn = None
        try:
            with self._lock:
                while self._idle and conn is None:
                    c = self._idle.pop()
                    if c.closed or c.broken:
                        continue
                    conn = c
            if conn is None:
                conn = self._new()
            try:
                yield conn
            finally:
                if (not conn.closed and not conn.broken
                        and conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE):
                    with self._lock:
                        self._idle.append(conn)
                else:
                    conn.close()
        finally:
            self._sem.release()

    def close(self) -> None:
        with self._lock:
            for c in self._idle:
                c.close()
            self._idle.clear()
