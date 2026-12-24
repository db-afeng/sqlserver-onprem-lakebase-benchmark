"""Thread-safe holder for D4's driver-side psycopg connection."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol, TypeVar


class ClosableConnection(Protocol):
    def close(self) -> None: ...


ConnT = TypeVar("ConnT", bound=ClosableConnection)


@dataclass(frozen=True)
class ConnectionLease[ConnT: ClosableConnection]:
    conn: ConnT
    reused: bool


class ConnectionHolder[ConnT: ClosableConnection]:
    """Owns one reusable connection without ever closing it while checked out."""

    def __init__(
        self,
        connect: Callable[[], ConnT],
        *,
        idle_close_s: float = 45.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._connect = connect
        self._idle_close_s = idle_close_s
        self._clock = clock
        self._lock = threading.Lock()
        self._conn: ConnT | None = None
        self._in_use = False
        self._last_used: float | None = None
        self._close_requested = False

    def _close_best_effort(self, conn: ConnT) -> None:
        try:
            conn.close()
        except Exception:  # noqa: BLE001, S110 - cleanup must not crash the driver.
            pass

    def checkout(self) -> ConnectionLease[ConnT]:
        while True:
            with self._lock:
                if self._conn is not None:
                    self._in_use = True
                    self._last_used = self._clock()
                    return ConnectionLease(self._conn, reused=True)

            conn = self._connect()
            close_conn: ConnT | None = None
            with self._lock:
                if self._conn is None:
                    self._conn = conn
                    self._in_use = True
                    self._last_used = self._clock()
                    self._close_requested = False
                    return ConnectionLease(conn, reused=False)
                close_conn = conn

            self._close_best_effort(close_conn)

    def release(self, lease: ConnectionLease[ConnT]) -> None:
        close_conn: ConnT | None = None
        with self._lock:
            if self._conn is lease.conn:
                self._in_use = False
                self._last_used = self._clock()
                if self._close_requested:
                    close_conn = self._conn
                    self._conn = None
                    self._last_used = None
                    self._close_requested = False
        if close_conn is not None:
            self._close_best_effort(close_conn)

    def discard(self, lease: ConnectionLease[ConnT]) -> None:
        close_conn: ConnT | None = None
        with self._lock:
            if self._conn is lease.conn:
                close_conn = self._conn
                self._conn = None
                self._in_use = False
                self._last_used = None
                self._close_requested = False
        if close_conn is not None:
            self._close_best_effort(close_conn)

    def close_idle(self) -> bool:
        close_conn: ConnT | None = None
        now = self._clock()
        with self._lock:
            if (
                self._conn is not None
                and not self._in_use
                and self._last_used is not None
                and now - self._last_used >= self._idle_close_s
            ):
                close_conn = self._conn
                self._conn = None
                self._last_used = None
                self._close_requested = False
        if close_conn is not None:
            self._close_best_effort(close_conn)
            return True
        return False

    def request_close(self) -> bool:
        close_conn: ConnT | None = None
        with self._lock:
            if self._conn is None:
                return False
            if self._in_use:
                self._close_requested = True
                return False
            close_conn = self._conn
            self._conn = None
            self._last_used = None
            self._close_requested = False
        self._close_best_effort(close_conn)
        return True
