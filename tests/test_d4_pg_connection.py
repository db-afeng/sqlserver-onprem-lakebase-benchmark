from __future__ import annotations

import unittest

from archs.d4.pg_connection import ConnectionHolder


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class FakeConnection:
    def __init__(self) -> None:
        self.closed = False
        self.close_count = 0

    def close(self) -> None:
        self.closed = True
        self.close_count += 1


class ConnectionHolderTest(unittest.TestCase):
    def holder(self, clock: FakeClock, created: list[FakeConnection]) -> ConnectionHolder[FakeConnection]:
        def connect() -> FakeConnection:
            conn = FakeConnection()
            created.append(conn)
            return conn

        return ConnectionHolder(connect, idle_close_s=45, clock=clock)

    def test_checked_out_connection_is_never_closed_by_idle_path(self) -> None:
        clock = FakeClock()
        created: list[FakeConnection] = []
        holder = self.holder(clock, created)
        lease = holder.checkout()

        clock.advance(100)
        self.assertFalse(holder.close_idle())
        self.assertFalse(lease.conn.closed)

        holder.release(lease)
        self.assertFalse(lease.conn.closed)

    def test_pause_close_waits_until_batch_releases_connection(self) -> None:
        clock = FakeClock()
        created: list[FakeConnection] = []
        holder = self.holder(clock, created)
        lease = holder.checkout()

        self.assertFalse(holder.request_close())
        self.assertFalse(lease.conn.closed)

        holder.release(lease)
        self.assertTrue(lease.conn.closed)

    def test_idle_close_fires_after_threshold(self) -> None:
        clock = FakeClock()
        created: list[FakeConnection] = []
        holder = self.holder(clock, created)
        lease = holder.checkout()
        holder.release(lease)

        clock.advance(44.9)
        self.assertFalse(holder.close_idle())
        self.assertFalse(lease.conn.closed)

        clock.advance(0.1)
        self.assertTrue(holder.close_idle())
        self.assertTrue(lease.conn.closed)


if __name__ == "__main__":
    unittest.main()
