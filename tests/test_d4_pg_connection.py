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
    def __init__(self, *, close_raises: bool = False) -> None:
        self.closed = False
        self.close_count = 0
        self.close_raises = close_raises

    def close(self) -> None:
        self.closed = True
        self.close_count += 1
        if self.close_raises:
            raise RuntimeError("close failed")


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

    def test_discard_closes_current_connection_and_reconnects_next_checkout(self) -> None:
        clock = FakeClock()
        created: list[FakeConnection] = []
        holder = self.holder(clock, created)
        lease = holder.checkout()

        holder.discard(lease)
        self.assertTrue(lease.conn.closed)

        next_lease = holder.checkout()
        self.assertIsNot(next_lease.conn, lease.conn)
        self.assertFalse(next_lease.reused)

    def test_two_connects_race_closes_losing_connection(self) -> None:
        clock = FakeClock()
        created: list[FakeConnection] = []
        holder: ConnectionHolder[FakeConnection]
        first_call = True

        def connect() -> FakeConnection:
            nonlocal first_call
            conn = FakeConnection()
            created.append(conn)
            if first_call:
                first_call = False
                nested = holder.checkout()
                holder.release(nested)
            return conn

        holder = ConnectionHolder(connect, idle_close_s=45, clock=clock)
        lease = holder.checkout()

        self.assertEqual(len(created), 2)
        self.assertTrue(created[0].closed)
        self.assertIs(lease.conn, created[1])
        self.assertTrue(lease.reused)

    def test_close_errors_are_swallowed_on_idle_close(self) -> None:
        clock = FakeClock()
        created: list[FakeConnection] = []

        def connect() -> FakeConnection:
            conn = FakeConnection(close_raises=True)
            created.append(conn)
            return conn

        holder = ConnectionHolder(connect, idle_close_s=45, clock=clock)
        lease = holder.checkout()
        holder.release(lease)

        clock.advance(45)
        self.assertTrue(holder.close_idle())
        self.assertTrue(lease.conn.closed)


if __name__ == "__main__":
    unittest.main()
