import asyncio
import unittest
from unittest.mock import patch

from wcloud.catalog import FetchError
from wcloud.monitor import run_source


class Store:
    def __init__(self, **state):
        self.state = {"blocked": False, "next_at": None, "failures": 0, **state}
        self.events = []

    def source(self, product):
        return self.state.copy()

    def success(self, product, items, now):
        self.events.append(("success", now))
        self.state.update(failures=0, blocked=False)

    def failure(self, product, error, now, next_at, blocked):
        self.events.append(("failure", now, next_at, blocked))
        self.state.update(failures=self.state["failures"] + 1, next_at=next_at, blocked=blocked)

    def schedule(self, product, next_at):
        self.state["next_at"] = next_at


class MonitorTests(unittest.IsolatedAsyncioTestCase):
    async def simulate(self, outcomes, *, store=None, resume=False, duration=0, jitter=0):
        store = store or Store()
        stop = asyncio.Event()
        clock = [1000.0]
        calls = []

        class Client:
            async def fetch(self, product):
                calls.append(clock[0])
                clock[0] += duration
                outcome = outcomes.pop(0)
                if not outcomes:
                    stop.set()
                if isinstance(outcome, Exception):
                    raise outcome
                return outcome

        async def wait(event, delay):
            clock[0] += delay
            if resume and store.state["blocked"]:
                store.state.update(blocked=False, next_at=clock[0])
            elif store.state["blocked"]:
                stop.set()

        def uniform(low, high):
            return 1.0 if low == 0.9 else jitter

        with patch("wcloud.monitor.time.time", side_effect=lambda: clock[0]), \
             patch("wcloud.monitor.random.uniform", side_effect=uniform), \
             patch("wcloud.monitor._wait", side_effect=wait):
            await run_source("white", Client(), store, 60, stop)
        return store, calls

    async def test_persisted_schedule_and_no_catchup(self):
        store, calls = await self.simulate([[], []], store=Store(next_at=1100), duration=90)
        self.assertEqual(calls, [1100, 1250])
        self.assertEqual(store.state["next_at"], 1400)

    async def test_jitter_bounds(self):
        for jitter in (-10, 10):
            store, calls = await self.simulate([[], []], jitter=jitter)
            self.assertEqual(calls[1] - calls[0], 60 + jitter)

    async def test_backoff_retry_after_and_recovery(self):
        store, calls = await self.simulate([FetchError("network"), FetchError("rate", retry_after=500), [], []])
        self.assertEqual(calls, [1000, 1120, 1620, 1680])
        self.assertEqual(store.state["failures"], 0)
        store, calls = await self.simulate([FetchError("network"), []], store=Store(failures=100))
        self.assertEqual(calls, [1000, 2800])

    async def test_block_survives_restart_and_manual_resume(self):
        store, calls = await self.simulate([[]], store=Store(blocked=True))
        self.assertEqual(calls, [])
        store, calls = await self.simulate([[]], store=Store(blocked=True), resume=True)
        self.assertEqual(calls, [1001])
        store, calls = await self.simulate([FetchError("blocked", blocked=True), []])
        self.assertEqual(calls, [1000])
        self.assertTrue(store.state["blocked"])
        self.assertIsNone(store.state["next_at"])

    async def test_cancelled_and_stopped_do_not_fetch(self):
        stop = asyncio.Event()
        stop.set()
        await run_source("white", None, None, 60, stop)
        stop.clear()

        class Client:
            async def fetch(self, product):
                raise asyncio.CancelledError

        with self.assertRaises(asyncio.CancelledError):
            await run_source("white", Client(), Store(), 60, stop)

    async def test_blocked_source_does_not_prevent_other_source(self):
        stop = asyncio.Event()
        blocked = Store(blocked=True)
        healthy = Store()
        calls = []

        class Client:
            async def fetch(self, product):
                calls.append(product)
                stop.set()
                return []

        async def wait(event, delay):
            await event.wait()

        with patch("wcloud.monitor._wait", side_effect=wait):
            await asyncio.gather(
                run_source("white", Client(), blocked, 60, stop),
                run_source("rwnode", Client(), healthy, 60, stop),
            )
        self.assertEqual(calls, ["rwnode"])
        self.assertEqual(healthy.events[0][0], "success")
        self.assertEqual(blocked.events, [])
