"""Tests for monotonic Raft timer scheduling."""

import asyncio

import pytest

import json
import sqlite3

from src.config import NodeConfig
from src.fault_tolerance.timers import RaftTimers

from src.ordering.wall_clock import WallClock

from src.common.schemas import (
    NodeRole,
    RpcEnvelope,
    VoteResponse,
)
from src.consensus.election import ElectionController
from src.consensus.state import RaftState
from src.replication.schema import initialize
from src.replication.storage import SQLiteStore

@pytest.fixture
def config(tmp_path):
    return NodeConfig(
        node_id="node1",
        cluster_members={
            "node1": "http://localhost:8001",
            "node2": "http://localhost:8002",
            "node3": "http://localhost:8003",
        },
        db_path=tmp_path / "node1.db",
        heartbeat_interval_ms=150,
        election_timeout_min_ms=750,
        election_timeout_max_ms=1500,
    )


async def unused_callback(token: int) -> None:
    pass


def test_tm01_configured_timer_intervals(config):
    async def scenario():
        timers = RaftTimers(
            config,
            unused_callback,
            unused_callback,
        )

        assert timers._election_min == 0.750
        assert timers._election_max == 1.500
        assert timers._heartbeat_interval == 0.150

        assert timers.closed is False
        assert timers.failure is None
        assert not timers._tasks

    asyncio.run(scenario())


def test_tm01_independent_timeout_selection(config):
    async def scenario():
        values = iter([0.750, 1.125, 1.500])
        calls = []

        def select_delay(lower, upper):
            calls.append((lower, upper))
            return next(values)

        timers = RaftTimers(
            config,
            unused_callback,
            unused_callback,
            random_uniform=select_delay,
        )

        assert timers._select_election_delay() == 0.750
        assert timers._select_election_delay() == 1.125
        assert timers._select_election_delay() == 1.500

        assert calls == [(0.750, 1.500)] * 3

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "invalid_delay",
    [
        0.749,
        1.501,
        float("nan"),
        float("inf"),
        True,
        None,
    ],
)
def test_tm01_invalid_random_selection(config, invalid_delay):
    async def scenario():
        timers = RaftTimers(
            config,
            unused_callback,
            unused_callback,
            random_uniform=lambda lower, upper: invalid_delay,
        )

        with pytest.raises(
            ValueError,
            match="Election delay is outside configured bounds",
        ):
            timers._select_election_delay()

    asyncio.run(scenario())


def test_tm15_independent_scheduler_foundations(config):
    async def scenario():
        first = RaftTimers(
            config,
            unused_callback,
            unused_callback,
            random_uniform=lambda lower, upper: lower,
        )

        second = RaftTimers(
            config,
            unused_callback,
            unused_callback,
            random_uniform=lambda lower, upper: upper,
        )

        assert first._select_election_delay() == 0.750
        assert second._select_election_delay() == 1.500

        assert first._tasks is not second._tasks
        assert first._heartbeat_lock is not second._heartbeat_lock

        assert first.closed is False
        assert second.closed is False

        assert first.failure is None
        assert second.failure is None

    asyncio.run(scenario())


class ControlledSleep:
    """Allow tests to release pending timer waits explicitly."""

    def __init__(self, *, ignore_cancellation=False):
        self.pending = asyncio.Queue()
        self.ignore_cancellation = ignore_cancellation

    async def __call__(self, delay):
        gate = asyncio.get_running_loop().create_future()

        self.pending.put_nowait((delay, gate))

        try:
            await gate
        except asyncio.CancelledError:
            if not self.ignore_cancellation:
                raise

    async def next_wait(self):
        return await asyncio.wait_for(
            self.pending.get(),
            timeout=2,
        )


async def finish_tasks(*tasks):
    """Wait for task completion, including normal cancellation."""

    return await asyncio.wait_for(
        asyncio.gather(
            *tasks,
            return_exceptions=True,
        ),
        timeout=2,
    )


# Election timeout scheduling


def test_tm02_election_expires_once(config):
    async def scenario():
        calls = []
        sleeper = ControlledSleep()

        async def on_timeout(token):
            calls.append(token)

        timers = RaftTimers(
            config,
            on_timeout,
            unused_callback,
            sleep=sleeper,
        )

        timers.reset_election(17)
        task = timers._election_task

        delay, gate = await sleeper.next_wait()

        assert 0 <= delay <= 1.500
        assert calls == []

        gate.set_result(None)

        await asyncio.wait_for(task, timeout=2)

        assert calls == [17]
        assert timers._election_task is None

        await asyncio.sleep(0)

        assert not timers._tasks
        assert sleeper.pending.empty()

    asyncio.run(scenario())


@pytest.mark.parametrize("replacement_token", [10, 20])
def test_tm03_tm10_reset_invalidates_generation(
    config,
    replacement_token,
):
    async def scenario():
        calls = []

        # Simulate an obsolete waiting task that ignores cancellation.
        sleeper = ControlledSleep(
            ignore_cancellation=True,
        )

        async def on_timeout(token):
            calls.append(token)

        timers = RaftTimers(
            config,
            on_timeout,
            unused_callback,
            sleep=sleeper,
        )

        timers.reset_election(10)

        old_task = timers._election_task
        await sleeper.next_wait()

        timers.reset_election(replacement_token)

        new_task = timers._election_task
        _, new_gate = await sleeper.next_wait()

        await asyncio.wait_for(old_task, timeout=2)

        assert calls == []
        assert new_task is not old_task

        new_gate.set_result(None)

        await asyncio.wait_for(new_task, timeout=2)

        assert calls == [replacement_token]
        assert timers.failure is None

    asyncio.run(scenario())


def test_tm04_multiple_election_resets(config):
    async def scenario():
        calls = []
        sleeper = ControlledSleep()
        tasks = []

        async def on_timeout(token):
            calls.append(token)

        timers = RaftTimers(
            config,
            on_timeout,
            unused_callback,
            sleep=sleeper,
        )

        for token in (1, 2, 3, 4):
            timers.reset_election(token)

            tasks.append(timers._election_task)

            _, gate = await sleeper.next_wait()

        await finish_tasks(*tasks[:-1])

        assert all(
            task.cancelled()
            for task in tasks[:-1]
        )

        assert calls == []

        gate.set_result(None)

        await asyncio.wait_for(tasks[-1], timeout=2)

        assert calls == [4]
        assert timers.failure is None

    asyncio.run(scenario())


def test_tm05_cancel_election(config):
    async def scenario():
        calls = []
        sleeper = ControlledSleep()

        async def on_timeout(token):
            calls.append(token)

        timers = RaftTimers(
            config,
            on_timeout,
            unused_callback,
            sleep=sleeper,
        )

        timers.reset_election(1)

        task = timers._election_task
        _, gate = await sleeper.next_wait()

        timers.cancel_election()
        timers.cancel_election()

        await finish_tasks(task)

        assert task.cancelled()
        assert gate.cancelled()
        assert calls == []
        assert timers._election_task is None
        assert timers.failure is None

    asyncio.run(scenario())


def test_tm12_callback_can_reset_election(config):
    async def scenario():
        calls = []
        sleeper = ControlledSleep()
        first_entered = asyncio.Event()
        allow_first_finish = asyncio.Event()

        async def on_timeout(token):
            calls.append(("started", token))

            if token == 1:
                timers.reset_election(2)

                first_entered.set()

                await allow_first_finish.wait()

            calls.append(("finished", token))

        timers = RaftTimers(
            config,
            on_timeout,
            unused_callback,
            sleep=sleeper,
        )

        timers.reset_election(1)

        first_task = timers._election_task
        _, first_gate = await sleeper.next_wait()

        first_gate.set_result(None)

        await asyncio.wait_for(
            first_entered.wait(),
            timeout=2,
        )

        second_task = timers._election_task
        _, second_gate = await sleeper.next_wait()

        assert not first_task.done()
        assert first_task in timers._tasks
        assert second_task is not first_task

        second_gate.set_result(None)

        await asyncio.wait_for(second_task, timeout=2)

        assert calls == [
            ("started", 1),
            ("started", 2),
            ("finished", 2),
        ]

        allow_first_finish.set()

        await asyncio.wait_for(first_task, timeout=2)

        assert calls == [
            ("started", 1),
            ("started", 2),
            ("finished", 2),
            ("finished", 1),
        ]

        assert not first_task.cancelled()
        assert timers.failure is None

    asyncio.run(scenario())


def test_tm15_election_schedulers_are_independent(config):
    async def scenario():
        calls = []

        first_sleep = ControlledSleep()
        second_sleep = ControlledSleep()

        async def first_callback(token):
            calls.append(("first", token))

        async def second_callback(token):
            calls.append(("second", token))

        first = RaftTimers(
            config,
            first_callback,
            unused_callback,
            sleep=first_sleep,
        )

        second = RaftTimers(
            config,
            second_callback,
            unused_callback,
            sleep=second_sleep,
        )

        first.reset_election(1)
        second.reset_election(2)

        first_task = first._election_task
        second_task = second._election_task

        await first_sleep.next_wait()

        _, second_gate = await second_sleep.next_wait()

        first.cancel_election()

        await finish_tasks(first_task)

        assert first_task.cancelled()
        assert not second_task.done()

        second_gate.set_result(None)

        await asyncio.wait_for(second_task, timeout=2)

        assert calls == [("second", 2)]
        assert first.failure is None
        assert second.failure is None

    asyncio.run(scenario())


# Heartbeat scheduling


def test_tm06_periodic_heartbeat_triggers(config):
    async def scenario():
        calls = []
        sleeper = ControlledSleep()

        async def on_heartbeat(token):
            calls.append(token)

        timers = RaftTimers(
            config,
            unused_callback,
            on_heartbeat,
            sleep=sleeper,
        )

        timers.schedule_heartbeat(11)

        task = timers._heartbeat_task

        for expected_count in (1, 2, 3):
            delay, gate = await sleeper.next_wait()

            assert delay == 0.150
            assert len(calls) == expected_count - 1

            gate.set_result(None)

        # The next pending wait proves the third callback finished.
        delay, _ = await sleeper.next_wait()

        assert delay == 0.150
        assert calls == [11, 11, 11]

        timers.cancel_heartbeat()

        await finish_tasks(task)

        assert task.cancelled()
        assert timers.failure is None

    asyncio.run(scenario())


@pytest.mark.parametrize("replacement_token", [5, 9])
def test_tm07_repeated_heartbeat_scheduling(
    config,
    replacement_token,
):
    async def scenario():
        calls = []
        sleeper = ControlledSleep()

        async def on_heartbeat(token):
            calls.append(token)

        timers = RaftTimers(
            config,
            unused_callback,
            on_heartbeat,
            sleep=sleeper,
        )

        timers.schedule_heartbeat(5)

        old_task = timers._heartbeat_task
        _, old_gate = await sleeper.next_wait()

        timers.schedule_heartbeat(replacement_token)

        new_task = timers._heartbeat_task

        _, new_gate = await sleeper.next_wait()

        await finish_tasks(old_task)

        assert old_task.cancelled()
        assert old_gate.cancelled()
        assert new_task is not old_task
        assert calls == []

        new_gate.set_result(None)

        await sleeper.next_wait()

        assert calls == [replacement_token]

        timers.cancel_heartbeat()

        await finish_tasks(new_task)

        assert new_task.cancelled()
        assert timers.failure is None

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "restart_inside_callback",
    [False, True],
)
def test_tm08_slow_heartbeat_does_not_overlap(
    config,
    restart_inside_callback,
):
    async def scenario():
        sleeper = ControlledSleep()

        first_entered = asyncio.Event()
        allow_first_finish = asyncio.Event()

        calls = []
        active_callbacks = 0
        maximum_active = 0

        async def on_heartbeat(token):
            nonlocal active_callbacks
            nonlocal maximum_active

            active_callbacks += 1

            maximum_active = max(
                maximum_active,
                active_callbacks,
            )

            calls.append(("started", token))

            try:
                if token == 1:
                    if restart_inside_callback:
                        timers.schedule_heartbeat(2)

                    first_entered.set()

                    await allow_first_finish.wait()

                calls.append(("finished", token))

            finally:
                active_callbacks -= 1

        timers = RaftTimers(
            config,
            unused_callback,
            on_heartbeat,
            sleep=sleeper,
        )

        timers.schedule_heartbeat(1)

        first_task = timers._heartbeat_task

        _, first_gate = await sleeper.next_wait()

        first_gate.set_result(None)

        await asyncio.wait_for(
            first_entered.wait(),
            timeout=2,
        )

        if not restart_inside_callback:
            timers.schedule_heartbeat(2)

        second_task = timers._heartbeat_task

        # Allow the replacement task to reach the heartbeat lock.
        await asyncio.sleep(0)
        await asyncio.sleep(0)

        assert first_task is not second_task
        assert not first_task.done()
        assert not second_task.done()

        assert first_task in timers._tasks
        assert active_callbacks == 1

        # A replacement cannot begin its interval while the
        # previous heartbeat callback still owns the lock.
        assert sleeper.pending.empty()

        assert calls == [
            ("started", 1),
        ]

        allow_first_finish.set()

        await asyncio.wait_for(first_task, timeout=2)

        delay, second_gate = await sleeper.next_wait()

        assert delay == 0.150
        assert calls == [
            ("started", 1),
            ("finished", 1),
        ]

        second_gate.set_result(None)

        # The next full interval is required after callback 2.
        delay, _ = await sleeper.next_wait()

        assert delay == 0.150

        assert calls == [
            ("started", 1),
            ("finished", 1),
            ("started", 2),
            ("finished", 2),
        ]

        assert maximum_active == 1
        assert active_callbacks == 0
        assert not first_task.cancelled()

        timers.cancel_heartbeat()

        await finish_tasks(second_task)

        assert second_task.cancelled()
        assert timers.failure is None

    asyncio.run(scenario())


def test_tm09_cancel_pending_heartbeat(config):
    async def scenario():
        calls = []
        sleeper = ControlledSleep()

        async def on_heartbeat(token):
            calls.append(token)

        timers = RaftTimers(
            config,
            unused_callback,
            on_heartbeat,
            sleep=sleeper,
        )

        timers.schedule_heartbeat(3)

        task = timers._heartbeat_task
        _, gate = await sleeper.next_wait()

        timers.cancel_heartbeat()
        timers.cancel_heartbeat()

        await finish_tasks(task)

        assert task.cancelled()
        assert gate.cancelled()
        assert calls == []

        assert timers._heartbeat_task is None
        assert timers.failure is None

    asyncio.run(scenario())


def test_tm09_cancel_during_active_heartbeat(config):
    async def scenario():
        sleeper = ControlledSleep()

        entered = asyncio.Event()
        allow_finish = asyncio.Event()

        calls = []

        async def on_heartbeat(token):
            calls.append(("started", token))

            entered.set()

            await allow_finish.wait()

            calls.append(("finished", token))

        timers = RaftTimers(
            config,
            unused_callback,
            on_heartbeat,
            sleep=sleeper,
        )

        timers.schedule_heartbeat(7)

        task = timers._heartbeat_task
        _, gate = await sleeper.next_wait()

        gate.set_result(None)

        await asyncio.wait_for(
            entered.wait(),
            timeout=2,
        )

        timers.cancel_heartbeat()

        assert not task.done()
        assert task in timers._tasks
        assert timers._heartbeat_task is None

        allow_finish.set()

        await asyncio.wait_for(task, timeout=2)

        assert not task.cancelled()

        assert calls == [
            ("started", 7),
            ("finished", 7),
        ]

        assert sleeper.pending.empty()
        assert timers._heartbeat_task is None
        assert timers.failure is None

    asyncio.run(scenario())


# Clock-skew isolation


def test_tm11_wall_clock_skew_does_not_change_timers(config):
    async def scenario():
        wall_clock = WallClock(
            time_source=lambda: 1000.0
        )

        loop = asyncio.get_running_loop()

        heartbeat_times = []
        election_times = []

        election_done = asyncio.Event()

        async def on_timeout(token):
            election_times.append(
                (token, loop.time())
            )

            election_done.set()

        async def on_heartbeat(token):
            heartbeat_times.append(
                (token, loop.time())
            )

            wall_clock.set_offset(-3600000)

            timers.cancel_heartbeat()

        timers = RaftTimers(
            config,
            on_timeout,
            on_heartbeat,
            random_uniform=lambda lower, upper: lower,
        )

        try:
            started = loop.time()

            timers.reset_election(10)
            timers.schedule_heartbeat(20)

            # Simulate the application clock jumping forward.
            wall_clock.set_offset(3600000)

            assert wall_clock.now() == 4600.0

            await asyncio.wait_for(
                election_done.wait(),
                timeout=4,
            )

            # The heartbeat callback moved the clock backward.
            assert wall_clock.now() == -2600.0

            assert len(heartbeat_times) == 1
            assert len(election_times) == 1

            heartbeat_token, heartbeat_time = (
                heartbeat_times[0]
            )

            election_token, election_time = (
                election_times[0]
            )

            assert heartbeat_token == 20
            assert election_token == 10

            # Allow for event-loop timer resolution.
            assert heartbeat_time - started >= 0.125
            assert election_time - started >= 0.725

            assert heartbeat_time < election_time
            assert timers.failure is None

        finally:
            await timers.stop()

    asyncio.run(scenario())


# Graceful scheduler lifecycle


def test_tm13_stop_pending_timers(config):
    async def scenario():
        calls = []
        sleeper = ControlledSleep()

        async def callback(token):
            calls.append(token)

        timers = RaftTimers(
            config,
            callback,
            callback,
            sleep=sleeper,
        )

        timers.reset_election(1)

        election_task = timers._election_task
        _, election_gate = await sleeper.next_wait()

        timers.schedule_heartbeat(2)

        heartbeat_task = timers._heartbeat_task
        _, heartbeat_gate = await sleeper.next_wait()

        await timers.stop()
        await timers.stop()

        assert timers.closed is True
        assert timers.failure is None

        assert election_task.cancelled()
        assert heartbeat_task.cancelled()

        assert election_gate.cancelled()
        assert heartbeat_gate.cancelled()

        assert not timers._tasks
        assert timers._election_task is None
        assert timers._heartbeat_task is None
        assert calls == []

        with pytest.raises(
            RuntimeError,
            match="Timer scheduler is closed",
        ):
            timers.reset_election(3)

        with pytest.raises(
            RuntimeError,
            match="Timer scheduler is closed",
        ):
            timers.schedule_heartbeat(4)

    asyncio.run(scenario())


def test_tm13_stop_active_and_replacement_tasks(config):
    async def scenario():
        sleeper = ControlledSleep()

        election_entered = asyncio.Event()
        heartbeat_entered = asyncio.Event()

        election_finished = asyncio.Event()
        heartbeat_finished = asyncio.Event()

        blocker = asyncio.Event()

        async def on_timeout(token):
            election_entered.set()

            try:
                await blocker.wait()
            finally:
                election_finished.set()

        async def on_heartbeat(token):
            heartbeat_entered.set()

            try:
                await blocker.wait()
            finally:
                heartbeat_finished.set()

        timers = RaftTimers(
            config,
            on_timeout,
            on_heartbeat,
            sleep=sleeper,
        )

        timers.reset_election(1)

        election_task = timers._election_task

        _, gate = await sleeper.next_wait()

        gate.set_result(None)

        await asyncio.wait_for(
            election_entered.wait(),
            timeout=2,
        )

        timers.schedule_heartbeat(2)

        heartbeat_task = timers._heartbeat_task

        _, gate = await sleeper.next_wait()

        gate.set_result(None)

        await asyncio.wait_for(
            heartbeat_entered.wait(),
            timeout=2,
        )

        timers.reset_election(3)

        next_election = timers._election_task

        await sleeper.next_wait()

        timers.schedule_heartbeat(4)

        next_heartbeat = timers._heartbeat_task

        assert len(timers._tasks) == 4

        await asyncio.wait_for(
            timers.stop(),
            timeout=2,
        )

        assert election_finished.is_set()
        assert heartbeat_finished.is_set()

        assert all(
            task.cancelled()
            for task in (
                election_task,
                heartbeat_task,
                next_election,
                next_heartbeat,
            )
        )

        assert timers.closed is True
        assert timers.failure is None
        assert not timers._tasks

    asyncio.run(scenario())


def test_tm13_concurrent_stop_survives_caller_cancellation(
    config,
):
    async def scenario():
        sleeper = ControlledSleep()

        entered = asyncio.Event()
        cleanup_started = asyncio.Event()
        allow_cleanup = asyncio.Event()
        cleanup_finished = asyncio.Event()

        async def on_timeout(token):
            entered.set()

            try:
                await asyncio.Event().wait()

            except asyncio.CancelledError:
                cleanup_started.set()

                await allow_cleanup.wait()

                cleanup_finished.set()

                raise

        timers = RaftTimers(
            config,
            on_timeout,
            unused_callback,
            sleep=sleeper,
        )

        timers.reset_election(1)

        _, gate = await sleeper.next_wait()

        gate.set_result(None)

        await asyncio.wait_for(
            entered.wait(),
            timeout=2,
        )

        first_stop = asyncio.create_task(
            timers.stop()
        )

        await asyncio.wait_for(
            cleanup_started.wait(),
            timeout=2,
        )

        second_stop = asyncio.create_task(
            timers.stop()
        )

        await asyncio.sleep(0)

        assert timers.closed is True

        assert not first_stop.done()
        assert not second_stop.done()

        first_stop.cancel()

        with pytest.raises(asyncio.CancelledError):
            await first_stop

        assert not timers._shutdown_task.cancelled()

        allow_cleanup.set()

        await asyncio.wait_for(
            second_stop,
            timeout=2,
        )

        assert cleanup_finished.is_set()
        assert timers.failure is None
        assert not timers._tasks

        await timers.stop()

    asyncio.run(scenario())


def test_tm13_callback_cannot_stop_own_scheduler(config):
    async def scenario():
        sleeper = ControlledSleep()
        calls = []

        async def on_timeout(token):
            with pytest.raises(
                RuntimeError,
                match="Timer callbacks cannot stop",
            ):
                await timers.stop()

            calls.append(token)

        timers = RaftTimers(
            config,
            on_timeout,
            unused_callback,
            sleep=sleeper,
        )

        timers.reset_election(1)

        task = timers._election_task

        _, gate = await sleeper.next_wait()

        gate.set_result(None)

        await asyncio.wait_for(task, timeout=2)

        assert calls == [1]
        assert timers.closed is False
        assert timers.failure is None

        await timers.stop()

        assert timers.closed is True
        assert not timers._tasks

    asyncio.run(scenario())


# Observable scheduler failures


@pytest.mark.parametrize(
    "failed_timer",
    ["election", "heartbeat"],
)
def test_tm14_callback_failure_invalidates_scheduler(
    config,
    failed_timer,
):
    async def scenario():
        sleeper = ControlledSleep()
        reports = []
        successful_calls = []

        loop = asyncio.get_running_loop()

        loop.set_exception_handler(
            lambda _, context: reports.append(context)
        )

        error = RuntimeError(
            "Simulated callback failure"
        )

        async def failing_callback(token):
            raise error

        async def successful_callback(token):
            successful_calls.append(token)

        timers = RaftTimers(
            config,
            (
                failing_callback
                if failed_timer == "election"
                else successful_callback
            ),
            (
                failing_callback
                if failed_timer == "heartbeat"
                else successful_callback
            ),
            sleep=sleeper,
        )

        timers.reset_election(1)

        election_task = timers._election_task
        _, election_gate = await sleeper.next_wait()

        timers.schedule_heartbeat(2)

        heartbeat_task = timers._heartbeat_task
        _, heartbeat_gate = await sleeper.next_wait()

        if failed_timer == "election":
            failed_task = election_task
            other_task = heartbeat_task
            failed_gate = election_gate
        else:
            failed_task = heartbeat_task
            other_task = election_task
            failed_gate = heartbeat_gate

        failed_gate.set_result(None)

        with pytest.raises(
            RuntimeError,
            match="Simulated callback failure",
        ):
            await asyncio.wait_for(
                failed_task,
                timeout=2,
            )

        await finish_tasks(other_task)

        assert other_task.cancelled()
        assert successful_calls == []

        assert timers.failure is error
        assert timers.closed is False

        assert timers._election_task is None
        assert timers._heartbeat_task is None

        assert len(reports) == 1
        assert reports[0]["exception"] is error

        with pytest.raises(
            RuntimeError,
            match="Timer scheduler has failed",
        ):
            timers.reset_election(3)

        with pytest.raises(
            RuntimeError,
            match="Timer scheduler has failed",
        ):
            timers.schedule_heartbeat(4)

        await timers.stop()

        assert timers.closed is True
        assert timers.failure is error
        assert not timers._tasks

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "failed_timer",
    ["election", "heartbeat"],
)
def test_tm14_wait_failure_is_observable(config, failed_timer):
    async def scenario():
        reports = []

        loop = asyncio.get_running_loop()

        loop.set_exception_handler(
            lambda _, context: reports.append(context)
        )

        error = RuntimeError("Simulated timer wait failure")

        async def failing_sleep(delay):
            raise error

        timers = RaftTimers(
            config,
            unused_callback,
            unused_callback,
            sleep=failing_sleep,
        )

        if failed_timer == "election":
            timers.reset_election(1)
            task = timers._election_task
        else:
            timers.schedule_heartbeat(1)
            task = timers._heartbeat_task

        with pytest.raises(
            RuntimeError,
            match="Simulated timer wait failure",
        ):
            await asyncio.wait_for(task, timeout=2)

        assert timers.failure is error
        assert len(reports) == 1
        assert reports[0]["exception"] is error

        assert timers._election_task is None
        assert timers._heartbeat_task is None

        await timers.stop()

        assert timers.closed is True
        assert not timers._tasks

    asyncio.run(scenario())


def test_tm15_heartbeat_schedulers_are_independent(config):
    async def scenario():
        calls = []

        first_sleep = ControlledSleep()
        second_sleep = ControlledSleep()

        async def first_callback(token):
            calls.append(("first", token))

        async def second_callback(token):
            calls.append(("second", token))

        first = RaftTimers(
            config,
            unused_callback,
            first_callback,
            sleep=first_sleep,
        )

        second = RaftTimers(
            config,
            unused_callback,
            second_callback,
            sleep=second_sleep,
        )

        first.schedule_heartbeat(1)
        second.schedule_heartbeat(2)

        first_task = first._heartbeat_task
        second_task = second._heartbeat_task

        await first_sleep.next_wait()

        _, second_gate = await second_sleep.next_wait()

        await first.stop()

        assert first.closed is True
        assert first_task.cancelled()

        assert second.closed is False
        assert not second_task.done()

        second_gate.set_result(None)

        await second_sleep.next_wait()

        assert calls == [("second", 2)]

        await second.stop()

        assert not first._tasks
        assert not second._tasks

        assert first.failure is None
        assert second.failure is None

    asyncio.run(scenario())


# Election controller component integration


class ElectionVoteTransport:
    """Provide deterministic peer votes for component tests."""

    def __init__(self, successful_term):
        self.successful_term = successful_term
        self.calls = []

    async def call(self, peer_id, rpc, payload):
        assert rpc == "vote"

        self.calls.append(
            (peer_id, payload.term, payload.candidate_id)
        )

        return RpcEnvelope[VoteResponse](
            message_id=f"vote-{peer_id}-{payload.term}",
            sender_id=peer_id,
            lamport=0,
            payload=VoteResponse(
                term=payload.term,
                vote_granted=(
                    payload.term >= self.successful_term
                ),
            ),
        )


@pytest.mark.parametrize("successful_term", [1, 2])
def test_integration_election_controller_and_timers(
    config,
    successful_term,
):
    async def scenario():
        db = sqlite3.connect(
            config.db_path,
            isolation_level=None,
        )

        try:
            initialize(db)

            storage = SQLiteStore(db)

            state = RaftState(
                config.node_id,
                storage,
            )

            state.restore(storage.load())

            transport = ElectionVoteTransport(
                successful_term
            )

            sleeper = ControlledSleep()

            heartbeat_calls = []

            async def on_timeout(token):
                await controller.on_timeout(token)

            async def on_heartbeat(token):
                heartbeat_calls.append(token)

                timers.cancel_heartbeat()

            timers = RaftTimers(
                config,
                on_timeout,
                on_heartbeat,
                random_uniform=lambda lower, upper: lower,
                sleep=sleeper,
            )

            controller = ElectionController(
                config=config,
                state=state,
                storage=storage,
                transport=transport,
                timers=timers,
            )

            try:
                assert state.role == NodeRole.FOLLOWER
                assert state.current_term == 0

                await controller.arm_election()

                for expected_term in range(
                    1,
                    successful_term + 1,
                ):
                    election_task = timers._election_task

                    assert election_task is not None

                    _, election_gate = (
                        await sleeper.next_wait()
                    )

                    election_gate.set_result(None)

                    await asyncio.wait_for(
                        election_task,
                        timeout=3,
                    )

                    assert (
                        state.current_term == expected_term
                    )

                    assert (
                        storage.load().current_term
                        == expected_term
                    )

                    assert (
                        storage.load().voted_for
                        == config.node_id
                    )

                    if expected_term < successful_term:
                        # Failed election must leave a retry
                        # timeout available for the next term.
                        assert state.role != NodeRole.LEADER

                        assert (
                            timers._election_task is not None
                        )

                        assert state.last_log_index == 0

                assert state.role == NodeRole.LEADER

                assert (
                    state.current_term == successful_term
                )

                assert state.leader_id == config.node_id
                assert state.available is True

                # Election scheduling ends after promotion.
                assert timers._election_task is None

                assert timers._heartbeat_task is not None
                assert controller.heartbeat_token is not None

                # Verify durable current-term NOOP entry.
                snapshot = storage.load()

                assert snapshot.last_log_index == 1
                assert snapshot.last_log_term == successful_term
                assert snapshot.commit_index == 0
                assert snapshot.last_applied == 0

                row = db.execute(
                    """
                    SELECT term, command_json
                    FROM raft_log
                    WHERE log_index = 1
                    """
                ).fetchone()

                assert row is not None
                assert row[0] == successful_term

                assert json.loads(row[1])["type"] == "NOOP"

                assert all(
                    candidate_id == config.node_id
                    for _, _, candidate_id in transport.calls
                )

                assert {
                    term
                    for _, term, _ in transport.calls
                } == set(
                    range(1, successful_term + 1)
                )

                # Ignore obsolete waits cancelled by promotion.
                while True:
                    delay, heartbeat_gate = (
                        await sleeper.next_wait()
                    )

                    if not heartbeat_gate.done():
                        break

                assert delay == 0.150

                heartbeat_task = timers._heartbeat_task

                expected_token = controller.heartbeat_token

                heartbeat_gate.set_result(None)

                await asyncio.wait_for(
                    heartbeat_task,
                    timeout=3,
                )

                assert heartbeat_calls == [expected_token]

                assert timers._heartbeat_task is None
                assert timers.failure is None

            finally:
                await timers.stop()

            assert timers.closed is True
            assert not timers._tasks

        finally:
            db.close()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "failed_timer",
    ["election", "heartbeat"],
)
@pytest.mark.parametrize(
    "mode",
    ["raise", "self_cancel", "pending_cancel"],
)
def test_audit_unexpected_task_cancellation(
    config,
    failed_timer,
    mode,
):
    async def scenario():
        sleeper = ControlledSleep()
        reports = []

        loop = asyncio.get_running_loop()

        loop.set_exception_handler(
            lambda _, context: reports.append(context)
        )

        async def callback(token):
            if mode == "raise":
                raise asyncio.CancelledError(
                    "Unexpected cancellation"
                )

            asyncio.current_task().cancel()

        timers = RaftTimers(
            config,
            (
                callback
                if failed_timer == "election"
                else unused_callback
            ),
            (
                callback
                if failed_timer == "heartbeat"
                else unused_callback
            ),
            sleep=sleeper,
        )

        try:
            timers.reset_election(1)

            election_task = timers._election_task

            _, election_gate = await sleeper.next_wait()

            timers.schedule_heartbeat(2)

            heartbeat_task = timers._heartbeat_task

            _, heartbeat_gate = await sleeper.next_wait()

            if failed_timer == "election":
                failed_task = election_task
                other_task = heartbeat_task
                gate = election_gate
            else:
                failed_task = heartbeat_task
                other_task = election_task
                gate = heartbeat_gate

            if mode == "pending_cancel":
                failed_task.cancel()
            else:
                gate.set_result(None)

            await finish_tasks(
                failed_task,
                other_task,
            )

            assert isinstance(
                timers.failure,
                RuntimeError,
            )

            assert (
                "cancelled unexpectedly"
                in str(timers.failure)
            )

            assert other_task.cancelled()

            assert len(reports) == 1
            assert reports[0]["exception"] is timers.failure

            assert timers._election_task is None
            assert timers._heartbeat_task is None

            with pytest.raises(
                RuntimeError,
                match="scheduler has failed",
            ):
                timers.reset_election(3)

            with pytest.raises(
                RuntimeError,
                match="scheduler has failed",
            ):
                timers.schedule_heartbeat(4)

        finally:
            await timers.stop()

        assert not timers._tasks
        assert not timers._expected_cancellations

    asyncio.run(scenario())
