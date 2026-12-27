"""Monotonic election and heartbeat scheduling for Raft nodes."""

import asyncio
import random
from collections.abc import Awaitable, Callable

from src.config import NodeConfig


TimerCallback = Callable[[int], Awaitable[None]]
RandomSelector = Callable[[float, float], float]
SleepFunction = Callable[[float], Awaitable[None]]


class RaftTimers:
    """Manage independent election and heartbeat timers for one node.

    Construct and operate this scheduler within the same asyncio event loop.
    """

    def __init__(
        self,
        config: NodeConfig,
        on_timeout: TimerCallback,
        on_heartbeat: TimerCallback,
        *,
        random_uniform: RandomSelector | None = None,
        sleep: SleepFunction | None = None,
    ) -> None:
        if not callable(on_timeout):
            raise TypeError("Election callback must be callable")

        if not callable(on_heartbeat):
            raise TypeError("Heartbeat callback must be callable")

        if random_uniform is not None and not callable(random_uniform):
            raise TypeError("Random selector must be callable")

        if sleep is not None and not callable(sleep):
            raise TypeError("Sleep function must be callable")

        self._loop = asyncio.get_running_loop()

        self._on_timeout = on_timeout
        self._on_heartbeat = on_heartbeat

        # Convert configured milliseconds to seconds.
        self._election_min = config.election_timeout_min_ms / 1000
        self._election_max = config.election_timeout_max_ms / 1000
        self._heartbeat_interval = config.heartbeat_interval_ms / 1000

        self._random_uniform = (
            random.uniform
            if random_uniform is None
            else random_uniform
        )

        self._sleep = (
            asyncio.sleep
            if sleep is None
            else sleep
        )

        # Track independent scheduling generations.
        self._election_generation = 0
        self._heartbeat_generation = 0

        self._election_task: asyncio.Task[None] | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None

        # Retain outstanding scheduling and callback tasks.
        self._tasks: set[asyncio.Task[None]] = set()
        self._expected_cancellations: set[asyncio.Task[None]] = set()

        # Prevent overlapping heartbeat callbacks.
        self._heartbeat_lock = asyncio.Lock()

        # Scheduler lifecycle state.
        self._closed = False
        self._failure: Exception | None = None
        self._shutdown_task: asyncio.Task[None] | None = None

    @property
    def closed(self) -> bool:
        """Return whether the scheduler has been closed."""
        return self._closed

    @property
    def failure(self) -> Exception | None:
        """Return the first unexpected scheduler failure."""
        return self._failure

    def _select_election_delay(self) -> float:
        """Select a fresh random election delay in seconds."""

        delay = self._random_uniform(
            self._election_min,
            self._election_max,
        )

        if (
            type(delay) not in (int, float)
            or not self._election_min <= delay <= self._election_max
        ):
            raise ValueError(
                "Election delay is outside configured bounds"
            )

        return float(delay)


    def _require_loop(self) -> None:
        """Require operations to use the scheduler's event loop."""

        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError(
                "Timer operation uses a different event loop"
            )

    def _ensure_schedulable(self) -> None:
        """Reject scheduling when the scheduler cannot operate."""

        self._require_loop()

        if self._closed:
            raise RuntimeError("Timer scheduler is closed")

        if self._failure is not None:
            raise RuntimeError(
                "Timer scheduler has failed"
            ) from self._failure

    def _track_task(self, task: asyncio.Task[None]) -> None:
        """Retain a task until it completes."""

        self._tasks.add(task)
        task.add_done_callback(self._task_finished)


    def _cancel_task(
        self,
        task: asyncio.Task[None] | None,
    ) -> None:
        """Request an expected cancellation of a pending or active task."""

        if (
            task is None
            or task.done()
            or task is asyncio.current_task()
        ):
            return

        self._expected_cancellations.add(task)

        if not task.cancelling():
            task.cancel()


    def _mark_failed(self, error: Exception) -> None:
        """Record the first failure and invalidate pending timers."""

        if self._failure is None:
            self._failure = error

        self.cancel_election()
        self.cancel_heartbeat()

    def _task_finished(self, task: asyncio.Task[None]) -> None:
        """Retire completed tasks and report unexpected failures."""

        self._tasks.discard(task)

        expected = task in self._expected_cancellations
        self._expected_cancellations.discard(task)

        if task.cancelled():
            if expected or self._closed:
                return

            error = RuntimeError(
                "Raft timer task cancelled unexpectedly"
            )
        else:
            error = task.exception()

        if isinstance(error, Exception):
            self._mark_failed(error)

            self._loop.call_exception_handler(
                {
                    "message": "Raft timer task failed",
                    "exception": error,
                    "task": task,
                }
            )

    def reset_election(self, token: int) -> None:
        """Replace the pending election timeout."""

        self._ensure_schedulable()

        if type(token) is not int:
            raise TypeError("Election token must be an integer")

        # Invalidate the previous pending generation.
        self.cancel_election()

        delay = self._select_election_delay()
        generation = self._election_generation
        deadline = self._loop.time() + delay

        task = self._loop.create_task(
            self._run_election(
                generation,
                token,
                deadline,
            )
        )

        self._election_task = task
        self._track_task(task)

    def cancel_election(self) -> None:
        """Invalidate and cancel the pending election timeout."""

        self._require_loop()

        self._election_generation += 1

        task = self._election_task
        self._election_task = None

        self._cancel_task(task)

    async def _run_election(
        self,
        generation: int,
        token: int,
        deadline: float,
    ) -> None:
        """Wait for a valid election generation and dispatch once."""

        try:
            await asyncio.sleep(0)

            remaining = max(
                0.0,
                deadline - self._loop.time(),
            )

            await self._sleep(remaining)

            if (
                self._closed
                or self._failure is not None
                or generation != self._election_generation
            ):
                return

            # Detach the pending timer before dispatching.
            self._election_task = None

            await self._on_timeout(token)

        except asyncio.CancelledError as cause:
            if (
                self._closed
                or asyncio.current_task() in self._expected_cancellations
            ):
                raise

            error = RuntimeError(
                "Raft timer task cancelled unexpectedly"
            )

            self._mark_failed(error)

            raise error from cause

        except Exception as error:
            self._mark_failed(error)
            raise


    def schedule_heartbeat(self, token: int) -> None:
        """Start or replace periodic heartbeat scheduling."""

        self._ensure_schedulable()

        if type(token) is not int:
            raise TypeError("Heartbeat token must be an integer")

        self.cancel_heartbeat()

        generation = self._heartbeat_generation

        task = self._loop.create_task(
            self._run_heartbeat(
                generation,
                token,
            )
        )

        self._heartbeat_task = task
        self._track_task(task)

    def cancel_heartbeat(self) -> None:
        """Invalidate pending heartbeat scheduling."""

        self._require_loop()

        self._heartbeat_generation += 1

        task = self._heartbeat_task
        self._heartbeat_task = None

        self._cancel_task(task)

    def _heartbeat_is_current(self, generation: int) -> bool:
        """Return whether a heartbeat generation remains valid."""

        return (
            not self._closed
            and self._failure is None
            and generation == self._heartbeat_generation
        )

    async def _run_heartbeat(
        self,
        generation: int,
        token: int,
    ) -> None:
        """Dispatch non-overlapping, fixed-delay heartbeats."""

        try:
            await asyncio.sleep(0)

            async with self._heartbeat_lock:
                while self._heartbeat_is_current(generation):
                    await self._sleep(
                        self._heartbeat_interval
                    )

                    if not self._heartbeat_is_current(
                        generation
                    ):
                        return

                    self._heartbeat_task = None

                    await self._on_heartbeat(token)

                    if not self._heartbeat_is_current(
                        generation
                    ):
                        return

                    self._heartbeat_task = (
                        asyncio.current_task()
                    )

        except asyncio.CancelledError as cause:
            if (
                self._closed
                or asyncio.current_task() in self._expected_cancellations
            ):
                raise

            error = RuntimeError(
                "Raft timer task cancelled unexpectedly"
            )

            self._mark_failed(error)

            raise error from cause

        except Exception as error:
            self._mark_failed(error)
            raise


    async def stop(self) -> None:
        """Close the scheduler and drain all outstanding timer tasks.

        Shutdown must be initiated by the external lifecycle owner,
        not by a timer callback.
        """

        self._require_loop()

        if asyncio.current_task() in self._tasks:
            raise RuntimeError(
                "Timer callbacks cannot stop their own scheduler"
            )

        if self._shutdown_task is None:
            # Prevent new scheduling before cancelling tasks.
            self._closed = True

            self._election_generation += 1
            self._heartbeat_generation += 1

            self._election_task = None
            self._heartbeat_task = None

            tasks = tuple(self._tasks)

            for task in tasks:
                self._cancel_task(task)

            self._shutdown_task = self._loop.create_task(
                self._drain_tasks(tasks)
            )

        # Cancelling one shutdown caller must not interrupt
        # the shared scheduler cleanup process.
        await asyncio.shield(self._shutdown_task)

    async def _drain_tasks(
        self,
        tasks: tuple[asyncio.Task[None], ...],
    ) -> None:
        """Wait for all captured timer tasks to terminate."""

        if tasks:
            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )
