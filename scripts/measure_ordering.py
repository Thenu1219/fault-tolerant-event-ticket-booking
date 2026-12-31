"""Measure existing ordering components in disposable databases, not live Raft."""

import argparse
import asyncio
from contextlib import closing
import json
import math
import os
from pathlib import Path
import platform
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time

from src.common.schemas import Command, CommandType
from src.ordering.clock import LamportClock
from src.ordering.persistent_clock import PersistentLamportClock
from src.ordering.queue import PendingQueue
from src.ordering.wall_clock import WallClock
from src.replication.schema import DatabaseIdentity, initialize
from src.replication.storage import SQLiteStore

IDENTITY = DatabaseIdentity.from_members("node1", ("node1", "node2", "node3"))


def summarize(samples_ns):
    if not samples_ns or any(type(x) is not int or x < 0 for x in samples_ns):
        raise ValueError("Expected nonempty nonnegative nanosecond measurements")
    ordered = sorted(samples_ns)
    return {
        "unit": "microseconds", "count": len(ordered),
        "min": ordered[0]/1000, "median": statistics.median(ordered)/1000,
        "p95": ordered[math.ceil(.95*len(ordered))-1]/1000, "max": ordered[-1]/1000,
        "p95_method": "nearest_rank", "exploratory_p95": len(ordered)<100,
    }


def sample(operation, count, warmup):
    for _ in range(warmup):
        operation()
    result = []
    for _ in range(count):
        start = time.perf_counter_ns()
        operation()
        result.append(time.perf_counter_ns()-start)
    return result


def row(name, samples, **details):
    return {"experiment": name, "samples_ns": samples, "summary": summarize(samples), **details}


def checked_tick(clock):
    before = clock.value
    assert clock.tick() == before+1


def checked_pair(clock):
    before = clock.value
    sent = clock.send()
    assert sent == before+1 and clock.receive(sent) == sent+1


def open_db(path):
    db = sqlite3.connect(path)
    try:
        initialize(db, identity=IDENTITY)
        return db
    except BaseException:
        db.close()
        raise


def policy(db):
    return {"journal_mode": db.execute("PRAGMA journal_mode").fetchone()[0],
            "synchronous": db.execute("PRAGMA synchronous").fetchone()[0]}


def reopen_clock(path, expected):
    with closing(open_db(path)) as db:
        restored = PersistentLamportClock(SQLiteStore(db)).value
        assert restored == expected
        return restored


async def queue_trial(path, count, warmup, window, cohort):
    with closing(open_db(path)) as db:
        clock = PersistentLamportClock(SQLiteStore(db))
        queue = PendingQueue("node1", clock, window_seconds=window)
        samples, batch_counts, keys = [], [], []
        for batch in range(count+warmup):
            futures = []
            drained = []
            begin = time.perf_counter_ns()
            try:
                for i in range(cohort):
                    rid = f"bench-{batch}-{i}"
                    cmd = Command(type=CommandType.BOOK, payload={
                        "request_id": rid, "client_id": "benchmark",
                        "event_id": "event-1", "seat_id": "A01",
                    })
                    futures.append(queue.enqueue(cmd, 1))
                start = time.monotonic()
                sizes = []
                while len(drained) < cohort:
                    group = queue.drain(1)
                    if group:
                        drained.extend(group)
                        sizes.append(len(group))
                    else:
                        if time.monotonic()-start > 2:
                            raise RuntimeError("Queue experiment drain deadline exceeded")
                        await asyncio.sleep(.001)
                elapsed = time.perf_counter_ns()-begin
                order = [p.command.ordering_key.model_dump() for p in drained]
                assert [p.future for p in drained] == futures
                assert all(a["logical_timestamp"] < b["logical_timestamp"]
                           for a,b in zip(order,order[1:]))
                assert [k["request_id"] for k in order] == [
                    f"bench-{batch}-{i}" for i in range(cohort)]
                if batch >= warmup:
                    samples.append(elapsed)
                    batch_counts.append(sizes)
                    keys.append(order)
            finally:
                queue.cancel_pending(1)
                for future in futures:
                    if not future.done():
                        future.cancel()
        expected = clock.value
        assert expected == (count+warmup)*cohort
        settings = policy(db)
    return row("queue_cohort_enqueue_to_all_drained",samples, window_ms=window*1000,
               cohort=cohort, warmup=warmup, cohort_drain_sizes=batch_counts,
               ordering_keys=keys, sqlite=settings, restored_clock=reopen_clock(path,expected))


def validate_counts(samples, batches):
    if type(samples) is not int or not 100 <= samples <= 10000:
        raise ValueError("samples must be between 100 and 10000")
    if type(batches) is not int or not 30 <= batches <= 1000:
        raise ValueError("batches must be between 30 and 1000")


def measure(samples=100, batches=30):
    validate_counts(samples,batches)
    warmup=10
    wall=WallClock()
    def wall_sample():
        assert math.isfinite(wall.now())
    yield row("wall_diagnostic_sample",sample(wall_sample,samples,warmup),warmup=warmup)
    for name,op in (("tick",checked_tick),("send_receive_pair",checked_pair)):
        memory=LamportClock()
        yield row("memory_"+name,sample(lambda:op(memory),samples,warmup),warmup=warmup,
                  final_clock=memory.value)
        with tempfile.TemporaryDirectory(prefix="ftb027-clock-") as tmp:
            path=Path(tmp)/"isolated.sqlite3"
            with closing(open_db(path)) as db:
                durable=PersistentLamportClock(SQLiteStore(db))
                values=sample(lambda:op(durable),samples,warmup)
                final=durable.value
                assert final == (samples+warmup)*(2 if name.endswith("pair") else 1)
                settings=policy(db)
            yield row("durable_"+name,values,warmup=warmup,sqlite=settings,
                      restored_clock=reopen_clock(path,final))
    for cohort in (1,10):
        for window in (0,.005):
            with tempfile.TemporaryDirectory(prefix="ftb027-queue-") as tmp:
                yield asyncio.run(queue_trial(Path(tmp)/"isolated.sqlite3",batches,3,window,cohort))


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--samples",type=int,default=100)
    p.add_argument("--batches",type=int,default=30)
    args=p.parse_args(argv)
    validate_counts(args.samples,args.batches)
    print(json.dumps({"marker":"ordering_benchmark", "python":sys.version,
                      "platform":platform.platform(),"machine":platform.machine(),
                      "processor":platform.processor(),"logical_cpus":os.cpu_count(),
                      "sqlite":sqlite3.sqlite_version,
                      "head":subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),
                      "tree":subprocess.check_output(["git","write-tree"],text=True).strip(),
                      "caveat":"Wall sampling is not equivalent to ordering. Queue cohort measurements are not network commit latency; checks and scheduling included."}),flush=True)
    for result in measure(args.samples,args.batches):
        print(json.dumps(result,allow_nan=False),flush=True)
    print("Ordering measurement completed",flush=True)
    return 0


if __name__=="__main__":
    sys.exit(main())
