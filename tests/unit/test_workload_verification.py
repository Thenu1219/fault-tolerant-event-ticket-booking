"""Deterministic verifier fixtures: synthetic evidence, not live fault proof."""

from copy import deepcopy
from dataclasses import replace
import hashlib
import json
import unittest
from uuid import UUID

from scripts.verify_live_workload import (
    Observation, VerificationError, compare_snapshots,
    latency_summary, make_plan, summarize, validate_plan, verify_history,
)


MEMBERS = ("node1", "node2", "node3")
NODE = "node1"
EVENT = "event-1"


def wire_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def fixture(reverse_contenders=False):
    """Known first contender wins; construct expected data independently."""
    plan = make_plan("test")
    snap = {"commit": 0, "applied": 0, "digest": "example-digest",
            "prefix": [], "bookings": [], "results": [],
            "events": [[EVENT, "Demo Event"]],
            "seats": [[EVENT, seat] for seat in sorted(f"A{i:02d}" for i in range(1, 101))]}
    observed = []

    def append(kind, payload, term=1):
        index = len(snap["prefix"]) + 1
        key = None if kind == "NOOP" else {
            "logical_timestamp": index * 2, "node_id": NODE,
            "request_id": payload["request_id"]}
        snap["prefix"].append([index, term, wire_json(
            {"type": kind, "payload": payload, "ordering_key": key})])
        snap["commit"] = snap["applied"] = index
        return index

    def observe(kind, target, body, status, phase="read", payload=None):
        index = body["applied_index"]
        observed.append(Observation(f"op-{index}", kind, target, phase,
                                   index * 100_000_000, index * 100_000_000 + 10_000_000,
                                   "DEFINITIVE", status, NODE, body, 1, payload))

    def lookup(p, original, invocation_number):
        invocation = str(UUID(int=invocation_number, version=4))
        index = append("READ_REQUEST", {"request_id": invocation, "target_request_id": p.request_id})
        outcome = "REQUEST_NOT_FOUND" if original is None else "CONFIRMED"
        body = {"request_id": p.request_id, "outcome": outcome,
                "invocation_id": invocation, "applied_index": index,
                "original_applied_index": original}
        if original is not None:
            body["booking_id"] = p.request_id
        observe("READ_REQUEST", p.request_id, body, 404 if original is None else 200)

    append("NOOP", {})
    lookup(plan[0], None, 1)
    sequence = list(plan)
    if reverse_contenders:
        sequence[9], sequence[10] = sequence[10], sequence[9]
    for p in sequence:
        payload = p.payload()
        index = append("BOOK", payload)
        # The second contender in the deterministic fixture loses.
        conflict = p.request_id.endswith("-p8-0" if reverse_contenders else "-p9-0")
        outcome = "SEAT_ALREADY_BOOKED" if conflict else "CONFIRMED"
        result = {"request_id": p.request_id, "outcome": outcome}
        if not conflict:
            result["booking_id"] = p.request_id
            snap["bookings"].append([p.request_id, EVENT, p.seat_id, p.client_id, p.request_id])
        business_json = wire_json({"client_id": p.client_id, "event_id": EVENT, "seat_id": p.seat_id})
        snap["results"].append([p.request_id, hashlib.sha256(business_json.encode()).hexdigest(),
                                outcome, wire_json(result), index])
        observe("BOOK", p.request_id, {**result, "applied_index": index,
                                      "original_applied_index": index, "replayed": False},
                409 if conflict else 201, p.phase, payload)
    snap["bookings"].sort()
    snap["results"].sort()
    marker = plan[0]
    replay_index = append("BOOK", marker.payload())
    observe("BOOK", marker.request_id, {"request_id": marker.request_id,
            "outcome": "CONFIRMED", "booking_id": marker.request_id,
            "applied_index": replay_index, "original_applied_index": 3, "replayed": True},
            200, "replay", marker.payload())
    lookup(marker, 3, 2)
    invocation = str(UUID(int=3, version=4))
    index = append("READ_SEATS", {"request_id": invocation, "event_id": EVENT})
    observe("READ_SEATS", EVENT, {"event_id": EVENT, "outcome": "OK",
            "invocation_id": invocation, "applied_index": index,
            "seats": [{"seat_id": seat, "available": int(seat[1:]) > 41}
                      for _, seat in snap["seats"]]}, 200)
    return plan, observed, snap


class HistoryTests(unittest.TestCase):
    def setUp(self):
        self.plan, self.obs, self.snap = fixture()

    def verify(self, **kwargs):
        return verify_history(self.plan, self.obs, self.snap, MEMBERS, **kwargs)

    def test_fixed_plan(self):
        self.assertEqual(len(validate_plan(self.plan)), 42)
        self.assertEqual(len({p.client_id for p in self.plan if p.phase == "primary"}), 10)
        self.assertEqual([p.seat_id for p in self.plan].count("A10"), 2)
        self.assertEqual(len({p.seat_id for p in self.plan}), 41)
        for worker in {p.worker for p in self.plan if p.phase == "primary"}:
            self.assertEqual(sum(p.worker == worker for p in self.plan), 4)

    def test_plan_rejects_changed_payload(self):
        self.plan = (*self.plan[:-1], replace(self.plan[-1], seat_id="A42"))
        with self.assertRaisesRegex(VerificationError, "plan differs"):
            self.verify()

    def test_invalid_run_id(self):
        for value in ("", "bad run", "a"*65, "x/1", None):
            with self.subTest(value=value), self.assertRaises(VerificationError):
                make_plan(value)

    def test_complete_history(self):
        result = self.verify()
        self.assertEqual(len(result["settled"]), 42)
        self.assertEqual(result["unresolved"], [])
        self.assertEqual(len(self.snap["bookings"]), 41)

    def test_either_contender_can_win(self):
        plan, obs, snap = fixture(reverse_contenders=True)
        result = verify_history(plan, obs, snap, MEMBERS)
        self.assertEqual(result["settled"][plan[9].request_id][0], "SEAT_ALREADY_BOOKED")
        self.assertEqual(result["settled"][plan[10].request_id][0], "CONFIRMED")

    def test_confirmed_loss(self):
        self.snap["bookings"].pop()
        with self.assertRaisesRegex(VerificationError, "durable bookings"):
            self.verify()

    def test_extra_effect(self):
        self.snap["bookings"].append(self.snap["bookings"][0])
        with self.assertRaisesRegex(VerificationError, "durable bookings"):
            self.verify()

    def test_wrong_client(self):
        self.snap["bookings"][0][3] = "other"
        with self.assertRaisesRegex(VerificationError, "durable bookings"):
            self.verify()

    def test_wrong_owner(self):
        self.snap["bookings"][0][4] = "another"
        with self.assertRaisesRegex(VerificationError, "durable bookings"):
            self.verify()

    def test_missing_result(self):
        self.snap["results"].pop()
        with self.assertRaisesRegex(VerificationError, "durable request results"):
            self.verify()

    def test_wrong_fingerprint(self):
        self.snap["results"][0][1] = "0"*64
        with self.assertRaisesRegex(VerificationError, "durable request results"):
            self.verify()

    def test_wrong_durable_result_body(self):
        self.snap["results"][0][3] = "{}"
        with self.assertRaisesRegex(VerificationError, "durable request results"):
            self.verify()

    def test_wrong_durable_original_index(self):
        self.snap["results"][0][-1] += 1
        with self.assertRaisesRegex(VerificationError, "durable request results"):
            self.verify()

    def test_bad_seed(self):
        self.snap["seats"].pop()
        with self.assertRaisesRegex(VerificationError, "seed seats"):
            self.verify()

    def test_changed_command(self):
        cmd = json.loads(self.snap["prefix"][2][2])
        cmd["payload"]["client_id"] = "impostor"
        self.snap["prefix"][2][2] = wire_json(cmd)
        with self.assertRaisesRegex(VerificationError, "immutable payload"):
            self.verify()

    def test_unknown_book_id(self):
        cmd = json.loads(self.snap["prefix"][2][2])
        cmd["payload"]["request_id"] = cmd["ordering_key"]["request_id"] = "unknown"
        self.snap["prefix"][2][2] = wire_json(cmd)
        with self.assertRaisesRegex(VerificationError, "unexpected booking ID"):
            self.verify()

    def test_bad_index(self):
        self.snap["prefix"][1][0] = 3
        with self.assertRaisesRegex(VerificationError, "log index"):
            self.verify()

    def test_term_regression(self):
        self.snap["prefix"][1][1] = 2
        with self.assertRaisesRegex(VerificationError, "log index/term"):
            self.verify()

    def test_ordering_regression(self):
        cmd = json.loads(self.snap["prefix"][2][2])
        cmd["ordering_key"]["logical_timestamp"] = 1
        self.snap["prefix"][2][2] = wire_json(cmd)
        with self.assertRaisesRegex(VerificationError, "ordering key regressed"):
            self.verify()

    def test_two_committed_leaders_in_term(self):
        cmd = json.loads(self.snap["prefix"][2][2])
        cmd["ordering_key"]["node_id"] = "node2"
        self.snap["prefix"][2][2] = wire_json(cmd)
        with self.assertRaisesRegex(VerificationError, "multiple leaders"):
            self.verify()

    def test_duplicate_json_key(self):
        self.snap["prefix"][0][2] = '{"type":"BOOK","type":"NOOP","payload":{},"ordering_key":null}'
        with self.assertRaisesRegex(VerificationError, "duplicate JSON"):
            self.verify()

    def test_response_wrong_index(self):
        self.obs[1].body["applied_index"] += 1
        with self.assertRaisesRegex(VerificationError, "response differs"):
            self.verify()

    def test_response_wrong_original(self):
        self.obs[-3].body["original_applied_index"] = 4
        with self.assertRaisesRegex(VerificationError, "response differs"):
            self.verify()

    def test_response_wrong_replay_flag(self):
        self.obs[-3].body["replayed"] = False
        with self.assertRaisesRegex(VerificationError, "response differs"):
            self.verify()

    def test_response_wrong_status(self):
        self.obs[1] = replace(self.obs[1], status=200)
        with self.assertRaisesRegex(VerificationError, "response differs"):
            self.verify()

    def test_response_wrong_node(self):
        self.obs[1] = replace(self.obs[1], node="node2")
        with self.assertRaisesRegex(VerificationError, "response differs"):
            self.verify()

    def test_observation_wrong_payload(self):
        self.obs[1].payload["client_id"] = "bad"
        with self.assertRaisesRegex(VerificationError, "payload differs"):
            self.verify()

    def test_conflict_wrong_outcome(self):
        obs = next(o for o in self.obs if o.body.get("outcome") == "SEAT_ALREADY_BOOKED")
        obs.body["outcome"] = "CONFIRMED"
        with self.assertRaisesRegex(VerificationError, "response differs"):
            self.verify()

    def test_read_wrong_invocation(self):
        self.obs[-1].body["invocation_id"] = str(UUID(int=10, version=4))
        with self.assertRaisesRegex(VerificationError, "response differs"):
            self.verify()

    def test_read_wrong_seat_availability(self):
        self.obs[-1].body["seats"][0]["available"] = True
        with self.assertRaisesRegex(VerificationError, "response differs"):
            self.verify()

    def test_read_rejects_integer_boolean(self):
        self.obs[-1].body["seats"][0]["available"] = 0
        with self.assertRaisesRegex(VerificationError, "response differs"):
            self.verify()

    def test_stale_absent_lookup_after_confirmed(self):
        self.obs[0] = replace(self.obs[0], start_ns=self.obs[1].end_ns,
                              end_ns=self.obs[1].end_ns+1)
        with self.assertRaisesRegex(VerificationError, "fresh committed read"):
            self.verify()

    def test_concurrent_absent_lookup_allowed(self):
        self.obs[0] = replace(self.obs[0], end_ns=self.obs[1].end_ns+1)
        self.verify()

    def test_unknown_initial_settled_by_lookup(self):
        self.obs[1] = replace(self.obs[1], category="OUTCOME_UNKNOWN",
                              status=None, body=None, attempt_count=3)
        self.obs.pop(-3)  # No definitive replay; settlement must come from lookup.
        settled = self.verify()["settled"]
        summary = summarize(self.plan, self.obs, settled)
        self.assertEqual(summary["initially_ambiguous"], 1)
        self.assertEqual(summary["unresolved"], 0)
        self.assertEqual(summary["extra_attempts"], 2)

    def test_unknown_without_definitive_result_rejected(self):
        self.obs[2] = replace(self.obs[2], category="OUTCOME_UNKNOWN", status=None, body=None)
        with self.assertRaisesRegex(VerificationError, "unresolved logical IDs"):
            self.verify()
        result = self.verify(require_settled=False)
        self.assertEqual(result["unresolved"], [self.obs[2].target])

    def test_invalid_operation_timing(self):
        self.obs[1] = replace(self.obs[1], end_ns=0)
        with self.assertRaisesRegex(VerificationError, "invalid operation timing"):
            self.verify()

    def test_duplicate_operation_id(self):
        self.obs[1] = replace(self.obs[1], operation_id=self.obs[0].operation_id)
        with self.assertRaisesRegex(VerificationError, "duplicate operation"):
            self.verify()

    def test_duplicate_read_invocation(self):
        self.obs.append(replace(self.obs[-1], operation_id="duplicate-read"))
        with self.assertRaisesRegex(VerificationError, "duplicate observed read"):
            self.verify()

    def test_metrics_denominators(self):
        settled = self.verify()["settled"]
        summary = summarize(self.plan, self.obs, settled)
        self.assertEqual(summary["initial_denominator"], 42)
        self.assertEqual(summary["primary_denominator"], 40)
        self.assertEqual(summary["primary_confirmed"], 39)
        self.assertEqual(summary["settled_confirmed"], 41)
        self.assertEqual(summary["settled_conflicts"], 1)
        self.assertEqual(summary["primary_latency"]["count"], 40)
        self.assertAlmostEqual(summary["primary_confirmed_per_s"], 39/3.91)

    def test_missing_initial_submission_metrics(self):
        settled = self.verify()["settled"]
        with self.assertRaisesRegex(VerificationError, "missing initial"):
            summarize(self.plan, self.obs[2:], settled)


class ReplicaTests(unittest.TestCase):
    def setUp(self):
        _, _, self.snap = fixture()
        self.watermark = self.snap["applied"]

    def test_same_replica(self):
        self.assertEqual(compare_snapshots([self.snap, deepcopy(self.snap)], self.watermark),
                         self.snap)

    def test_noop_advancement(self):
        advanced = deepcopy(self.snap)
        advanced["prefix"].append([self.watermark+1, 2,
                                   wire_json({"type": "NOOP", "payload": {}, "ordering_key": None})])
        advanced["commit"] += 1
        advanced["applied"] += 1
        self.assertEqual(compare_snapshots([advanced, deepcopy(advanced)], self.watermark,
                                          self.snap["prefix"]), advanced)

    def test_different_watermarks(self):
        earlier = deepcopy(self.snap)
        earlier["prefix"].pop()
        earlier["commit"] -= 1
        earlier["applied"] -= 1
        with self.assertRaisesRegex(VerificationError, "different replica watermarks"):
            compare_snapshots([self.snap, earlier], self.watermark)

    def test_invalid_watermark(self):
        self.snap["commit"] += 1
        with self.assertRaisesRegex(VerificationError, "watermark mismatch"):
            compare_snapshots([self.snap], self.watermark)

    def test_divergent_fields(self):
        for field in ("prefix", "digest", "bookings", "results", "events", "seats"):
            with self.subTest(field=field):
                different = deepcopy(self.snap)
                if field == "prefix":
                    different[field][-1][2] += " "
                elif field == "digest":
                    different[field] = "other"
                else:
                    different[field].pop()
                with self.assertRaisesRegex(VerificationError, f"replica {field} diverged"):
                    compare_snapshots([self.snap, different], self.watermark)

    def test_prior_prefix_changed(self):
        prior = deepcopy(self.snap["prefix"][:1])
        prior[0][2] += " "
        with self.assertRaisesRegex(VerificationError, "prior prefix changed"):
            compare_snapshots([self.snap], self.watermark, prior)

    def test_non_noop_advancement(self):
        with self.assertRaisesRegex(VerificationError, "non-NOOP advancement"):
            compare_snapshots([self.snap], self.watermark-1)


class MetricTests(unittest.TestCase):
    def test_empty_samples(self):
        self.assertIsNone(latency_summary([])["p95_ms"])

    def test_nearest_rank(self):
        small = latency_summary(list(range(1, 21)))
        self.assertEqual(small["p95_ms"], 19)
        self.assertEqual(small["median_ms"], 10.5)
        self.assertTrue(small["p95_exploratory"])
        self.assertFalse(latency_summary(list(range(100)))["p95_exploratory"])

    def test_invalid_samples(self):
        for value in (-1, float("nan"), float("inf"), True):
            with self.subTest(value=value), self.assertRaises(VerificationError):
                latency_summary([value])


class OverlapTests(unittest.TestCase):
    def setUp(self):
        from scripts.verify_live_workload import make_plan
        self.operations = {}
        self.attempts = []
        for p in make_plan("timeline")[1:11]:
            key = p.request_id
            self.operations[key] = {"worker": p.worker, "phase": "primary",
                                    "start_ns": 10, "end_ns": 100, "payload": p.payload()}
            self.attempts.append({"logical_id": key, "node": "node1", "method": "POST",
                                  "payload": p.payload(), "entered_ns": 15, "body_sent_ns": 20,
                                  "headers_ns": None, "terminal_ns": 60})
        self.attempts[1].update(entered_ns=71, body_sent_ns=72, terminal_ns=90)
        self.crash = {"dispatch_ns": 30, "return_ns": 40, "stop_ns": 70,
                      "method": "SIGKILL", "exit_code": -9, "exit_verified": True, "port_closed": True,
                      "identity_before": ["owned"], "identity_stopped": ["owned"],
                      "target": "node1", "term": 1, "status_ns": 25,
                      "status": {"node_id": "node1", "role": "LEADER", "term": 1}}

    def validate(self):
        from scripts.verify_live_workload import validate_overlap
        return validate_overlap(self.operations, self.attempts, self.crash)

    def test_valid_overlap(self):
        self.assertEqual(len(self.validate()["active_writers"]), 9)

    def test_docker_overlap_exit_proof(self):
        self.crash.update(method="Docker SIGKILL", exit_code=137,
                          oom_killed=False, finished_at="2026-12-31T12:00:00.123456789Z",
                          port_proof={"port": 8001, "connection": "refused", "published_ports": {}})
        self.assertEqual(len(self.validate()["active_writers"]), 9)
        for key, value in (("oom_killed", True), ("exit_code", 0), ("finished_at", "")):
            with self.subTest(key=key):
                original = self.crash[key]
                self.crash[key] = value
                with self.assertRaises(VerificationError):
                    self.validate()
                self.crash[key] = original

    def test_no_actual_body_send(self):
        for a in self.attempts:
            a["body_sent_ns"] = None
        with self.assertRaisesRegex(VerificationError, "body-sent overlap"):
            self.validate()

    def test_headers_before_dispatch(self):
        for a in self.attempts:
            if a["body_sent_ns"] < 30:
                a["headers_ns"] = 25
        with self.assertRaisesRegex(VerificationError, "body-sent overlap"):
            self.validate()

    def test_parked_writers_are_not_active(self):
        for a in self.attempts[1:]:
            a["body_sent_ns"] = None
        with self.assertRaisesRegex(VerificationError, "body-sent overlap"):
            self.validate()

    def test_wrong_target(self):
        for a in self.attempts:
            a["node"] = "node2"
        with self.assertRaisesRegex(VerificationError, "body-sent overlap"):
            self.validate()

    def test_no_network_after_stop(self):
        self.attempts[1].update(entered_ns=15, body_sent_ns=20, terminal_ns=60)
        with self.assertRaisesRegex(VerificationError, "later network"):
            self.validate()

    def test_no_spanning_operation(self):
        for key, op in self.operations.items():
            if key != self.attempts[1]["logical_id"]:
                op["end_ns"] = 65
            else:
                op["start_ns"] = 71
        with self.assertRaisesRegex(VerificationError, "span verified stop"):
            self.validate()

    def test_wrong_term(self):
        self.crash["term"] = 2
        with self.assertRaisesRegex(VerificationError, "wrong leader"):
            self.validate()

    def test_graceful_stop_is_not_crash(self):
        self.crash["method"] = "SIGTERM"
        with self.assertRaisesRegex(VerificationError, "not a verified abrupt stop"):
            self.validate()

    def test_wrong_identity(self):
        self.crash["identity_stopped"] = ["unowned"]
        with self.assertRaisesRegex(VerificationError, "not a verified abrupt stop"):
            self.validate()

    def test_stop_before_signal(self):
        self.crash["stop_ns"] = 20
        with self.assertRaisesRegex(VerificationError, "invalid kill timeline"):
            self.validate()

    def test_attempt_payload_changed(self):
        self.attempts[0]["payload"] = {}
        with self.assertRaisesRegex(VerificationError, "attempt identity"):
            self.validate()


class TraceTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_http11_body_send_and_response_headers(self):
        import asyncio
        from contextlib import redirect_stdout
        import io
        import httpx
        from scripts.verify_live_workload import LiveTrace, tracing_transport

        received = []
        async def respond(reader, writer):
            try:
                headers = (await reader.readuntil(b"\r\n\r\n")).decode("ascii")
                length = int(next(line.split(":", 1)[1] for line in headers.split("\r\n")
                                  if line.lower().startswith("content-length:")))
                received.append(json.loads(await reader.readexactly(length)))
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        server = await asyncio.start_server(respond, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        origin = f"http://127.0.0.1:{port}"
        payload = make_plan("trace")[1].payload()
        trace = LiveTrace("trace", {"node1": origin})
        async with server:
            with redirect_stdout(io.StringIO()):
                logical = trace.begin("writer-0", "primary", "BOOK", payload["request_id"], payload)
                token = trace.current.set(logical)
                try:
                    async with httpx.AsyncClient(transport=tracing_transport(trace), trust_env=False) as client:
                        response = await client.post(origin+"/api/v1/bookings", json=payload)
                    self.assertEqual(response.status_code, 200)
                finally:
                    trace.end(logical)
                    trace.current.reset(token)
        self.assertEqual(received, [payload])
        attempt = trace.attempts[0]
        self.assertIsNotNone(attempt["body_sent_ns"])
        self.assertIsNotNone(attempt["headers_ns"])
        self.assertLessEqual(attempt["body_sent_ns"], attempt["headers_ns"])
        self.assertLessEqual(attempt["headers_ns"], attempt["terminal_ns"])

    async def test_refused_connection_has_no_body_send(self):
        import socket
        from contextlib import redirect_stdout
        import io
        import httpx
        from scripts.verify_live_workload import LiveTrace, tracing_transport

        # Bound but not listening, so no unrelated server can take this port.
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            origin = f"http://127.0.0.1:{sock.getsockname()[1]}"
            payload = make_plan("trace")[1].payload()
            trace = LiveTrace("refused", {"node1": origin})
            with redirect_stdout(io.StringIO()):
                logical = trace.begin("writer-0", "primary", "BOOK", payload["request_id"], payload)
                token = trace.current.set(logical)
                try:
                    async with httpx.AsyncClient(transport=tracing_transport(trace), trust_env=False) as client:
                        with self.assertRaises(httpx.RequestError):
                            await client.post(origin+"/api/v1/bookings", json=payload, timeout=1)
                finally:
                    trace.end(logical)
                    trace.current.reset(token)
            self.assertIsNone(trace.attempts[0]["body_sent_ns"])
            self.assertIsNone(trace.attempts[0]["headers_ns"])
            self.assertIsNotNone(trace.attempts[0]["terminal_ns"])


class StatusHistoryTests(unittest.TestCase):
    def test_two_observed_leaders(self):
        from contextlib import redirect_stdout
        import io
        from scripts.verify_live_workload import LiveTrace, StatusHistory
        with redirect_stdout(io.StringIO()):
            history = StatusHistory(LiveTrace("status", {}))
            history.record("node1", {"node_id": "node1", "term": 2, "role": "LEADER"}, 1)
            with self.assertRaisesRegex(VerificationError, "two observed leaders"):
                history.record("node2", {"node_id": "node2", "term": 2, "role": "LEADER"}, 2)

    def test_term_regression(self):
        from contextlib import redirect_stdout
        import io
        from scripts.verify_live_workload import LiveTrace, StatusHistory
        with redirect_stdout(io.StringIO()):
            history = StatusHistory(LiveTrace("status", {}))
            history.record("node1", {"node_id": "node1", "term": 2, "role": "FOLLOWER"}, 1)
            with self.assertRaisesRegex(VerificationError, "term regression"):
                history.record("node1", {"node_id": "node1", "term": 1, "role": "FOLLOWER"}, 2)


class WindowsQueryHandleTests(unittest.TestCase):
    @unittest.skipUnless(__import__("os").name == "nt", "Windows process API only")
    def test_query_handle_reads_real_terminated_owned_process(self):
        import ctypes
        from ctypes import wintypes
        import subprocess
        import sys

        from scripts.verify_live_workload import windows_exit_query

        # Spawn the actual base interpreter rather than a venv redirector.
        # Only terminate this newly owned, disposable process.
        child = subprocess.Popen([sys._base_executable, "-c", "import time; time.sleep(30)"])
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel.OpenProcess.restype = wintypes.HANDLE
        kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
        kernel.WaitForSingleObject.restype = wintypes.DWORD
        kernel.TerminateProcess.argtypes = [wintypes.HANDLE, wintypes.UINT]
        kernel.TerminateProcess.restype = wintypes.BOOL
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel.CloseHandle.restype = wintypes.BOOL
        owned = None
        try:
            owned = kernel.OpenProcess(0x00100001, False, child.pid)
            if not owned:
                raise ctypes.WinError(ctypes.get_last_error())
            with windows_exit_query(kernel, owned, child.pid) as read_exit:
                self.assertEqual(read_exit(), 259)
                if not kernel.TerminateProcess(owned, 1):
                    raise ctypes.WinError(ctypes.get_last_error())
                self.assertEqual(kernel.WaitForSingleObject(owned, 10000), 0)
                self.assertEqual(read_exit(), 1)
            self.assertEqual(child.wait(timeout=10), 1)
        finally:
            try:
                if child.poll() is None:
                    child.kill()
                child.wait(timeout=10)
            finally:
                if owned and not kernel.CloseHandle(owned):
                    raise ctypes.WinError(ctypes.get_last_error())


class DockerProofTests(unittest.TestCase):
    def setUp(self):
        self.project = "ftb028-3-test"
        self.node = "node1"
        self.info = {
            "Id": "a"*64, "RestartCount": 0,
            "Config": {"Labels": {"com.docker.compose.project": self.project,
                                  "com.docker.compose.service": self.node},
                       "Env": ["NODE_ID=node1", "DB_PATH=/data/node.sqlite3",
                               "FTB_ENABLE_FAULTS=0", "CLUSTER_MEMBERS="+json.dumps(
                                   {n: f"http://{n}:8000" for n in MEMBERS})]},
            "State": {"Running": True, "Restarting": False, "Dead": False, "OOMKilled": False,
                      "StartedAt": "2026-12-31T12:00:00.123456789Z",
                      "FinishedAt": "0001-01-01T00:00:00Z", "ExitCode": 0},
            "Mounts": [{"Type": "volume", "Name": self.project+"_node1-data",
                        "Destination": "/data", "RW": True, "Source": "/owned/path"}],
            "HostConfig": {"PortBindings": {"8000/tcp": [{"HostIp": "127.0.0.1", "HostPort": "8001"}]}}}
        self.identity = self.identify()

    def identify(self):
        from scripts.verify_live_workload import docker_identity
        return docker_identity(self.info, self.project, self.node, 3, running=True)

    def stopped(self):
        self.info["State"].update(Running=False, ExitCode=137, FinishedAt="2026-12-31T12:00:05Z")

    def stop_proof(self):
        from scripts.verify_live_workload import docker_stop_proof
        return docker_stop_proof(self.info, self.identity, self.project, self.node, 3)

    def test_other_project_or_service_rejected(self):
        for key in self.info["Config"]["Labels"]:
            with self.subTest(key=key):
                labels = self.info["Config"]["Labels"]
                saved = labels[key]
                labels[key] = "other"
                with self.assertRaisesRegex(VerificationError, "not owned"):
                    self.identify()
                labels[key] = saved

    def test_wrong_volume_rejected(self):
        self.info["Mounts"][0]["Name"] = "someone_else_node1-data"
        with self.assertRaisesRegex(VerificationError, "durable volume"):
            self.identify()

    def test_enabled_fault_controls_rejected(self):
        self.info["Config"]["Env"][2] = "FTB_ENABLE_FAULTS=1"
        with self.assertRaisesRegex(VerificationError, "configuration"):
            self.identify()

    def test_wrong_port_rejected(self):
        self.info["HostConfig"]["PortBindings"]["8000/tcp"][0]["HostIp"] = "0.0.0.0"
        with self.assertRaisesRegex(VerificationError, "port mapping"):
            self.identify()

    def test_hard_stop(self):
        self.stopped()
        self.assertEqual(self.stop_proof(), self.identity)

    def test_wrong_stop_proof(self):
        self.stopped()
        for key, value in (("ExitCode", 0), ("OOMKilled", True), ("FinishedAt", "0001-01-01T00:00:00Z"),
                           ("Running", True)):
            with self.subTest(key=key):
                saved = self.info["State"][key]
                self.info["State"][key] = value
                with self.assertRaises(VerificationError):
                    self.stop_proof()
                self.info["State"][key] = saved

    def test_wrong_stopped_container_rejected(self):
        self.stopped()
        self.info["Id"] = "b"*64
        with self.assertRaises(VerificationError):
            self.stop_proof()

    def test_restart_same_identity(self):
        from scripts.verify_live_workload import docker_restart_proof
        self.info["State"]["StartedAt"] = "2026-12-31T12:00:10Z"
        self.assertEqual(docker_restart_proof(self.info, self.identity, self.project, self.node, 3)["id"],
                         self.identity["id"])

    def test_restart_must_change_start_time_and_preserve_mount(self):
        from scripts.verify_live_workload import docker_restart_proof
        with self.assertRaises(VerificationError):
            docker_restart_proof(self.info, self.identity, self.project, self.node, 3)
        self.info["State"]["StartedAt"] = "2026-12-31T12:00:10Z"
        self.info["Mounts"][0]["Source"] = "/changed"
        with self.assertRaises(VerificationError):
            docker_restart_proof(self.info, self.identity, self.project, self.node, 3)

    def test_readonly_snapshot_source_compiles(self):
        from scripts.verify_live_workload import docker_snapshot_code
        code = docker_snapshot_code()
        compile(code, "<container-snapshot>", "exec")
        self.assertIn("mode=ro", code)
        self.assertIn("db.rollback()", code)
        self.assertIn("db.close()", code)

    def test_cli_selection(self):
        from scripts.verify_live_workload import docker_cases
        self.assertEqual(docker_cases("both", "both", 1),
                         [(3,"control",1),(3,"crash",1),(5,"control",1),(5,"crash",1)])
        self.assertEqual(docker_cases("five", "crash", 10)[-1], (5,"crash",10))
        for repeat in (0,11,True):
            with self.assertRaises(VerificationError):
                docker_cases("three", "control", repeat)

    def test_retry_only_overlap_and_close_each_lab(self):
        from unittest.mock import MagicMock, patch
        from scripts.verify_live_workload import docker_trial, OverlapMiss
        for errors, calls in (([OverlapMiss("miss"), None], 2),
                              ([VerificationError("safety")], 1),
                              ([OverlapMiss("miss")]*3, 3)):
            with self.subTest(calls=calls):
                labs = [MagicMock() for _ in errors]
                for lab in labs:
                    lab.identities.return_value = lab.owned
                scenarios = [MagicMock() for _ in errors]
                for scenario in scenarios:
                    scenario.run.return_value = None
                with patch("scripts.verify_live_workload.DockerWorkloadLab", side_effect=labs) as factory, \
                     patch("scripts.verify_live_workload.WorkloadScenario", side_effect=scenarios), \
                     patch("scripts.verify_live_workload.asyncio.run", side_effect=errors):
                    if errors[-1] is None:
                        docker_trial(3, "crash", 1, {})
                    else:
                        with self.assertRaises(VerificationError):
                            docker_trial(3, "crash", 1, {})
                    self.assertEqual(factory.call_count, calls)
                    for lab in labs:
                        lab.close.assert_called_once()


class DockerPortProofTests(unittest.TestCase):
    TABLE = ("Active Connections\n"
             "  TCP    127.0.0.1:8002    0.0.0.0:0    LISTENING    999\n"
             "  TCP    127.0.0.1:8001    127.0.0.1:51200    TIME_WAIT    0\n")

    def test_windows_timeout_with_no_listener_and_unpublished_port(self):
        from scripts.verify_live_workload import windows_tcp_observation, validate_docker_port_proof
        obs = windows_tcp_observation(self.TABLE, 8001)
        self.assertEqual(obs["listener_count"], 1)
        self.assertEqual(obs["port_rows"][0][3], "TIME_WAIT")
        validate_docker_port_proof({"port": 8001, "connection": "timeout", "host": "windows",
                                    "tcp_table": obs, "published_ports": {}}, 8001)

    def test_windows_wildcard_and_ipv6_listeners_rejected(self):
        from scripts.verify_live_workload import windows_tcp_observation, validate_docker_port_proof
        for address in ("0.0.0.0:8001", "127.0.0.1:8001", "[::]:8001", "[::1]:8001"):
            with self.subTest(address=address):
                obs = windows_tcp_observation(self.TABLE+f"  TCP {address} [::]:0 LISTENING 123\n", 8001)
                with self.assertRaises(VerificationError):
                    validate_docker_port_proof({"port": 8001, "connection": "timeout", "host": "windows",
                                                "tcp_table": obs, "published_ports": {}}, 8001)

    def test_windows_tcp_table_must_be_recognized(self):
        from scripts.verify_live_workload import windows_tcp_observation
        for output in ("", "Active Connections", "TCP 127.0.0.1:8001 unknown BAD 0"):
            with self.subTest(output=output), self.assertRaises(VerificationError):
                windows_tcp_observation(output, 8001)

    def test_no_timeout_only_or_wrong_host_or_wrong_port(self):
        from scripts.verify_live_workload import validate_docker_port_proof, windows_tcp_observation
        proof = {"port": 8001, "connection": "timeout", "published_ports": {}}
        with self.assertRaises(VerificationError):
            validate_docker_port_proof(proof, 8001)
        proof.update(host="linux", tcp_table=windows_tcp_observation(self.TABLE, 8001))
        with self.assertRaises(VerificationError):
            validate_docker_port_proof(proof, 8001)
        proof["host"] = "windows"
        with self.assertRaises(VerificationError):
            validate_docker_port_proof(proof, 8002)

    def test_docker_unpublished_ports_requires_exit_and_no_pid(self):
        from scripts.verify_live_workload import docker_unpublished_ports
        info = {"State": {"Status": "exited", "Pid": 0}, "NetworkSettings": {"Ports": {}}}
        self.assertEqual(docker_unpublished_ports(info), {})
        info["NetworkSettings"]["Ports"] = {"8000/tcp": None}
        self.assertEqual(docker_unpublished_ports(info), {"8000/tcp": None})
        info["NetworkSettings"]["Ports"] = {"8000/tcp": [{"HostPort": "8001"}]}
        with self.assertRaises(VerificationError):
            docker_unpublished_ports(info)
        info["NetworkSettings"]["Ports"] = {}
        info["State"]["Pid"] = 42
        with self.assertRaises(VerificationError):
            docker_unpublished_ports(info)

    def test_refusal_still_requires_unpublished_port(self):
        from scripts.verify_live_workload import validate_docker_port_proof
        for ports in (None, {"8000/tcp": [{"HostPort": "8001"}]}):
            with self.subTest(ports=ports), self.assertRaises(VerificationError):
                validate_docker_port_proof({"port": 8001, "connection": "refused",
                                            "published_ports": ports}, 8001)

    def test_actual_adapter_timeout_requires_both_independent_checks(self):
        from unittest.mock import patch
        from scripts.verify_live_workload import DockerWorkloadLab
        fixture = DockerProofTests()
        fixture.setUp()
        fixture.stopped()
        fixture.info["State"].update(Status="exited", Pid=0)
        fixture.info["NetworkSettings"] = {"Ports": {}}
        lab = DockerWorkloadLab.__new__(DockerWorkloadLab)
        lab.name, lab.size = fixture.project, 3
        lab.members = {"node1": "http://127.0.0.1:8001"}
        with patch("scripts.verify_live_workload.os.name", "nt"), \
             patch("scripts.verify_live_workload.socket.create_connection", side_effect=TimeoutError), \
             patch("scripts.verify_live_workload.subprocess.check_output", return_value=self.TABLE) as table, \
             patch.object(lab, "inspect_id", return_value=fixture.info) as inspect_id:
            proof = lab.port_closed("node1", fixture.identity)
            self.assertEqual(proof["connection"], "timeout")
            table.assert_called_once_with(["netstat", "-ano"], text=True, timeout=3)
            inspect_id.assert_called_once_with(fixture.identity["id"])

    def test_direct_kill_targets_exact_owned_id_and_observes_stop_once(self):
        from unittest.mock import Mock, patch
        from scripts.verify_live_workload import DockerWorkloadLab, ROOT
        fixture = DockerProofTests()
        fixture.setUp()
        fixture.stopped()
        fixture.info["State"].update(Status="exited", Pid=0)
        fixture.info["NetworkSettings"] = {"Ports": {}}
        lab = DockerWorkloadLab.__new__(DockerWorkloadLab)
        lab.name, lab.size = fixture.project, 3
        lab.members = {"node1": "http://127.0.0.1:8001"}
        lab.stopped = {}
        lab.base = Mock(env={"FTB_ENABLE_FAULTS": "0"})
        events = []
        def owned(node):
            events.append("owned")
            return fixture.identity
        def before():
            events.append("dispatch")
            return {"dispatch_ns": 100}
        def kill(*args, **kwargs):
            events.append("kill_return")
            return Mock(stderr="")
        def inspect_stop(cid):
            events.append("inspect_stop")
            return fixture.info
        with patch.object(lab, "live_identity", side_effect=owned), \
             patch("scripts.verify_live_workload.os.name", "nt"), \
             patch("scripts.verify_live_workload.subprocess.run", side_effect=kill) as run, \
             patch("scripts.verify_live_workload.socket.create_connection", side_effect=TimeoutError) as connect, \
             patch("scripts.verify_live_workload.subprocess.check_output", return_value=self.TABLE), \
             patch.object(lab, "inspect_id", side_effect=inspect_stop) as inspect_id, \
             patch("scripts.verify_live_workload.observer_ns", side_effect=[200, 300]):
            proof = lab.hard_kill("node1", before)
        run.assert_called_once_with(
            ["docker", "kill", "--signal", "SIGKILL", fixture.identity["id"]],
            cwd=ROOT, env=lab.base.env, capture_output=True, text=True, timeout=15, check=True)
        connect.assert_called_once_with(("127.0.0.1", 8001), timeout=.1)
        inspect_id.assert_called_once_with(fixture.identity["id"])
        self.assertEqual(events, ["owned", "dispatch", "kill_return", "inspect_stop"])
        self.assertEqual(proof["return_ns"], 200)
        self.assertEqual(proof["stop_ns"], 300)
        self.assertEqual(proof["port_proof"]["connect_timeout_ms"], 100)
        self.assertEqual(lab.stopped["node1"], fixture.identity)
        self.assertEqual(proof["identity_stopped"], fixture.identity)

    def test_hard_kill_rejects_unverified_stop_without_recording_success(self):
        from unittest.mock import Mock, patch
        from scripts.verify_live_workload import DockerWorkloadLab
        fixture = DockerProofTests()
        fixture.setUp()
        fixture.stopped()
        fixture.info["State"].update(Status="exited", Pid=42)
        fixture.info["NetworkSettings"] = {"Ports": {}}
        lab = DockerWorkloadLab.__new__(DockerWorkloadLab)
        lab.name, lab.size = fixture.project, 3
        lab.members = {"node1": "http://127.0.0.1:8001"}
        lab.stopped = {}
        lab.base = Mock(env={"FTB_ENABLE_FAULTS": "0"})
        with patch.object(lab, "live_identity", return_value=fixture.identity), \
             patch("scripts.verify_live_workload.subprocess.run", return_value=Mock(stderr="")), \
             patch("scripts.verify_live_workload.socket.create_connection", side_effect=ConnectionRefusedError), \
             patch.object(lab, "inspect_id", return_value=fixture.info), \
             patch("scripts.verify_live_workload.observer_ns", return_value=200) as clock:
            with self.assertRaisesRegex(VerificationError, "still has a process"):
                lab.hard_kill("node1", lambda: {"dispatch_ns": 100})
        self.assertEqual(lab.stopped, {})
        clock.assert_called_once_with()

    def test_adapter_rejects_successful_connect_and_listener_after_timeout(self):
        from unittest.mock import MagicMock, patch
        from scripts.verify_live_workload import DockerWorkloadLab
        lab = DockerWorkloadLab.__new__(DockerWorkloadLab)
        lab.members = {"node1": "http://127.0.0.1:8001"}
        table = self.TABLE + "TCP 0.0.0.0:8001 0.0.0.0:0 LISTENING 123\n"
        for error in (None, TimeoutError):
            with self.subTest(error=error), \
                 patch("scripts.verify_live_workload.os.name", "nt"), \
                 patch("scripts.verify_live_workload.time.monotonic", side_effect=[0, 0, 6]), \
                 patch("scripts.verify_live_workload.time.sleep"), \
                 patch("scripts.verify_live_workload.socket.create_connection",
                       return_value=MagicMock(), side_effect=error), \
                 patch("scripts.verify_live_workload.subprocess.check_output", return_value=table), \
                 patch.object(lab, "inspect_id") as inspect_id:
                with self.assertRaisesRegex(VerificationError, "port not confirmed closed"):
                    lab.port_closed("node1", {"id": "owned"})
                inspect_id.assert_not_called()


class ProbeClockBarrierTests(unittest.IsolatedAsyncioTestCase):
    async def test_same_tick_waits_for_real_advance(self):
        from unittest.mock import AsyncMock, patch
        from scripts.verify_live_workload import wait_after_stop
        with patch("scripts.verify_live_workload.observer_ns", side_effect=[100, 100, 101]), \
             patch("scripts.verify_live_workload.asyncio.sleep", new_callable=AsyncMock) as sleep:
            self.assertEqual(await wait_after_stop(100), 101)
            self.assertEqual(sleep.await_count, 2)

    async def test_later_tick_without_delay(self):
        from unittest.mock import AsyncMock, patch
        from scripts.verify_live_workload import wait_after_stop
        with patch("scripts.verify_live_workload.observer_ns", return_value=101), \
             patch("scripts.verify_live_workload.asyncio.sleep", new_callable=AsyncMock) as sleep:
            self.assertEqual(await wait_after_stop(100), 101)
            sleep.assert_not_awaited()

    async def test_regressing_clock_rejected(self):
        from unittest.mock import AsyncMock, patch
        from scripts.verify_live_workload import wait_after_stop
        with patch("scripts.verify_live_workload.observer_ns", side_effect=[100, 99]), \
             patch("scripts.verify_live_workload.asyncio.sleep", new_callable=AsyncMock):
            with self.assertRaisesRegex(VerificationError, "clock regressed"):
                await wait_after_stop(100)

    async def test_stalled_clock_bounded_and_rejected(self):
        from unittest.mock import AsyncMock, patch
        from scripts.verify_live_workload import wait_after_stop
        with patch("scripts.verify_live_workload.observer_ns", return_value=100), \
             patch("scripts.verify_live_workload.asyncio.sleep", new_callable=AsyncMock) as sleep:
            with self.assertRaisesRegex(VerificationError, "clock did not advance"):
                await wait_after_stop(100)
            self.assertEqual(sleep.await_count, 100)


class CrashControllerTests(unittest.TestCase):
    def make_scenario(self):
        from unittest.mock import MagicMock
        from scripts.verify_live_workload import WorkloadScenario
        lab = MagicMock()
        lab.members = {n: f"http://127.0.0.1:{8000+i}" for i,n in enumerate(MEMBERS, 1)}
        scenario = WorkloadScenario(lab)
        scenario.trace = MagicMock()
        scenario.status = MagicMock(return_value=(
            {"node_id": "node1", "role": "LEADER", "term": 1}, 100))
        return scenario, lab

    def test_ownership_armed_before_candidate_and_one_kill(self):
        from scripts.verify_live_workload import CandidateExpired
        scenario, lab = self.make_scenario()
        events = []
        def hard_kill(node, before):
            events.append("owned")
            proof = before()
            events.append("kill")
            return proof
        lab.hard_kill.side_effect = hard_kill
        scenario.trace.wait_candidate.side_effect = lambda *a, **kw: events.append("candidate")
        scenario.trace.dispatch.side_effect = [CandidateExpired("ended"), 101]
        result = scenario.crash("node1", 1, lambda: events.append("armed"))
        self.assertEqual(events, ["owned", "armed", "candidate", "candidate", "kill"])
        self.assertEqual(result["dispatch_ns"], 101)
        self.assertEqual(scenario.status.call_count, 2)
        lab.hard_kill.assert_called_once()

    def test_leadership_change_does_not_reacquire_or_kill(self):
        from scripts.verify_live_workload import OverlapMiss
        scenario, lab = self.make_scenario()
        events = []
        def hard_kill(node, before):
            before()
            events.append("kill")
        lab.hard_kill.side_effect = hard_kill
        scenario.status.return_value = ({"node_id":"node1","role":"FOLLOWER","term":2}, 100)
        with self.assertRaisesRegex(OverlapMiss, "leadership changed"):
            scenario.crash("node1", 1, lambda: events.append("armed"))
        self.assertEqual(events, ["armed"])
        scenario.trace.wait_candidate.assert_called_once()
        scenario.trace.dispatch.assert_not_called()

    def test_status_observation_cannot_extend_dispatch_deadline(self):
        from unittest.mock import patch
        from scripts.verify_live_workload import OverlapMiss
        scenario, lab = self.make_scenario()
        lab.hard_kill.side_effect = lambda node, before: before()
        with patch("scripts.verify_live_workload.time.monotonic", side_effect=[0, 0, 21]):
            with self.assertRaisesRegex(OverlapMiss, "control deadline"):
                scenario.crash("node1", 1, lambda: None)
        scenario.trace.dispatch.assert_not_called()

    def test_ownership_failure_never_releases_writers(self):
        from unittest.mock import Mock
        scenario, lab = self.make_scenario()
        armed = Mock()
        lab.hard_kill.side_effect = VerificationError("ownership mismatch")
        with self.assertRaisesRegex(VerificationError, "ownership mismatch"):
            scenario.crash("node1", 1, armed)
        armed.assert_not_called()
        scenario.trace.wait_candidate.assert_not_called()

    def test_observer_uses_single_high_resolution_clock(self):
        from unittest.mock import patch
        from scripts.verify_live_workload import observer_ns
        with patch("scripts.verify_live_workload.time.perf_counter_ns", return_value=123456789):
            self.assertEqual(observer_ns(), 123456789)


if __name__ == "__main__":
    unittest.main()
