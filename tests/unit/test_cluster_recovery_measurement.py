"""ME01–12, ME16/18: deterministic oracle and runner checks, NOT live evidence."""
from contextlib import redirect_stdout
from copy import deepcopy
import io
import json
import unittest
from unittest.mock import Mock, patch
from uuid import UUID

import httpx

from scripts import measure_cluster_recovery as m
from scripts.verify_live_workload import EVENT, SEATS, VerificationError, fingerprint, result_body

MEMBERS = ("node1", "node2", "node3")
MARKER = {"request_id": "trial-marker", "client_id": "test", "event_id": EVENT, "seat_id": "A01"}
INVALID = (VerificationError, ValueError)


def invocation(n):
    return str(UUID(int=n, version=4))


def row(index, kind="NOOP", payload=None, *, term=1, node="node1"):
    payload = {} if payload is None else payload
    key = None if kind == "NOOP" else {
        "logical_timestamp": index * 10, "node_id": node, "request_id": payload["request_id"],
    }
    return [index, term, json.dumps({"type": kind, "payload": payload, "ordering_key": key},
                                    separators=(",", ":"), sort_keys=True)]


def snap(prefix, *, marked=False):
    idx = len(prefix)
    return {"commit": idx, "applied": idx, "prefix": deepcopy(prefix),
            "events": [[EVENT, "Demo Event"]], "seats": [[EVENT, s] for s in SEATS],
            "digest": "marked-digest" if marked else "initial-digest",
            "bookings": [[MARKER["request_id"], EVENT, "A01", MARKER["client_id"],
                          MARKER["request_id"]]] if marked else [],
            "results": [[MARKER["request_id"], fingerprint(MARKER), "CONFIRMED",
                         json.dumps(result_body(MARKER["request_id"], "CONFIRMED")), 3]] if marked else []}


def read_obs(index, rid, *, booked=True, node="node1"):
    return {"node": node, "status": 200, "start_ns": index*1000, "end_ns": index*1000+100,
            "body": {"event_id": EVENT, "outcome": "OK", "applied_index": index,
                     "invocation_id": rid, "seats": [
                         {"seat_id": s, "available": not (booked and s == "A01")} for s in SEATS]}}


def booking_obs():
    return {"node": "node1", "status": 201, "start_ns": 3000, "end_ns": 3100,
            "body": {**result_body(MARKER["request_id"], "CONFIRMED"),
                     "applied_index": 3, "original_applied_index": 3, "replayed": False}}


def fixture(extra=False):
    start = snap([row(1)])
    pre = read_obs(2, invocation(2), booked=False)
    marker = booking_obs()
    before = snap([row(1), row(2, "READ_SEATS", {"request_id": invocation(2), "event_id": EVENT}),
                   row(3, "BOOK", MARKER)], marked=True)
    expected = m.validate_marker(start, before, pre, marker, MARKER, MEMBERS)
    prefix, observations = deepcopy(before["prefix"]), []
    if extra:
        prefix.append(row(4, term=2))
    for j in range(10):
        idx = len(prefix) + 1
        rid = invocation(idx)
        observations.append(read_obs(idx, rid))
        prefix.append(row(idx, "READ_SEATS", {"request_id": rid, "event_id": EVENT},
                          term=2 if extra else 1))
    return start, pre, marker, before, snap(prefix, marked=True), observations, expected


class SelectionTimingTests(unittest.TestCase):
    def test_six_cases(self):
        self.assertEqual(m.select_cases("both", "all"), [(n, g) for n in (3, 5) for g in (10, 50, 100)])
        self.assertEqual(m.select_cases("three", 10), [(3, 10)])
        self.assertEqual(m.select_cases("five", "all"), [(5, g) for g in (10, 50, 100)])

    def test_invalid_selection(self):
        for mode, gap in (("bad", 10), (True, 10), ("three", True), ("three", 10.0),
                          ("three", 0), ("five", "10"), ("five", None)):
            with self.subTest(mode=mode, gap=gap), self.assertRaises(VerificationError):
                m.select_cases(mode, gap)

    def test_timing(self):
        self.assertEqual(m.elapsed_ms(1_000_000, 3_000_000), 2)
        self.assertEqual(m.elapsed_ms(5, 5), 0)  # genuine equal tick
        v = m.restart_metrics(0, 1_000_000, 2_000_000, 2_000_000, 5_000_000)
        self.assertEqual(v["dispatch_to_first_caught_up_ms"], 2)
        self.assertEqual(v["return_to_first_caught_up_ms"], 1)
        self.assertTrue(v["caught_up_on_first_reachable_observation"])
        for a, b in ((None, 1), (True, 2), (-1, 1), (1, 0), (0, float("inf")), (0, float("nan"))):
            with self.subTest(a=a, b=b), self.assertRaises(VerificationError):
                m.elapsed_ms(a, b)

    def test_missing_recovery_timestamp(self):
        for times in ((0, 1, None, 2, 3), (0, 2, 1, 3, 4), (0, 1, 3, 2, 4),
                      (0, 1, 2, 3, None), (0, 1, 2, 3, 2)):
            with self.subTest(times=times), self.assertRaises(VerificationError):
                m.restart_metrics(*times)

    def test_latency_definition(self):
        samples = m.latency_summary([1, 2, 3, 10])
        self.assertEqual(samples["count"], 4)
        self.assertEqual(samples["p95_ms"], 10)
        self.assertTrue(samples["p95_exploratory"])
        self.assertFalse(m.latency_summary(list(range(100)))["p95_exploratory"])
        self.assertIsNone(m.latency_summary([])["p95_ms"])


class HistoryTests(unittest.TestCase):
    def setUp(self):
        (self.initial, self.pre, self.marker, self.before, self.after,
         self.reads, self.expected) = fixture()

    def gap(self):
        return m.validate_gap(self.before, self.after, self.reads, 10, self.expected, MEMBERS)

    def test_exact_gap(self):
        self.assertEqual(self.gap(), {"w0": 3, "w1": 13, "actual_gap": 10, "read_count": 10,
                                      "extra_noop_indices": [], "comparable": True})

    def test_extra_noop_gap_is_not_comparable(self):
        _, _, _, before, after, reads, expected = fixture(extra=True)
        v = m.validate_gap(before, after, reads, 10, expected, MEMBERS)
        self.assertEqual(v["actual_gap"], 11)
        self.assertEqual(v["extra_noop_indices"], [4])
        self.assertFalse(v["comparable"])

    def test_failed_read(self):
        self.reads[0]["status"] = 504
        with self.assertRaises(VerificationError):
            self.gap()

    def test_unknown_read(self):
        self.reads[0]["body"] = {"outcome": "OUTCOME_UNKNOWN"}
        with self.assertRaises(VerificationError):
            self.gap()

    def test_reused_invocation(self):
        self.reads[1]["body"]["invocation_id"] = self.reads[0]["body"]["invocation_id"]
        with self.assertRaises(VerificationError):
            self.gap()

    def test_wrong_read_index(self):
        self.reads[1]["body"]["applied_index"] = self.reads[0]["body"]["applied_index"]
        with self.assertRaises(VerificationError):
            self.gap()

    def test_wrong_read_target(self):
        self.reads[0]["body"]["event_id"] = "wrong"
        with self.assertRaises(VerificationError):
            self.gap()

    def test_wrong_availability(self):
        self.reads[0]["body"]["seats"][0]["available"] = True
        with self.assertRaises(VerificationError):
            self.gap()

    def test_integer_availability_rejected(self):
        self.reads[0]["body"]["seats"][0]["available"] = 0
        with self.assertRaises(VerificationError):
            self.gap()

    def test_wrong_node(self):
        self.reads[0]["node"] = "node2"
        with self.assertRaises(VerificationError):
            self.gap()

    def test_overlapping_read_observations(self):
        self.reads[1]["start_ns"] = self.reads[0]["start_ns"]
        with self.assertRaises(VerificationError):
            self.gap()

    def test_missing_read(self):
        self.reads.pop()
        with self.assertRaises(VerificationError):
            self.gap()

    def test_extra_command(self):
        idx = self.after["applied"] + 1
        self.after["prefix"].append(row(idx, "READ_SEATS", {"request_id": invocation(idx), "event_id": EVENT}))
        self.after["applied"] = self.after["commit"] = idx
        with self.assertRaises(VerificationError):
            self.gap()

    def test_noncontiguous_history(self):
        self.after["prefix"][-1][0] += 1
        with self.assertRaises(VerificationError):
            self.gap()

    def test_changed_prior_prefix(self):
        self.after["prefix"][0][1] = 2
        with self.assertRaises(VerificationError):
            self.gap()

    def test_changed_business(self):
        for key in ("digest", "bookings", "results", "events", "seats"):
            with self.subTest(key=key):
                saved = deepcopy(self.after[key])
                self.after[key] = "bad"
                with self.assertRaises(VerificationError):
                    self.gap()
                self.after[key] = saved

    def test_false_marker_response(self):
        self.marker["body"]["booking_id"] = "fake"
        with self.assertRaises(VerificationError):
            m.validate_marker(self.initial, self.before, self.pre, self.marker, MARKER, MEMBERS)

    def test_marker_missing_durable_result(self):
        self.before["results"].clear()
        with self.assertRaises(VerificationError):
            m.validate_marker(self.initial, self.before, self.pre, self.marker, MARKER, MEMBERS)

    def test_marker_wrong_fingerprint(self):
        self.before["results"][0][1] = "wrong"
        with self.assertRaises(VerificationError):
            m.validate_marker(self.initial, self.before, self.pre, self.marker, MARKER, MEMBERS)

    def test_marker_must_be_available_first(self):
        self.pre["body"]["seats"][0]["available"] = False
        with self.assertRaises(VerificationError):
            m.validate_marker(self.initial, self.before, self.pre, self.marker, MARKER, MEMBERS)

    def test_fresh_initial(self):
        with self.assertRaises(VerificationError):
            m.validate_initial(self.before)

    def test_recovery_exact(self):
        self.assertEqual(m.validate_recovery(self.before, self.after, [deepcopy(self.after) for _ in MEMBERS],
                                            13, 3), self.after)

    def test_recovery_noop_advance(self):
        advanced = deepcopy(self.after)
        advanced["prefix"].append(row(14, term=2))
        advanced["commit"] = advanced["applied"] = 14
        self.assertEqual(m.validate_recovery(self.before, self.after, [deepcopy(advanced) for _ in MEMBERS],
                                            13, 3)["applied"], 14)

    def test_recovery_commit_applied_mismatch(self):
        copies = [deepcopy(self.after) for _ in MEMBERS]
        copies[1]["commit"] += 1
        with self.assertRaises(VerificationError):
            m.validate_recovery(self.before, self.after, copies, 13, 3)

    def test_recovery_wrong_watermark(self):
        copies = [deepcopy(self.after) for _ in MEMBERS]
        copies[1]["commit"] = copies[1]["applied"] = 12
        copies[1]["prefix"].pop()
        with self.assertRaises(VerificationError):
            m.validate_recovery(self.before, self.after, copies, 13, 3)

    def test_recovery_divergent_fields(self):
        for key in ("prefix", "digest", "bookings", "results", "events", "seats"):
            with self.subTest(key=key):
                copies = [deepcopy(self.after) for _ in MEMBERS]
                copies[1][key] = [] if key != "digest" else "bad"
                with self.assertRaises(VerificationError):
                    m.validate_recovery(self.before, self.after, copies, 13, 3)

    def test_recovery_no_hidden_business_change(self):
        copies = [deepcopy(self.after) for _ in MEMBERS]
        for s in copies:
            s["results"].clear()
        with self.assertRaises(VerificationError):
            m.validate_recovery(self.before, self.after, copies, 13, 3)

    def test_recovery_unexpected_post_gap_read(self):
        advanced = deepcopy(self.after)
        advanced["prefix"].append(row(14, "READ_SEATS", {"request_id": invocation(14), "event_id": EVENT}))
        advanced["commit"] = advanced["applied"] = 14
        with self.assertRaises(VerificationError):
            m.validate_recovery(self.before, self.after, [deepcopy(advanced) for _ in MEMBERS], 13, 3)

    def test_recovery_missing_node(self):
        with self.assertRaises(VerificationError):
            m.validate_recovery(self.before, self.after, [self.after, self.after], 13, 3)


class EncodingTests(unittest.TestCase):
    def test_exact_body_length(self):
        _, _, _, before, after, _, _ = fixture()
        with patch.object(httpx.Client, "send", side_effect=AssertionError("network send")):
            result = m.estimate_append_body_bytes(after["prefix"], 3, 13, 1, "node1", 100)
        payload = {"term": 1, "leader_id": "node1", "prev_log_index": 3,
                   "prev_log_term": 1, "leader_commit": 13,
                   "entries": [{"index": i, "term": t, "command": json.loads(raw)}
                               for i, t, raw in after["prefix"][3:]]}
        env = {"message_id": result["message_id"], "sender_id": "node1", "lamport": 100,
               "correlation_id": None, "payload": payload}
        actual = len(httpx.Request("POST", "http://unused", json=env).content)
        self.assertEqual(result["suffix_body_bytes"], actual)
        self.assertEqual(result["entries"], 10)
        self.assertGreater(actual, result["heartbeat_body_bytes"])
        self.assertEqual(result["body_bytes_per_entry"], actual/10)
        self.assertIn("not_traffic", result["kind"])

    def test_empty_heartbeat(self):
        result = m.estimate_append_body_bytes([], 0, 0, 1, "node1", 0)
        self.assertEqual(result["suffix_body_bytes"], result["heartbeat_body_bytes"])
        self.assertIsNone(result["body_bytes_per_entry"])

    def test_invalid_boundaries_metadata(self):
        prefix = [row(1)]
        for args in ((True, 1, 1, "node1", 1), (0, 2, 1, "node1", 1),
                     (1, 0, 1, "node1", 1), (0, 1, 0, "node1", 1),
                     (0, 1, 1, "", 1), (0, 1, 1, "node1", -1),
                     (0, 1, 1, "node1", 2**53)):
            with self.subTest(args=args), self.assertRaises(INVALID):
                m.estimate_append_body_bytes(prefix, *args)

    def test_invalid_history(self):
        for prefix, term in (([row(2)], 1), ([row(1, term=2)], 1),
                             ([[1, 1, '{"type":"NOOP","type":"NOOP","payload":{},"ordering_key":null}']], 1),
                             ([[1, 1, '{"type":"BOOK","payload":{},"ordering_key":null}']], 1)):
            with self.subTest(prefix=prefix), self.assertRaises(INVALID):
                m.estimate_append_body_bytes(prefix, 0, 1, term, "node1", 1)


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        self.lab = Mock()
        self.lab.name = "owned-testing"
        self.lab.members = {n: f"http://127.0.0.1:{8000+i}" for i, n in enumerate(MEMBERS, 1)}
        self.identity = {"id": "fake-id", "mounts": ["owned-volume"], "started_at": "old"}
        self.proof = {"method": "Docker SIGKILL", "exit_code": 137, "exit_verified": True,
                      "port_closed": True, "oom_killed": False, "identity_before": self.identity,
                      "identity_stopped": self.identity, "return_ns": 11, "stop_ns": 12,
                      "port_proof": {"port": 8002, "connection": "refused", "published_ports": {}}}

    def test_stop_requires_follower_and_port_proof(self):
        m.verify_stop(self.lab, "node2", "node1", self.identity, self.proof)
        for target, changes in (("node1", {}), ("node2", {"exit_code": 0}),
                                ("node2", {"port_closed": False}), ("node2", {"port_proof": {}}),
                                ("node2", {"identity_stopped": {}})):
            with self.subTest(target=target, changes=changes), self.assertRaises(VerificationError):
                m.verify_stop(self.lab, target, "node1", self.identity, {**self.proof, **changes})

    def test_restart_same_identity_volume(self):
        m.verify_restart(self.lab, "node2", self.identity, {**self.identity, "started_at": "new"})
        for changes in ({"id": "other"}, {"mounts": []}, {"started_at": "old"}):
            with self.subTest(changes=changes), self.assertRaises(VerificationError):
                m.verify_restart(self.lab, "node2", self.identity,
                                 {**self.identity, "started_at": "new", **changes})

    def test_deadline(self):
        trial = m.RecoveryTrial(self.lab, 10, Mock(), Mock())
        trial.sweep = Mock(return_value={})
        with patch.object(m, "DEADLINE_S", .001), patch.object(m, "POLL_S", 0):
            with self.assertRaisesRegex(VerificationError, "timed out"):
                trial.wait_cluster(MEMBERS)

    def test_cleanup_on_startup_failure(self):
        self.lab.up.side_effect = RuntimeError("startup failure")
        with patch.object(m, "_cleanup") as close, redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                m.measure_trial(3, 10, {"git_tree": "tree"}, lab_factory=lambda _: self.lab)
        close.assert_called_once_with(self.lab)

    def test_cleanup_on_preflight_failure_does_not_touch_cluster(self):
        self.lab.preflight.side_effect = OSError("occupied port")
        with patch.object(m, "_cleanup") as close, redirect_stdout(io.StringIO()):
            with self.assertRaises(OSError):
                m.measure_trial(3, 10, {"git_tree": "tree"}, lab_factory=lambda _: self.lab)
        close.assert_not_called()
        self.lab.up.assert_not_called()

    def test_cleanup_failure_not_success(self):
        trial = Mock()
        trial.run.return_value = {"comparable": True}
        deployment = {"node1": {"timings": dict(zip(m.TIMING_KEYS, (150, 750, 1500, 300))),
                                 "image_id": "image", "python": "3.12", "packages": {}}}
        with patch.object(m, "_deployment", return_value=deployment), \
                patch.object(m, "_cleanup", side_effect=VerificationError("cleanup failure")), \
                redirect_stdout(io.StringIO()) as log:
            with self.assertRaises(VerificationError):
                m.measure_trial(3, 10, {"git_tree": "tree"}, lab_factory=lambda _: self.lab,
                                trial_factory=lambda *a: trial)
        self.assertIn("cleanup_failed", log.getvalue())
        self.assertNotIn("recovery_summary", log.getvalue())

    def test_incomparable_explicit_nonzero_after_cleanup(self):
        trial = Mock()
        trial.run.return_value = {"comparable": False, "safety_verified": True}
        deployment = {"node1": {"timings": dict(zip(m.TIMING_KEYS, (150, 750, 1500, 300))),
                                 "image_id": "image", "python": "3.12", "packages": {}}}
        with patch.object(m, "_deployment", return_value=deployment), \
                patch.object(m, "_cleanup", return_value={"owned_containers_removed": True}) as close, \
                redirect_stdout(io.StringIO()) as log:
            with self.assertRaisesRegex(VerificationError, "incomparable"):
                m.measure_trial(3, 10, {"git_tree": "tree"}, lab_factory=lambda _: self.lab,
                                trial_factory=lambda *a: trial)
        close.assert_called_once_with(self.lab)
        self.assertIn('"verification": "INCOMPARABLE"', log.getvalue())

    def test_actual_cleanup_checks_containers(self):
        self.lab.command.return_value = "still-running-owned-container"
        with self.assertRaisesRegex(VerificationError, "containers remain"):
            m._cleanup(self.lab)
        self.lab.close.assert_called_once()


class RunnerSimulationTests(unittest.TestCase):
    def test_full_runner_order_and_actual_recovery_oracle(self):
        # All network/containers are synthetic; exercise the real runner and
        # history validators, not a substitute for an actual Docker trial.
        from time import perf_counter_ns

        lab = Mock()
        lab.members = {n: f"http://127.0.0.1:{8000+i}" for i, n in enumerate(MEMBERS, 1)}
        lab.owned = {n: {"id": n, "mounts": [n], "started_at": "original"} for n in MEMBERS}
        lab.live_identity.side_effect = lambda n: lab.owned[n]
        lab.identities.side_effect = lambda names: {n: lab.owned[n] for n in names}
        trace = Mock(run_id="trial")
        prefix = [row(1)]
        marker = None
        stopped = False
        restarted = False
        gaps = 0

        def snapshot(node):
            self.assertFalse(stopped and node == "node2")
            data = snap(prefix, marked=marker is not None)
            if marker:
                rid = marker["request_id"]
                data["bookings"] = [[rid, EVENT, "A01", marker["client_id"], rid]]
                data["results"] = [[rid, fingerprint(marker), "CONFIRMED",
                                    json.dumps(result_body(rid, "CONFIRMED")), 3]]
            return data

        lab.workload_snapshot.side_effect = snapshot

        def get(url, **kw):
            nonlocal gaps
            if url.endswith("/cluster/status"):
                node = MEMBERS[int(url.split(":800")[1][0])-1]
                if stopped and node == "node2":
                    raise httpx.ConnectError("stopped")
                idx = len(prefix)
                body = dict(node_id=node, role="LEADER" if node == "node1" else "FOLLOWER",
                            term=1, leader_id="node1", commit_index=idx, last_applied=idx,
                            last_log_index=idx, lamport=1000+idx)
                return httpx.Response(200, json=body, request=httpx.Request("GET", url))
            self.assertFalse(restarted, "read after restart dispatch")
            self.assertTrue(url.startswith(lab.members["node1"]))
            idx = len(prefix)+1
            rid = invocation(idx)
            prefix.append(row(idx, "READ_SEATS", {"request_id": rid, "event_id": EVENT}))
            gaps += int(stopped)
            return httpx.Response(200, json=read_obs(idx, rid, booked=marker is not None)["body"])

        def post(url, *, json, **kw):
            nonlocal marker
            self.assertFalse(stopped or restarted)
            marker = json
            prefix.append(row(3, "BOOK", marker))
            return httpx.Response(201, json={**result_body(marker["request_id"], "CONFIRMED"),
                                             "applied_index": 3, "original_applied_index": 3,
                                             "replayed": False})

        def kill(node, callback):
            nonlocal stopped
            self.assertEqual(node, "node2")
            self.assertEqual(len(prefix), 3)
            result = callback()
            stopped = True
            ident = lab.owned[node]
            return {**result, "return_ns": perf_counter_ns(), "stop_ns": perf_counter_ns(),
                    "method": "Docker SIGKILL", "exit_code": 137, "exit_verified": True,
                    "port_closed": True, "oom_killed": False, "identity_before": ident,
                    "identity_stopped": ident, "port_proof": {"port": 8002,
                        "connection": "refused", "published_ports": {}}}

        def restart(node, proof):
            nonlocal stopped, restarted
            self.assertTrue(stopped)
            self.assertEqual(gaps, 10)
            stopped = False
            restarted = True
            lab.owned[node] = {**lab.owned[node], "started_at": "new"}

        lab.hard_kill.side_effect = kill
        lab.assert_down = Mock(side_effect=lambda node: self.assertTrue(stopped and node == "node2"))
        lab.restart_owned.side_effect = restart
        client = Mock()
        client.get.side_effect = get
        client.post.side_effect = post
        with patch.object(m, "STABLE_S", 0), patch.object(m, "POLL_S", 0):
            summary = m.RecoveryTrial(lab, 10, trace, client).run()
        self.assertTrue(summary["comparable"])
        self.assertTrue(summary["safety_verified"])
        self.assertEqual((summary["w0"], summary["w1"], summary["final_watermark"]), (3, 13, 13))
        self.assertEqual(summary["read_count"], 10)
        self.assertEqual(summary["payload_estimate"]["entries"], 10)
        self.assertEqual(summary["restart"]["first_reachable_ns"],
                         summary["restart"]["first_caught_up_ns"])
        client.post.assert_called_once()

    def test_resolved_deployment(self):
        lab = Mock()
        lab.members = {n: f"http://127.0.0.1:{8000+i}" for i, n in enumerate(MEMBERS, 1)}
        lab.live_identity.side_effect = lambda n: {"id": n}
        lab.inspect_id.return_value = {"Image": "sha256:demo", "Config": {"Image": "ftb-node:local"}}
        times = dict(zip(m.TIMING_KEYS, (150, 750, 1500, 300)))

        def command(*args):
            if args[0] == "config":
                return json.dumps({"services": {n: {"environment": {"NODE_ID": n,
                                        "FTB_ENABLE_FAULTS": "0"}} for n in MEMBERS}})
            compile(args[-1], "<container metadata>", "exec")
            return json.dumps({"node_id": args[2],
                               "cluster_members": {n: f"http://{n}:8000" for n in MEMBERS},
                               "timings": times, "python": "3.12.3", "packages": {"httpx": "demo"}})
        lab.command.side_effect = command
        self.assertEqual(set(m._deployment(lab)), set(MEMBERS))
