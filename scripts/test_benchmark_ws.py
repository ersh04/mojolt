"""Validate synchronized workloads, pooled latency metrics and failure reports."""
import importlib.util
import json
import io
from types import SimpleNamespace
from unittest.mock import Mock
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("benchmark_ws", Path(__file__).with_name("benchmark_ws.py"))
BENCH = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(BENCH)


class BenchmarkValidation(unittest.TestCase):
    def metrics(self, responses=100, bucket=100):
        histogram = [0] * BENCH.HIST_TOTAL
        histogram[bucket] = responses
        return dict(schema=1, connections=16, depth=4, payload_bytes=64, responses=responses,
                    rtt_sum_ns=responses * bucket * 1000, measure_start_ns=9_000_000_000,
                    real_start_ns=9_000_000_000, end_ns=11_000_000_000,
                    cpu_seconds=.5, errors=0, histogram=histogram)

    def validate(self, row):
        BENCH.validate_metrics(row, 16, 4, 64, 2, 9_000_000_000)

    def test_smt_siblings_and_sparse_affinity(self):
        topology = {2: (0, 0), 3: (0, 0), 8: (0, 1), 9: (0, 1), 20: (1, 0)}

        def read(path):
            cpu = int(path.parent.parent.name[3:])
            return str(topology[cpu][0 if path.name == "physical_package_id" else 1])

        with patch.object(BENCH.os, "sched_getaffinity", return_value=set(topology)), patch.object(Path, "read_text", read):
            self.assertEqual(BENCH.physical_cpus(), [2, 8, 20])

    def test_one_connection_uses_one_generator(self):
        self.assertEqual(BENCH.split_connections(1, [2, 4, 6]), [(2, 1)])

    def test_connections_are_distributed_without_loss(self):
        self.assertEqual(BENCH.split_connections(1000, [2, 4, 6]), [(2, 334), (4, 333), (6, 333)])
        self.assertEqual(BENCH.split_connections(2, [2, 4, 6]), [(2, 1), (4, 1)])

    def test_successful_measurement(self):
        self.validate(self.metrics())

    def test_workload_or_generator_errors_fail(self):
        for changes in (dict(errors=1), dict(connections=15), dict(depth=16),
                        dict(payload_bytes=65), dict(responses=0)):
            with self.subTest(changes=changes), self.assertRaises(RuntimeError):
                self.validate(self.metrics() | changes)

    def test_invalid_schema_or_counter_types_fail(self):
        for changes in (dict(schema=2), dict(schema=True), dict(responses=100.0), dict(errors=False),
                        dict(rtt_sum_ns=-1), dict(measure_start_ns=None)):
            with self.subTest(changes=changes), self.assertRaises(RuntimeError):
                self.validate(self.metrics() | changes)

    def test_invalid_cpu_time_fails(self):
        for value in (float("nan"), float("inf"), -.5, None, True):
            with self.subTest(value=value), self.assertRaises(RuntimeError):
                self.validate(self.metrics() | dict(cpu_seconds=value))

    def test_corrupt_histograms_fail(self):
        for histogram in ([], [0] * BENCH.HIST_TOTAL, [-1] * BENCH.HIST_TOTAL,
                          [1.0] * BENCH.HIST_TOTAL, None):
            with self.subTest(kind=type(histogram)), self.assertRaises(RuntimeError):
                self.validate(self.metrics() | dict(histogram=histogram))

    def test_truncated_or_stalled_measurement_fails(self):
        for end in (9_500_000_000, 14_000_000_000):
            with self.subTest(end=end), self.assertRaises(RuntimeError):
                self.validate(self.metrics() | dict(end_ns=end))

    def test_unsynchronized_measurements_fail(self):
        for changes in (dict(measure_start_ns=9_000_000_001),
                        dict(real_start_ns=8_999_999_999),
                        dict(real_start_ns=9_300_000_000)):
            with self.subTest(changes=changes), self.assertRaises(RuntimeError):
                self.validate(self.metrics() | changes)

    def test_latency_uses_weighted_counters_and_pooled_histograms(self):
        metrics = BENCH.aggregate([self.metrics(198, 100), self.metrics(2, 2000)])
        self.assertEqual(metrics["responses"], 200)
        self.assertEqual(metrics["requests_per_sec"], 100)
        self.assertAlmostEqual(metrics["mean_rtt_ms"], .119)
        self.assertEqual(metrics["p99_ms"], .1)
        self.assertEqual(metrics["generator_cpu_pct"], 50)

    def test_percentile_uses_nearest_rank(self):
        histogram = [0] * BENCH.HIST_TOTAL
        histogram[10], histogram[20] = 99, 2
        self.assertEqual(BENCH.percentile(histogram), .020)

    def test_empty_histogram_has_no_percentile(self):
        with self.assertRaises(RuntimeError):
            BENCH.percentile([0] * BENCH.HIST_TOTAL)

    def test_histogram_coarse_and_overflow_buckets(self):
        for bucket, expected in ((10000, 10.05), (10001, 10.15), (20000, 1010)):
            row = self.metrics(bucket=bucket)
            self.assertAlmostEqual(BENCH.aggregate([row])["p99_ms"], expected)
            self.assertEqual(BENCH.aggregate([row])["histogram_overflow"], 100 if bucket == 20000 else 0)

    def test_case_selection(self):
        self.assertEqual(BENCH.case_argument("1000/16"), (1000, 16))
        for value in ("0/4", "1/0", "1001/1", "1/513", "1/2/3", "bad"):
            with self.subTest(value=value), self.assertRaises(BENCH.argparse.ArgumentTypeError):
                BENCH.case_argument(value)

    def test_summary_separates_depths_and_uses_run_medians(self):
        results = []
        for rate, avg, p99 in ((10, .1, .2), (20, .2, .4), (900, 6, 8)):
            results.append(dict(mode="pipeline", connections=16, depth=4,
                                metrics=dict(requests_per_sec=rate, mean_rtt_ms=avg, p99_ms=p99),
                                cpu=dict(server_cpu_pct=95, client_cpu_pct=80)))
        results.append(dict(mode="pipeline", connections=16, depth=16,
                            metrics=dict(requests_per_sec=500, mean_rtt_ms=1, p99_ms=2),
                            cpu=dict(server_cpu_pct=None, client_cpu_pct=90)))
        metadata = dict(server_cpus=[0], client_cpus=[2, 4, 6], payload=64,
                        warmup=5, duration=30, repeats=3, cases=[(16, 4), (16, 16)])
        with tempfile.TemporaryDirectory() as tmp, patch.dict(BENCH.os.environ, {"GITHUB_STEP_SUMMARY": ""}):
            directory = Path(tmp)
            BENCH.report(directory, results, metadata)
            rows = json.loads((directory / "summary.json").read_text())
            self.assertEqual(rows[0]["responses_per_sec"], 20)
            self.assertEqual(rows[0]["mean_rtt_ms"], .2)
            self.assertEqual(rows[0]["p99_ms"], .4)
            self.assertEqual(rows[1]["responses_per_sec"], 500)
            self.assertIsNone(rows[1]["server_cpu_pct"])
            self.assertIn("FAILED / incomplete", (directory / "summary.md").read_text())

    def test_partial_generator_startup_stops_started_children(self):
        args = SimpleNamespace(bench=Path("/bin/false"), payload=64, warmup=1, duration=1)
        child = SimpleNamespace(stdin=io.BytesIO(), stdout=io.BytesIO())
        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(BENCH.subprocess, "Popen", side_effect=[child, OSError("spawn failed")]):
                with patch.object(BENCH, "stop") as stop:
                    with self.assertRaises(OSError):
                        BENCH.run_case(args, Path(tmp), Mock(), 1234, [2, 4], 16, 4, 1)
                    stop.assert_called_once_with(child)
        self.assertTrue(child.stdin.closed)
        self.assertTrue(child.stdout.closed)

    def test_unready_generator_stops_and_fails(self):
        args = SimpleNamespace(bench=Path("/bin/false"), payload=64, warmup=1, duration=1)
        child = SimpleNamespace(stdin=io.BytesIO(), stdout=io.BytesIO(b"unexpected"))
        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(BENCH.subprocess, "Popen", return_value=child):
                with patch.object(BENCH.select, "select", return_value=([child.stdout], [], [])):
                    with patch.object(BENCH, "stop") as stop:
                        with self.assertRaisesRegex(RuntimeError, "become ready"):
                            BENCH.run_case(args, Path(tmp), Mock(), 1234, [2], 1, 1, 1)
                        stop.assert_called_once_with(child)
        self.assertTrue(child.stdin.closed)
        self.assertTrue(child.stdout.closed)

    def test_empty_failure_report_reaches_actions_summary(self):
        metadata = dict(server_cpus=[0], client_cpus=[2], payload=64,
                        warmup=5, duration=30, repeats=3, cases=[(1, 1)])
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            summary = directory / "actions.md"
            with patch.dict(BENCH.os.environ, {"GITHUB_STEP_SUMMARY": str(summary)}):
                BENCH.report(directory, [], metadata)
            self.assertIn("FAILED / incomplete", summary.read_text())
            self.assertEqual(json.loads((directory / "summary.json").read_text()), [])


if __name__ == "__main__":
    unittest.main()
