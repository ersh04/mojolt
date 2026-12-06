"""Validate benchmark metrics and allocation of independent physical cores."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("benchmark_ws", Path(__file__).resolve().parents[1] / "scripts/benchmark_ws.py")
BENCH = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(BENCH)


class BenchmarkValidation(unittest.TestCase):
    def metrics(self):
        return dict(duration_s="30", requests_per_sec="1000000", latency_avg_us="100",
                    latency_p99_us="200", success_rate_pct="100", connection_errors="0",
                    total_connections="16", total_requests="30000000")

    def test_smt_siblings_and_sparse_affinity(self):
        topology = {2: (0, 0), 3: (0, 0), 8: (0, 1), 9: (0, 1), 20: (1, 0)}

        def read(path):
            cpu = int(path.parent.parent.name[3:])
            return str(topology[cpu][0 if path.name == "physical_package_id" else 1])

        with patch.object(BENCH.os, "sched_getaffinity", return_value=set(topology)), patch.object(Path, "read_text", read):
            self.assertEqual(BENCH.physical_cpus(), [2, 8, 20])

    def test_successful_measurement(self):
        BENCH.validate_metrics(self.metrics(), 16, 30)

    def test_connection_errors_fail_even_with_responses(self):
        for changes in ({"connection_errors": "1"}, {"success_rate_pct": "99.9"},
                        {"total_connections": "15"}, {"total_requests": "0"}):
            with self.subTest(changes=changes), self.assertRaises(RuntimeError):
                BENCH.validate_metrics(self.metrics() | changes, 16, 30)

    def test_nonfinite_or_empty_measurements_fail(self):
        for key in ("requests_per_sec", "duration_s", "latency_avg_us", "latency_p99_us"):
            for value in ("nan", "inf", "-1", "0"):
                with self.subTest(key=key, value=value), self.assertRaises(RuntimeError):
                    BENCH.validate_metrics(self.metrics() | {key: value}, 16, 30)

    def test_truncated_measurement_fails(self):
        with self.assertRaises(RuntimeError):
            BENCH.validate_metrics(self.metrics() | {"duration_s": "10"}, 16, 30)

    def test_summary_uses_run_medians_and_converts_microseconds(self):
        results = []
        for rate, avg, p99 in ((10, 100, 200), (20, 200, 400), (900, 6000, 8000)):
            results.append(dict(mode="pipeline", connections=16,
                                metrics=dict(requests_per_sec=str(rate), latency_avg_us=str(avg), latency_p99_us=str(p99)),
                                cpu=dict(server_cpu_pct=195, client_cpu_pct=80)))
        metadata = dict(server_cpus=[0, 2], client_cpus=[4, 6], payload=64, warmup=5, duration=30, repeats=3)
        with tempfile.TemporaryDirectory() as tmp, patch.dict(BENCH.os.environ, {"GITHUB_STEP_SUMMARY": ""}):
            directory = Path(tmp)
            BENCH.report(directory, results, metadata)
            row = json.loads((directory / "summary.json").read_text())[0]
            self.assertEqual(row["responses_per_sec"], 20)
            self.assertEqual(row["mean_rtt_ms"], 0.2)
            self.assertEqual(row["p99_ms"], 0.4)
            self.assertIn("FAILED / incomplete", (directory / "summary.md").read_text())


if __name__ == "__main__":
    unittest.main()
