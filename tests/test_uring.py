"""Test io_uring notifications, epoll wakeups, cancellation and protocol interoperability."""
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
BUILD = Path(os.environ.get("MOJOLT_BUILD_DIR", ROOT / "build"))
FIXTURE = BUILD / "uring-fixture"


class IOUringTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.directory = tempfile.TemporaryDirectory(prefix="mojolt-uring-")
        cls.addClassCleanup(cls.directory.cleanup)
        cls.native = Path(cls.directory.name) / "native-uring"
        subprocess.run([
            *shlex.split(os.environ.get("CC", "cc")), "-std=c11", "-Wall", "-Wextra",
            "-Werror", "-pedantic", "-pthread", *shlex.split(os.environ.get("CPPFLAGS", "")),
            *shlex.split(os.environ.get("CFLAGS", "")), "-I", str(ROOT / "native"),
            str(ROOT / "tests/native_uring.c"), str(ROOT / "native/uring.c"),
            *shlex.split(os.environ.get("LDFLAGS", "")), "-o", str(cls.native),
        ], check=True, timeout=30)
        result = subprocess.run([str(FIXTURE), "probe"], capture_output=True, text=True, timeout=10, check=True)
        cls.available = result.stdout.strip() == "1"

    def test_native_eventfd_cancellation_generations_and_batches(self):
        result = subprocess.run([str(self.native)], capture_output=True, text=True, timeout=15)
        if result.returncode == 77:
            self.skipTest(result.stdout.strip())
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("ok io_uring", result.stdout)

    def test_native_wait_retries_after_signal_interruption(self):
        result = subprocess.run([str(self.native), "interrupt"], capture_output=True, text=True, timeout=15)
        if result.returncode == 77:
            self.skipTest(result.stdout.strip())
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("ok io_uring", result.stdout)

    def test_denied_setup_does_not_leak_descriptors(self):
        result = subprocess.run([str(self.native), "deny"], capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_backend_selection(self):
        for backend in ("epoll", "auto", "io_uring", "invalid"):
            with self.subTest(backend=backend):
                result = subprocess.run([str(FIXTURE), backend], capture_output=True, text=True, timeout=10)
                if backend == "invalid" or (backend == "io_uring" and not self.available):
                    self.assertNotEqual(result.returncode, 0)
                else:
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    expected = "epoll" if backend == "epoll" or not self.available else "io_uring"
                    self.assertEqual(result.stdout.strip(), expected)

    def test_auto_falls_back_and_explicit_backend_reports_denial(self):
        for backend in ("auto", "io_uring", "epoll"):
            with self.subTest(backend=backend):
                result = subprocess.run([str(self.native), "deny", str(FIXTURE), backend],
                                        capture_output=True, text=True, timeout=10)
                if backend == "io_uring":
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("io_uring initialization", result.stderr)
                else:
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assertEqual(result.stdout.strip(), "epoll")

    def test_denied_worker_startup_joins_partial_group(self):
        result = subprocess.run([
            str(self.native), "deny", str(BUILD / "worker-fixture"), "127.0.0.1", "2", "-", "io_uring",
        ], capture_output=True, text=True, timeout=10)
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("READY", result.stdout)

    def test_protocol_workers_and_tls_through_io_uring(self):
        if not self.available:
            self.skipTest("io_uring is unavailable in this environment")
        environment = os.environ.copy()
        environment["MOJOLT_IO_BACKEND"] = "io_uring"
        for pattern in ("test_integration.py", "test_workers.py", "test_tls.py"):
            with self.subTest(suite=pattern):
                result = subprocess.run([
                    sys.executable, "-m", "unittest", "discover", "-s", "tests", "-p", pattern, "-v",
                ], cwd=ROOT, env=environment, capture_output=True, text=True, timeout=120)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
