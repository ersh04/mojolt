"""Compile native platform boundaries with strict C11 diagnostics."""
import os
import shlex
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
BUILD = Path(os.environ.get("MOJOLT_BUILD_DIR", ROOT / "build"))


class NativeThreadingTests(unittest.TestCase):
    def test_native_lifecycle_and_notifications(self):
        with tempfile.TemporaryDirectory(prefix="mojolt-native-") as directory:
            target = str(Path(directory) / "native-test")
            subprocess.run([
                *shlex.split(os.environ.get("CC", "cc")), "-std=c11", "-Wall", "-Wextra",
                "-Werror", "-pedantic", "-pthread",
                *shlex.split(os.environ.get("CPPFLAGS", "")),
                *shlex.split(os.environ.get("CFLAGS", "")), "-I", str(ROOT / "native"),
                str(ROOT / "tests/native_threading.c"),
                str(ROOT / "native/threading.c"), str(ROOT / "native/control.c"),
                "-o", target,
            ], check=True, timeout=30)
            subprocess.run([target], check=True, timeout=15)

    def test_mojo_native_interoperability(self):
        result = subprocess.run([str(BUILD / "thread-interop")],
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("ok native Mojo interoperability", result.stdout)
