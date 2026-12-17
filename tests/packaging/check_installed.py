"""Compile consumers without source search paths and test the installed package."""
import json
import os
from pathlib import Path
import select
import socket
import struct
import subprocess
import sys
import unittest

WORKSPACE = Path(__file__).resolve().parents[2]
PREFIX = Path(os.environ["CONDA_PREFIX"])
MOJO = PREFIX / "bin/mojo"
BUILD = WORKSPACE / "build"
sys.path.insert(0, str(WORKSPACE / "tests"))
sys.path.insert(0, str(WORKSPACE / "scripts"))
from build import TARGETS, TEST_TARGETS
from test_integration import Peer, frame, request


def compile_consumer(source, target, native=None):
    """Use only the active SDK's default import path and the installed bridge."""
    command = [str(MOJO), "build", str(source), "-o", str(target)]
    if native is not None:
        command.extend(("-Xlinker", str(native), "-Xlinker", "-lz"))
    return subprocess.run(command, cwd=WORKSPACE, text=True, capture_output=True, timeout=120)


def build_consumers():
    """Build the existing fixtures against the installed precompiled package."""
    BUILD.mkdir(exist_ok=True)
    for name in TEST_TARGETS:
        result = compile_consumer(WORKSPACE / TARGETS[name], BUILD / name,
                                  PREFIX / "lib/mojolt/transport.o")
        if result.returncode:
            raise RuntimeError(result.stdout + result.stderr)
        print(f"Built installed consumer {name}", flush=True)


class InstalledPackageTests(unittest.TestCase):
    def test_package_metadata_and_layout(self):
        records = list((PREFIX / "conda-meta").glob("mojolt-*.json"))
        self.assertEqual(len(records), 1)
        record = json.loads(records[0].read_text())
        self.assertEqual(record["name"], "mojolt")
        self.assertEqual(record["version"], os.environ["MOJOLT_EXPECTED_VERSION"])
        self.assertEqual(record["build"], os.environ["MOJOLT_EXPECTED_BUILD"])
        self.assertEqual(record["sha256"], os.environ["MOJOLT_EXPECTED_SHA256"])
        self.assertIn("mojo-compiler ==1.2.0", record["depends"])
        self.assertIn("__glibc >=2.34", record["depends"])
        for name in ("lib/mojo/mojolt.mojoc", "lib/mojolt/transport.o",
                     "lib/libmojolt_native.a", "include/mojolt/threading.h",
                     "include/mojolt/control.h", "include/mojolt/uring.h", "share/licenses/mojolt/LICENSE"):
            with self.subTest(path=name):
                self.assertIn(name, record["files"])
                self.assertTrue((PREFIX / name).is_file())
        self.assertFalse((WORKSPACE / "src").exists())
        self.assertFalse((BUILD / "source").exists())
        version = subprocess.check_output([str(MOJO), "--version"], text=True)
        self.assertTrue(version.startswith("Mojo 1.2.0 "), version)

    def test_import_without_source_search_path(self):
        target = BUILD / "imports"
        result = compile_consumer(WORKSPACE / "tests/smoke.mojo", target)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        result = subprocess.run([str(target)], text=True, capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("imports ok", result.stdout)

    def test_native_link_is_required(self):
        result = compile_consumer(WORKSPACE / "tests/packaging/smoke.mojo", BUILD / "unlinked")
        self.assertNotEqual(result.returncode, 0, "Native symbols unexpectedly resolved without a bridge")
        self.assertRegex(result.stderr, r"ws_now_ms|mojolt_")

    def test_object_and_static_native_symbols(self):
        for mode, native in (("object", PREFIX / "lib/mojolt/transport.o"),
                             ("static", PREFIX / "lib/libmojolt_native.a")):
            with self.subTest(mode=mode):
                target = BUILD / f"smoke-{mode}"
                result = compile_consumer(WORKSPACE / "tests/packaging/smoke.mojo", target, native)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                result = subprocess.run([str(target)], text=True, capture_output=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn("installed imports and native symbols ok", result.stdout)

    def exercise_server(self, target, workers):
        """Exchange text/binary messages and complete the server's close handshake."""
        process = subprocess.Popen([str(target), str(workers)], cwd=WORKSPACE,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            self.assertTrue(select.select([process.stdout], [], [], 15)[0], "Server startup timed out")
            line = process.stdout.readline().strip()
            self.assertTrue(line.startswith("READY "), line)
            port = int(line.split()[1])
            client = subprocess.run([str(BUILD / "client-fixture"), f"ws://127.0.0.1:{port}/"],
                                    text=True, capture_output=True, timeout=10)
            self.assertEqual(client.returncode, 0, client.stdout + client.stderr)
            self.assertIn("client ok", client.stdout)
            with socket.create_connection(("127.0.0.1", port), timeout=3) as sock:
                peer = Peer(sock)
                sock.sendall(request())
                self.assertIn(b"101 Switching Protocols", peer.headers())
                for opcode, payload in ((1, "Pixi Привет 🌍\x00".encode()),
                                        (2, bytes(range(256)) * 1024)):
                    sock.sendall(frame(payload, opcode))
                    self.assertEqual(peer.recv_frame(), (opcode, payload))
                sock.sendall(frame(b"shutdown", 1))
                opcode, payload = peer.recv_frame()
                self.assertEqual(opcode, 8)
                self.assertEqual(struct.unpack("!H", payload[:2])[0], 1001)
                sock.sendall(frame(payload, 8))
            process.wait(timeout=5)
            self.assertEqual(process.returncode, 0, process.stderr.read())
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate()

    def test_standalone_websocket_object_and_static(self):
        for mode, native in (("object", PREFIX / "lib/mojolt/transport.o"),
                             ("static", PREFIX / "lib/libmojolt_native.a")):
            target = WORKSPACE / "app" if mode == "object" else BUILD / "standalone-static"
            if mode == "static":
                result = compile_consumer(WORKSPACE / "app.mojo", target, native)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertTrue(target.is_file())
            for workers in (1, 2):
                with self.subTest(mode=mode, workers=workers):
                    self.exercise_server(target, workers)


def main():
    if (WORKSPACE / "src").exists() or (WORKSPACE / "build/source").exists():
        raise SystemExit("Installed tests must not contain a Mojolt source package")
    build_consumers()
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(InstalledPackageTests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    if not result.wasSuccessful():
        raise SystemExit(1)
    subprocess.run([sys.executable, "scripts/test.py", "--no-build"], cwd=WORKSPACE, check=True)


if __name__ == "__main__":
    main()
