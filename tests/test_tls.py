"""Exercise native TLS with independent Python ssl peers and nonblocking sockets."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
import base64
import hashlib
from pathlib import Path
import select
import shlex
import shutil
import socket
import ssl
import struct
import subprocess
import tempfile
import threading
import time
import unittest
import test_integration as wire

ROOT = Path(__file__).resolve().parents[1]
BUILD = Path(os.environ.get("MOJOLT_BUILD_DIR", ROOT / "build"))
TLS_CLIENT = Path(os.environ.get("MOJOLT_TLS_CLIENT_FIXTURE", BUILD / "tls-client-fixture"))
TLS_SERVER = Path(os.environ.get("MOJOLT_TLS_SERVER_FIXTURE", BUILD / "tls-server-fixture"))


def available():
    result = subprocess.run([str(TLS_CLIENT), "available"],
                            capture_output=True, text=True, timeout=5, check=True)
    return result.stdout.strip() == "1"


@contextmanager
def server(cert, key, workers=1, host="127.0.0.1", minimum=12, maximum=13, pin=False, client_ca="-", sni=()):
    command = [str(TLS_SERVER), str(cert), str(key), str(workers), host,
               str(minimum), str(maximum)]
    command.extend(("pin" if pin else "-", os.environ.get("MOJOLT_IO_BACKEND", "epoll")))
    command.extend([str(client_ca), *map(str, sni)])
    with tempfile.TemporaryFile() as logs:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=logs, text=True)
        try:
            if not select.select([process.stdout], [], [], 10)[0]:
                raise AssertionError("TLS server startup timed out")
            line = process.stdout.readline().strip()
            if not line.startswith("READY "):
                logs.seek(0)
                raise AssertionError(line + logs.read().decode(errors="replace"))
            yield process, int(line.split()[1])
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate()


class TLSBuildTests(unittest.TestCase):
    def test_build_capability_and_disabled_diagnostic(self):
        enabled = available()
        if enabled:
            return
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            result = subprocess.run([str(TLS_CLIENT),
                                     f"wss://127.0.0.1:{listener.getsockname()[1]}/"],
                                    capture_output=True, text=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("TLS is disabled", result.stderr)


class TLSIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not available():
            raise unittest.SkipTest("Build with --tls openssl to exercise TLS")
        if not shutil.which("openssl"):
            raise unittest.SkipTest("openssl CLI is required for temporary test certificates")
        cls.directory = tempfile.TemporaryDirectory(prefix="mojolt-tls-")
        cls.addClassCleanup(cls.directory.cleanup)
        cls.path = Path(cls.directory.name)
        cls.ca, cls.ca_key = cls.path / "ca.pem", cls.path / "ca.key"
        cls.cert, cls.key = cls.path / "server.pem", cls.path / "server.key"
        cls.expired = cls.path / "expired.pem"
        def openssl(*arguments):
            result = subprocess.run(["openssl", *map(str, arguments)], capture_output=True, text=True, timeout=15)
            if result.returncode:
                raise RuntimeError(result.stderr)
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                "-subj", "/CN=Mojolt test CA", "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign",
                "-keyout", cls.ca_key, "-out", cls.ca)
        csr = cls.path / "server.csr"
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
                "-keyout", cls.key, "-out", csr)
        extensions = cls.path / "extensions.cnf"
        extensions.write_text("subjectAltName=DNS:localhost,IP:127.0.0.1,IP:::1\n"
                              "basicConstraints=critical,CA:FALSE\n"
                              "extendedKeyUsage=serverAuth\nkeyUsage=digitalSignature,keyEncipherment\n")
        openssl("x509", "-req", "-in", csr, "-CA", cls.ca, "-CAkey", cls.ca_key,
                "-set_serial", "2", "-days", "1", "-extfile", extensions, "-out", cls.cert)
        (cls.path / "index.txt").write_text("")
        (cls.path / "serial").write_text("1000\n")
        ca_config = cls.path / "ca.cnf"
        ca_config.write_text(
            f"[ca]\ndefault_ca=local\n[local]\ndatabase={cls.path / 'index.txt'}\n"
            f"serial={cls.path / 'serial'}\nnew_certs_dir={cls.path}\ncertificate={cls.ca}\n"
            f"private_key={cls.ca_key}\ndefault_md=sha256\npolicy=policy\n[policy]\ncommonName=supplied\n")
        openssl("ca", "-batch", "-notext", "-config", ca_config, "-startdate", "200101000000Z",
                "-enddate", "200102000000Z", "-in", csr, "-extfile", extensions, "-out", cls.expired)
        cls.dns_only = cls.path / "dns-only.pem"
        extensions.write_text("subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n")
        openssl("x509", "-req", "-in", csr, "-CA", cls.ca, "-CAkey", cls.ca_key,
                "-set_serial", "3", "-days", "1", "-extfile", extensions, "-out", cls.dns_only)

    def context(self, version=None):
        context = ssl.create_default_context(cafile=str(self.ca))
        if version:
            context.minimum_version = context.maximum_version = version
        return context

    def peer(self, port, context=None, host="127.0.0.1", hostname="localhost"):
        raw = socket.create_connection((host, port), timeout=3)
        try:
            sock = (context or self.context()).wrap_socket(raw, server_hostname=hostname)
            peer = wire.Peer(sock)
            sock.sendall(wire.request())
            self.assertIn(b"101 Switching Protocols", peer.headers())
            return peer
        except BaseException:
            raw.close()
            raise

    def close_peer(self, peer):
        try:
            peer.sock.sendall(wire.frame(struct.pack("!H", 1000), 8))
            self.assertEqual(peer.recv_frame()[0], 8)
            raw = peer.sock.unwrap()
            raw.close()
        finally:
            peer.sock.close()

    def test_mutual_tls(self):
        client_cert = self.path / "client.pem"
        ext = self.path / "client.cnf"
        ext.write_text("extendedKeyUsage=clientAuth\n")
        subprocess.run(["openssl", "x509", "-req", "-in", self.path / "server.csr",
                        "-CA", self.ca, "-CAkey", self.ca_key, "-set_serial", "4",
                        "-days", "1", "-extfile", ext, "-out", client_cert], check=True, capture_output=True)
        with server(self.cert, self.key, client_ca=self.ca) as (_, port):
            command = [TLS_CLIENT, f"wss://localhost:{port}/", self.ca, "12", "13"]
            rejected = subprocess.run(command, capture_output=True, timeout=5)
            self.assertNotEqual(rejected.returncode, 0)
            accepted = subprocess.run([*command, client_cert, self.key], capture_output=True, timeout=5)
            self.assertEqual(accepted.returncode, 0, accepted.stderr)

    def test_sni_and_reload_preserve_open_connections(self):
        current = self.path / "current.pem"
        current.write_bytes(self.cert.read_bytes())
        with server(current, self.key, sni=(self.dns_only, self.key)) as (_, port):
            named = self.peer(port)
            self.assertEqual(int(named.sock.getpeercert()["serialNumber"], 16), 3)
            self.close_peer(named)
            peer = self.peer(port, hostname="127.0.0.1")
            self.assertEqual(int(peer.sock.getpeercert()["serialNumber"], 16), 2)
            for contents, serial in [(b"invalid", 2), (self.dns_only.read_bytes(), 3)]:
                current.write_bytes(contents)
                peer.sock.sendall(wire.frame(b"__reload__", 1))
                self.assertEqual(peer.recv_frame(), (1, b"requested"))
                ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
                ctx.check_hostname = False
                ctx.load_verify_locations(cafile=self.ca)
                for _ in range(20):
                    fresh = self.peer(port, ctx, hostname="127.0.0.1")
                    actual = int(fresh.sock.getpeercert()["serialNumber"], 16)
                    self.close_peer(fresh)
                    if actual == serial:
                        break
                self.assertEqual(actual, serial)
            self.close_peer(peer)

    def test_python_client_versions_and_repeated_messages(self):
        for version in (ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3):
            for workers in (1, 2):
                with self.subTest(version=version, workers=workers), server(self.cert, self.key, workers) as (_, port):
                    peer = self.peer(port, self.context(version))
                    try:
                        self.assertEqual(peer.sock.version(), "TLSv1.2" if version == ssl.TLSVersion.TLSv1_2 else "TLSv1.3")
                        for size in (0, 1, 125, 126, 65535, 65536, 200000):
                            payload = (bytes(range(256)) * (size // 256 + 1))[:size]
                            peer.sock.sendall(wire.frame(payload))
                            self.assertEqual(peer.recv_frame(), (2, payload))
                        peer.sock.sendall(wire.frame("Привет 🌍".encode(), 1))
                        self.assertEqual(peer.recv_frame(), (1, "Привет 🌍".encode()))
                        self.close_peer(peer)
                    finally:
                        peer.sock.close()

    def test_mojo_client_against_mojo_server(self):
        for workers in (1, 2):
            with self.subTest(workers=workers), server(self.cert, self.key, workers) as (_, port):
                result = subprocess.run([str(TLS_CLIENT), f"wss://localhost:{port}/", str(self.ca)],
                                        capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn("TLS client ok", result.stdout)

    def test_mojo_client_against_independent_python_tls_server(self):
        for version in (ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3):
            with self.subTest(version=version), socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                listener.listen()
                listener.settimeout(5)
                context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                context.load_cert_chain(self.cert, self.key)
                context.minimum_version = context.maximum_version = version
                names, errors = [], []
                context.set_servername_callback(lambda sock, name, ctx: names.append(name))
                def serve():
                    try:
                        raw, _ = listener.accept()
                        with raw, context.wrap_socket(raw, server_side=True) as sock:
                            peer = wire.Peer(sock)
                            headers = peer.headers()
                            key = next(line.split(b":", 1)[1].strip() for line in headers.split(b"\r\n")
                                       if line.lower().startswith(b"sec-websocket-key:"))
                            accept = base64.b64encode(hashlib.sha1(key + wire.GUID.encode()).digest())
                            sock.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                                         b"Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n")
                            while True:
                                opcode, payload = peer.recv_frame(expect_masked=True)
                                sock.sendall(wire.frame(payload, opcode, masked=False))
                                if opcode == 8:
                                    sock.unwrap().close()
                                    break
                    except BaseException as error:
                        errors.append(error)
                thread = threading.Thread(target=serve)
                thread.start()
                try:
                    result = subprocess.run([str(TLS_CLIENT),
                                             f"wss://localhost:{listener.getsockname()[1]}/", str(self.ca)],
                                            capture_output=True, text=True, timeout=10)
                finally:
                    thread.join(timeout=6)
                self.assertFalse(thread.is_alive(), "Independent TLS server did not stop")
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(errors, [])
                self.assertEqual(names, ["localhost"])

    def test_mojo_verifies_ip_subject_alternative_name(self):
        with server(self.dns_only, self.key) as (_, port):
            result = subprocess.run([str(TLS_CLIENT), f"wss://127.0.0.1:{port}/", str(self.ca)],
                                    capture_output=True, text=True, timeout=5)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("certificate verify failed", result.stderr)

    def test_buffered_plaintext_is_drained_without_new_tcp_data(self):
        with server(self.cert, self.key) as (_, port):
            peer = self.peer(port)
            try:
                # More than four reads must progress after OpenSSL has consumed TCP bytes.
                payload = b"x" * 1000
                peer.sock.sendall(b"".join(wire.frame(payload) for _ in range(120)))
                for _ in range(120):
                    self.assertEqual(peer.recv_frame(), (2, payload))
                self.close_peer(peer)
            finally:
                peer.sock.close()

    def test_incomplete_handshake_does_not_block_healthy_clients(self):
        with server(self.cert, self.key) as (_, port):
            stalled = socket.create_connection(("127.0.0.1", port), timeout=3)
            try:
                peer = self.peer(port)
                peer.sock.sendall(wire.frame(b"healthy"))
                self.assertEqual(peer.recv_frame(), (2, b"healthy"))
                self.close_peer(peer)
                stalled.settimeout(2)
                self.assertEqual(stalled.recv(1), b"")
            finally:
                stalled.close()

    def test_slow_reader_and_queue_append_preserve_echo(self):
        with server(self.cert, self.key) as (_, port):
            slow = self.peer(port)
            payload = bytes(range(256)) * 2048
            try:
                slow.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
                slow.sock.sendall(b"".join(wire.frame(payload) for _ in range(6)))
                time.sleep(.05)
                healthy = self.peer(port)
                healthy.sock.sendall(wire.frame(b"still alive"))
                self.assertEqual(healthy.recv_frame(), (2, b"still alive"))
                self.close_peer(healthy)
                for _ in range(6):
                    self.assertEqual(slow.recv_frame(), (2, payload))
                self.close_peer(slow)
            finally:
                slow.sock.close()

    def test_concurrent_workers_and_queued_messages(self):
        with server(self.cert, self.key, 2, pin=True) as (_, port):
            def exchange(index):
                peer = self.peer(port)
                try:
                    peer.sock.sendall(wire.frame(b"__worker__", 1))
                    worker = int(peer.recv_frame()[1])
                    peer.sock.sendall(wire.frame(b"__queued__", 1))
                    self.assertEqual(peer.recv_frame(), (1, b"queued"))
                    data = struct.pack("!I", index) * 1024
                    peer.sock.sendall(wire.frame(data))
                    self.assertEqual(peer.recv_frame(), (2, data))
                    self.close_peer(peer)
                    return worker
                finally:
                    peer.sock.close()
            with ThreadPoolExecutor(max_workers=8) as pool:
                workers = set(pool.map(exchange, range(32)))
            self.assertEqual(workers, {0, 1})

    def test_untrusted_certificate_and_wrong_name_are_rejected(self):
        with server(self.cert, self.key) as (_, port):
            for context, hostname in ((ssl.create_default_context(), "localhost"),
                                      (self.context(), "wrong.example")):
                with self.subTest(hostname=hostname), socket.create_connection(("127.0.0.1", port), timeout=3) as raw:
                    with self.assertRaises(ssl.SSLCertVerificationError):
                        context.wrap_socket(raw, server_hostname=hostname)
            result = subprocess.run([str(TLS_CLIENT), f"wss://localhost:{port}/"],
                                    capture_output=True, text=True, timeout=5)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("certificate verify failed", result.stderr)

    def test_expired_certificate_is_rejected_by_mojo(self):
        with server(self.expired, self.key) as (_, port):
            result = subprocess.run([str(TLS_CLIENT), f"wss://localhost:{port}/", str(self.ca)],
                                    capture_output=True, text=True, timeout=5)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("certificate verify failed", result.stderr)

    def test_invalid_key_fails_before_ready_for_all_workers(self):
        for workers in (1, 2):
            result = subprocess.run([str(TLS_SERVER), str(self.cert), str(self.ca_key), str(workers)],
                                    capture_output=True, text=True, timeout=8)
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn("READY ", result.stdout)

    def test_repeated_failures_release_descriptors(self):
        with server(self.cert, self.key, 2) as (process, port):
            baseline = len(list(Path(f"/proc/{process.pid}/fd").iterdir()))
            for _ in range(40):
                with socket.create_connection(("127.0.0.1", port), timeout=3) as raw:
                    raw.sendall(b"GET / HTTP/1.1\r\n\r\n")
            for _ in range(8):
                peer = self.peer(port)
                self.close_peer(peer)
            time.sleep(.2)
            self.assertLessEqual(len(list(Path(f"/proc/{process.pid}/fd").iterdir())), baseline + 2)

    def test_shutdown_completes_websocket_and_tls_close(self):
        for count in (1, 2):
            with server(self.cert, self.key, count) as (process, port):
                peer = self.peer(port)
                try:
                    peer.sock.sendall(wire.frame(b"__stop__", 1))
                    opcode, payload = peer.recv_frame()
                    self.assertEqual(opcode, 8)
                    peer.sock.sendall(wire.frame(payload, 8))
                    peer.sock.unwrap().close()
                    process.wait(timeout=3)
                    self.assertEqual(process.returncode, 0)
                finally:
                    peer.sock.close()

    def test_ipv6_mojo_client_and_server(self):
        try:
            probe = socket.socket(socket.AF_INET6)
            probe.bind(("::1", 0))
            probe.close()
        except OSError:
            self.skipTest("IPv6 loopback is unavailable")
        with server(self.cert, self.key, 2, host="::1") as (_, port):
            result = subprocess.run([str(TLS_CLIENT), f"wss://[::1]:{port}/", str(self.ca)],
                                    capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_native_retry_buffer_ownership_shutdown_and_sigpipe(self):
        target = self.path / "native-tls"
        subprocess.run([*shlex.split(os.environ.get("CC", "cc")), "-std=c11", "-Wall", "-Wextra", "-Werror", "-pedantic",
                        *shlex.split(os.environ.get("CPPFLAGS", "")), *shlex.split(os.environ.get("CFLAGS", "")),
                        "-DMOJOLT_TLS_OPENSSL", "-I", str(ROOT / "native"),
                        str(ROOT / "tests/native_tls.c"), str(ROOT / "native/tls.c"),
                        *shlex.split(os.environ.get("LDFLAGS", "")), "-lssl", "-lcrypto", "-o", str(target)],
                       check=True, timeout=30)
        result = subprocess.run([str(target), str(self.cert), str(self.key), str(self.ca)],
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("ok native TLS", result.stdout)
