"""Benchmark binary WebSocket echo with tcpkali2, isolated cores, and raw results."""
import argparse
import base64
import csv
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import resource
import select
import shutil
import socket
import statistics
import struct
import subprocess
import time
from datetime import datetime, timezone

CASES = (("pingpong", 1), ("pingpong", 16), ("pipeline", 16),
         ("pipeline", 500), ("pipeline", 1000))
TICKS = os.sysconf("SC_CLK_TCK")


def physical_cpus():
    """Select one allowed logical CPU per physical core."""
    cores = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        key = ((topology / "physical_package_id").read_text().strip(),
               (topology / "core_id").read_text().strip())
        cores.setdefault(key, cpu)
    return list(cores.values())


def exact(sock, size):
    data = bytearray()
    while len(data) < size:
        part = sock.recv(size - len(data))
        if not part:
            raise RuntimeError("Unexpected EOF from echo server")
        data.extend(part)
    return bytes(data)


def send_frame(sock, payload, opcode=2):
    mask = os.urandom(4)
    size = len(payload)
    header = bytes((0x80 | opcode, 0x80 | size)) if size < 126 else (
        bytes((0x80 | opcode, 0xFE)) + struct.pack("!H", size))
    sock.sendall(header + mask + bytes(v ^ mask[i % 4] for i, v in enumerate(payload)))


def receive_frame(sock):
    first, second = exact(sock, 2)
    if first & 0xF0 != 0x80 or second & 0x80:
        raise RuntimeError("Invalid server WebSocket frame")
    size = second & 127
    if size == 126:
        size = struct.unpack("!H", exact(sock, 2))[0]
    elif size == 127:
        size = struct.unpack("!Q", exact(sock, 8))[0]
    if size > 65536:
        raise RuntimeError("Unexpectedly large echo frame")
    return first & 15, exact(sock, size)


def connect(port):
    sock = socket.create_connection(("127.0.0.1", port), timeout=5)
    try:
        key = base64.b64encode(os.urandom(16)).decode()
        sock.sendall((f"GET /ws HTTP/1.1\r\nHost: localhost:{port}\r\n"
                      "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                      f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n").encode())
        headers = bytearray()
        while not headers.endswith(b"\r\n\r\n"):
            if len(headers) > 8192:
                raise RuntimeError("Oversized handshake response")
            headers.extend(exact(sock, 1))
        expected = base64.b64encode(hashlib.sha1(
            (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest())
        fields = dict(line.split(b":", 1) for line in bytes(headers).lower().split(b"\r\n")[1:] if b":" in line)
        if not headers.startswith(b"HTTP/1.1 101 ") or fields.get(b"sec-websocket-accept", b"").strip() != expected.lower():
            raise RuntimeError(f"Invalid WebSocket handshake: {headers!r}")
        return sock
    except BaseException:
        sock.close()
        raise


def integrity_check(port, size):
    """Verify content and ordering separately from load generator counters."""
    with connect(port) as sock:
        for _ in range(100):
            payload = os.urandom(size)
            send_frame(sock, payload)
            if receive_frame(sock) != (2, payload):
                raise RuntimeError("Binary echo content mismatch")
        send_frame(sock, struct.pack("!H", 1000), opcode=8)
        if receive_frame(sock)[0] != 8:
            raise RuntimeError("Missing WebSocket close response")


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def ticks(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return int(fields[11]) + int(fields[12])


def validate_metrics(metrics, count, duration):
    """Reject connection failures, empty results, and incomplete measurements."""
    for key in ("duration_s", "requests_per_sec", "latency_avg_us", "latency_p99_us", "success_rate_pct"):
        if not math.isfinite(float(metrics[key])) or float(metrics[key]) <= 0:
            raise RuntimeError(f"Invalid metric {key}: {metrics[key]}")
    if (int(metrics["connection_errors"]) != 0 or float(metrics["success_rate_pct"]) != 100
            or int(metrics["total_connections"]) != count or int(metrics["total_requests"]) <= 0):
        raise RuntimeError("Connection errors or missing responses: see tcpkali2 CSV")
    if float(metrics["duration_s"]) < duration * 0.95:
        raise RuntimeError("Incomplete measurement: see tcpkali2 CSV")


def run_case(args, directory, server, port, client_cpus, mode, count, repeat):
    name = f"{mode}-{count}-r{repeat}"
    csv_path = directory / f"{name}.csv"
    command = ["taskset", "--cpu-list", ",".join(map(str, client_cpus)), args.tcpkali,
               "--websocket", "--connections", str(count), "--workers", str(len(client_cpus)),
               "--message-size", str(args.payload), "--connect-rate", "1000", "--connect-timeout", "5s",
               "--warmup", f"{args.warmup}s", "--duration", f"{args.duration}s",
               "--output", str(csv_path), "-q"]
    if mode == "pipeline":
        command.append("--pipeline")
    command.append(f"ws://127.0.0.1:{port}/ws")
    samples = []
    started = time.monotonic()
    with (directory / f"{name}.log").open("w") as log:
        process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
        try:
            previous = (time.monotonic(), ticks(server.pid), ticks(process.pid))
            while process.poll() is None:
                if server.poll() is not None:
                    raise RuntimeError("Echo server exited during benchmark")
                if time.monotonic() - started > args.duration + args.warmup + 30:
                    raise TimeoutError(f"tcpkali2 timed out: {name}")
                time.sleep(0.25)
                try:
                    current = (time.monotonic(), ticks(server.pid), ticks(process.pid))
                except FileNotFoundError:
                    if process.poll() is not None:
                        break
                    raise
                elapsed = current[0] - previous[0]
                samples.append({"at": current[0],
                                "server_cpu_pct": 100 * (current[1] - previous[1]) / TICKS / elapsed,
                                "client_cpu_pct": 100 * (current[2] - previous[2]) / TICKS / elapsed})
                previous = current
            if process.wait() != 0:
                raise RuntimeError(f"tcpkali2 failed: see {name}.log")
        finally:
            stop(process)
    ended = time.monotonic()
    if server.poll() is not None:
        raise RuntimeError("Echo server exited during benchmark")
    with csv_path.open() as handle:
        rows = list(csv.DictReader(handle))
    if len(rows) != 1:
        raise RuntimeError(f"Expected one CSV result in {csv_path}")
    metrics = rows[0]
    validate_metrics(metrics, count, args.duration)
    # Estimate CPU usage within the measurement window, excluding warmup and edges.
    steady = [s for s in samples if ended - float(metrics["duration_s"]) + 0.5 <= s["at"] <= ended - 0.5]
    cpu = {key: statistics.mean(s[key] for s in steady) if steady else None
           for key in ("server_cpu_pct", "client_cpu_pct")}
    result = {"mode": mode, "connections": count, "repeat": repeat, "command": command,
              "metrics": metrics, "cpu": cpu, "cpu_samples": samples}
    (directory / f"{name}.json").write_text(json.dumps(result, indent=2) + "\n")
    print(f"{name}: {float(metrics['requests_per_sec']):,.0f} responses/s; "
          f"p99={float(metrics['latency_p99_us']) / 1000:.3f} ms", flush=True)
    return result


def report(directory, results, metadata, complete=False):
    lines = ["## WebSocket performance / tcpkali2 0.4.0", "",
             "Status: " + ("completed" if complete else "FAILED / incomplete; inspect logs"), "",
             f"Server CPUs: `{metadata['server_cpus']}`; generator CPUs: `{metadata['client_cpus']}`. "
             f"Binary payload: {metadata['payload']} B; warmup: {metadata['warmup']} s; "
             f"measurement: {metadata['duration']} s; repetitions: {metadata['repeats']}.", "",
             "Medians across runs; p99 is the median of individual run percentiles. "
             "CPU 100% = one logical CPU. Shared runner results are observations, not an absolute capacity guarantee.", "",
             "| Mode | Connections | Responses/s | Min–max responses/s | Mean RTT, ms | p99, ms | Server CPU, % | Generator CPU, % |",
             "|---|---:|---:|---:|---:|---:|---:|---:|"]
    summary = []
    for mode, count in CASES:
        group = [r for r in results if r["mode"] == mode and r["connections"] == count]
        if not group:
            continue
        rates = [float(r["metrics"]["requests_per_sec"]) for r in group]
        avg = statistics.median(float(r["metrics"]["latency_avg_us"]) / 1000 for r in group)
        p99 = statistics.median(float(r["metrics"]["latency_p99_us"]) / 1000 for r in group)
        cpu = [statistics.median(r["cpu"][key] for r in group if r["cpu"][key] is not None)
               if any(r["cpu"][key] is not None for r in group) else 0
               for key in ("server_cpu_pct", "client_cpu_pct")]
        row = dict(mode=mode, connections=count, runs=len(group), responses_per_sec=statistics.median(rates),
                   min_responses_per_sec=min(rates), max_responses_per_sec=max(rates),
                   mean_rtt_ms=avg, p99_ms=p99, server_cpu_pct=cpu[0], client_cpu_pct=cpu[1])
        summary.append(row)
        lines.append(f"| {mode} | {count} | {statistics.median(rates):,.0f} | {min(rates):,.0f}–{max(rates):,.0f} "
                     f"| {avg:.3f} | {p99:.3f} | {cpu[0]:.1f} | {cpu[1]:.1f} |")
    lines += ["", "Pipeline RTT includes batching and queueing. tcpkali2 connection success does not verify "
              "every echo payload or drain all pending messages. Separate checks verify 100 binary echoes before and after the suite.", ""]
    (directory / "summary.md").write_text("\n".join(lines))
    (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    if summary:
        with (directory / "summary.csv").open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(summary[0]))
            writer.writeheader()
            writer.writerows(summary)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as handle:
            handle.write("\n".join(lines))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=Path("build/performance/benchmark-server"))
    parser.add_argument("--tcpkali", default="tcpkali2")
    parser.add_argument("--output", type=Path, default=Path("build/performance/results"))
    parser.add_argument("--duration", type=int, default=30)
    parser.add_argument("--warmup", type=int, default=5)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--payload", type=int, default=64)
    parser.add_argument("--server-workers", type=int, default=0, help="0: at most two physical cores")
    args = parser.parse_args()
    if not (1 <= args.duration <= 60 and 1 <= args.warmup <= 10 and 1 <= args.repeats <= 5
            and 1 <= args.payload <= 65535 and args.server_workers >= 0):
        parser.error("Expected duration 1..60, warmup 1..10, repeats 1..5, payload 1..65535, workers >= 0")
    cpus = physical_cpus()
    workers = args.server_workers or min(2, len(cpus) // 2)
    if workers < 1 or workers >= len(cpus):
        parser.error("Need separate physical cores for server and generator")
    server_cpus, client_cpus = cpus[:workers], cpus[workers:]
    args.server = args.server.resolve(strict=True)
    args.tcpkali = shutil.which(args.tcpkali)
    if not args.tcpkali:
        parser.error("tcpkali2 is not installed")
    version = subprocess.check_output([args.tcpkali, "--version"], text=True).strip()
    if version != "tcpkali2 0.4.0":
        parser.error(f"Expected tcpkali2 0.4.0, got {version}")
    directory = args.output.resolve()
    directory.mkdir(parents=True, exist_ok=True)
    if any(directory.iterdir()):
        parser.error("Output directory must be empty")
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    target = 8192 if hard == resource.RLIM_INFINITY else min(8192, hard)
    if soft != resource.RLIM_INFINITY:
        resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft, target), hard))
    metadata = {"started_at": datetime.now(timezone.utc).isoformat(), "platform": platform.platform(),
                "revision": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
                "runner": os.environ.get("RUNNER_NAME"), "server_cpus": server_cpus, "client_cpus": client_cpus,
                "allowed_cpus": sorted(os.sched_getaffinity(0)), "server_workers": workers,
                "payload": args.payload, "duration": args.duration, "warmup": args.warmup, "repeats": args.repeats,
                "tool_version": version, "tool_sha256": hashlib.sha256(Path(args.tcpkali).read_bytes()).hexdigest(),
                "server_sha256": hashlib.sha256(args.server.read_bytes()).hexdigest(),
                "cpu_info": subprocess.check_output(["lscpu"], text=True),
                "nofile": resource.getrlimit(resource.RLIMIT_NOFILE)}
    (directory / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    results = []
    complete = False
    with (directory / "server.log").open("w") as log:
        server = subprocess.Popen(["taskset", "--cpu-list", ",".join(map(str, server_cpus)),
                                   str(args.server), str(workers)], stdout=subprocess.PIPE, stderr=log, text=True)
        try:
            if not select.select([server.stdout], [], [], 30)[0]:
                raise TimeoutError("Echo server did not become ready")
            line = server.stdout.readline()
            log.write(line)
            log.flush()
            if not line.startswith("READY "):
                raise RuntimeError(f"Unexpected server output: {line!r}")
            port = int(line.split()[1])
            integrity_check(port, args.payload)
            # Repeat complete cycles to reduce the effect of environment drift.
            for repeat in range(1, args.repeats + 1):
                for mode, count in CASES:
                    results.append(run_case(args, directory, server, port, client_cpus, mode, count, repeat))
                    (directory / "results.json").write_text(json.dumps(results, indent=2) + "\n")
            integrity_check(port, args.payload)
            (directory / "integrity.json").write_text(json.dumps({"before": 100, "after": 100, "payload": args.payload}) + "\n")
            with connect(port) as sock:
                send_frame(sock, b"__stop_benchmark__", opcode=1)
            if server.wait(timeout=10) != 0:
                raise RuntimeError("Echo server failed during shutdown")
            complete = True
        finally:
            stop(server)
            server.stdout.close()
            report(directory, results, metadata, complete)


if __name__ == "__main__":
    main()
