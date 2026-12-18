"""Benchmark binary WebSocket echo with bench_ws.c on independent physical cores."""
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

# Each case specifies connections and outstanding requests per connection.
CASES = ((1, 1), (16, 1), (16, 512), (500, 4), (500, 16),
         (500, 512), (1000, 4), (1000, 16), (1000, 512))
TICKS = os.sysconf("SC_CLK_TCK")
HIST_TOTAL = 20001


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


def split_connections(count, cpus):
    """Use one process per core without creating empty connection groups."""
    used = cpus[:min(count, len(cpus))]
    return [(cpu, count // len(used) + (index < count % len(used)))
            for index, cpu in enumerate(used)]


def percentile(histogram):
    """Find p99 in a pooled histogram with the generator's bucket boundaries."""
    total = sum(histogram)
    if total <= 0:
        raise RuntimeError("Empty latency histogram")
    target = (total * 99 + 99) // 100
    cumulative = 0
    for index, value in enumerate(histogram):
        cumulative += value
        if cumulative >= target:
            if index < 10000:
                return index / 1000
            if index < 20000:
                return (10000 + (index - 10000) * 100 + 50) / 1000
            return 1010.0
    raise RuntimeError("Empty latency histogram")


def validate_metrics(row, count, depth, payload, duration, scheduled_start):
    """Reject failed, empty, inconsistent, truncated or unsynchronized runs."""
    integer_keys = ("schema", "connections", "depth", "payload_bytes", "responses", "rtt_sum_ns",
                    "measure_start_ns", "real_start_ns", "end_ns", "errors")
    if row.get("schema") != 1 or any(type(row.get(key)) is not int for key in integer_keys):
        raise RuntimeError("Invalid generator result schema")
    if (row["connections"], row["depth"], row["payload_bytes"], row["errors"]) != (count, depth, payload, 0):
        raise RuntimeError("Connection, workload or generator error mismatch")
    histogram = row.get("histogram")
    if (not isinstance(histogram, list) or len(histogram) != HIST_TOTAL
            or any(type(value) is not int or value < 0 for value in histogram)
            or sum(histogram) != row["responses"] or row["responses"] <= 0 or row["rtt_sum_ns"] < 0):
        raise RuntimeError("Invalid response counters or latency histogram")
    cpu = row.get("cpu_seconds")
    if type(cpu) not in (int, float) or not math.isfinite(cpu) or cpu < 0:
        raise RuntimeError("Invalid generator CPU time")
    elapsed = (row["end_ns"] - row["real_start_ns"]) / 1e9
    if not duration * .95 <= elapsed <= duration + 2:
        raise RuntimeError("Incomplete or excessively delayed measurement")
    if (row["measure_start_ns"] != scheduled_start
            or not 0 <= row["real_start_ns"] - scheduled_start <= 250_000_000):
        raise RuntimeError("Generator missed the synchronized measurement window")


def aggregate(generators):
    """Pool counters and histogram bins before calculating latency statistics."""
    histogram = [sum(bins) for bins in zip(*(row["histogram"] for row in generators))]
    responses = sum(row["responses"] for row in generators)
    elapsed = [(row["end_ns"] - row["real_start_ns"]) / 1e9 for row in generators]
    return dict(
        requests_per_sec=sum(row["responses"] / seconds for row, seconds in zip(generators, elapsed)),
        responses=responses,
        mean_rtt_ms=sum(row["rtt_sum_ns"] for row in generators) / responses / 1e6,
        p99_ms=percentile(histogram),
        generator_cpu_pct=sum(100 * row["cpu_seconds"] / seconds for row, seconds in zip(generators, elapsed)),
        histogram_overflow=sum(row["histogram"][-1] for row in generators),
    )


def run_case(args, directory, server, port, client_cpus, count, depth, repeat):
    mode = "pingpong" if depth == 1 else "pipeline"
    name = f"{mode}-{count}-d{depth}-r{repeat}"
    children, commands, paths, samples = [], [], [], []
    deadline = time.monotonic() + 30
    with (directory / f"{name}.log").open("w") as log:
        try:
            groups = split_connections(count, client_cpus)
            for index, (cpu, connections) in enumerate(groups):
                path = directory / f"{name}-g{index}.json"
                env = dict(os.environ, BENCH_SYNC="1", BENCH_RESULT=str(path))
                command = ["taskset", "--cpu-list", str(cpu), str(args.bench),
                           "127.0.0.1", str(port), "/ws", mode, str(connections),
                           str(args.payload), str(args.warmup), str(args.duration), str(depth)]
                commands.append(command)
                paths.append(path)
                children.append(subprocess.Popen(command, env=env, stdin=subprocess.PIPE,
                                                 stdout=subprocess.PIPE, stderr=log))
            for child in children:
                remaining = max(0, deadline - time.monotonic())
                if (not select.select([child.stdout], [], [], remaining)[0]
                        or child.stdout.readline() != b"READY\n"):
                    raise RuntimeError(f"Generator failed to become ready in {name}")
            target = time.monotonic_ns() + 250_000_000
            for child in children:
                child.stdin.write(struct.pack("=Q", target))
                child.stdin.flush()
                child.stdin.close()
            scheduled_start = target + args.warmup * 1_000_000_000
            scheduled_end = scheduled_start + args.duration * 1_000_000_000
            previous = (time.monotonic_ns(), ticks(server.pid))
            deadline = time.monotonic() + args.warmup + args.duration + 15
            while True:
                codes = [child.poll() for child in children]
                if any(code not in (None, 0) for code in codes):
                    raise RuntimeError(f"Generator failed in {name}, inspect its log")
                if all(code == 0 for code in codes):
                    break
                if server.poll() is not None:
                    raise RuntimeError("Echo server exited during benchmark")
                if time.monotonic() > deadline:
                    raise TimeoutError(f"bench_ws timed out in {name}")
                time.sleep(.25)
                current = (time.monotonic_ns(), ticks(server.pid))
                if previous[0] >= scheduled_start and current[0] <= scheduled_end:
                    samples.append(dict(elapsed_s=(current[0] - previous[0]) / 1e9,
                                        server_ticks=current[1] - previous[1]))
                previous = current
            for child in children:
                log.write(child.stdout.read().decode())
                if child.returncode != 0:
                    raise RuntimeError(f"bench_ws failed in {name}")
            generators = []
            for path, (_, connections) in zip(paths, groups):
                row = json.loads(path.read_text())
                validate_metrics(row, connections, depth, args.payload, args.duration, scheduled_start)
                generators.append(row)
            metrics = aggregate(generators)
            cpu = dict(server_cpu_pct=(100 * sum(s["server_ticks"] for s in samples) / TICKS
                                       / sum(s["elapsed_s"] for s in samples)) if samples else None,
                       client_cpu_pct=metrics["generator_cpu_pct"])
            result = dict(mode=mode, connections=count, depth=depth, repeat=repeat, commands=commands,
                          generator_results=[path.name for path in paths], metrics=metrics, cpu=cpu,
                          cpu_samples=samples)
            (directory / f"{name}.json").write_text(json.dumps(result, indent=2) + "\n")
            print(f"{name} {metrics['requests_per_sec']:,.0f} responses/s, "
                  f"mean {metrics['mean_rtt_ms']:.3f} ms, p99 {metrics['p99_ms']:.3f} ms", flush=True)
            return result
        finally:
            for child in children:
                stop(child)
                for pipe in (child.stdin, child.stdout):
                    if pipe and not pipe.closed:
                        pipe.close()


def report(directory, results, metadata, complete=False):
    lines = ["## WebSocket performance / bench_ws.c", "",
             "Status " + ("completed" if complete else "FAILED / incomplete, inspect logs"), "",
             f"Server CPUs `{metadata['server_cpus']}`, generator CPUs `{metadata['client_cpus']}`. "
             f"Binary payload {metadata['payload']} B. Warmup {metadata['warmup']} s, "
             f"measurement {metadata['duration']} s, repetitions {metadata['repeats']}.", "",
             "Run medians are shown below. Each run pools generator counters and latency histograms "
             "before calculating mean RTT and p99. CPU 100% equals one logical CPU. "
             "Shared runners have variable hardware and scheduling.", "",
             "| Mode | Connections | Depth | Responses/s | Min–max responses/s | Mean RTT, ms | p99, ms | Server CPU, % | Generator CPU, % |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    summary = []
    for count, depth in metadata["cases"]:
        group = [r for r in results if r["connections"] == count and r["depth"] == depth]
        if not group:
            continue
        rates = [r["metrics"]["requests_per_sec"] for r in group]
        row = dict(mode=group[0]["mode"], connections=count, depth=depth, runs=len(group),
                   responses_per_sec=statistics.median(rates), min_responses_per_sec=min(rates),
                   max_responses_per_sec=max(rates),
                   mean_rtt_ms=statistics.median(r["metrics"]["mean_rtt_ms"] for r in group),
                   p99_ms=statistics.median(r["metrics"]["p99_ms"] for r in group))
        for key in ("server_cpu_pct", "client_cpu_pct"):
            values = [r["cpu"][key] for r in group if r["cpu"][key] is not None]
            row[key] = statistics.median(values) if values else None
        cpu = [f"{row[key]:.1f}" if row[key] is not None else "n/a"
               for key in ("server_cpu_pct", "client_cpu_pct")]
        summary.append(row)
        lines.append(f"| {row['mode']} | {count} | {depth} | {row['responses_per_sec']:,.0f} "
                     f"| {min(rates):,.0f}–{max(rates):,.0f} | {row['mean_rtt_ms']:.3f} "
                     f"| {row['p99_ms']:.3f} | {cpu[0]} | {cpu[1]} |")
    lines += ["", "Pipeline RTT includes batching and queueing. Histogram resolution is 1 µs below "
              "10 ms and 100 µs below 1010 ms. Values at or above 1010 ms share an overflow bucket. "
              "Raw histograms and overflow counts are saved. Summary p99 is the median of run p99 values.", "",
              "Each generator process is single-threaded. A workload uses at most one generator per "
              "connection and distributes connections over the available generator cores. "
              "Separate probes verify 100 binary echo payloads before and after the suite. "
              "The load generator checks frame boundaries without validating every payload or draining "
              "all outstanding replies at the end of a run.", ""]
    text = "\n".join(lines)
    (directory / "summary.md").write_text(text)
    (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    if summary:
        with (directory / "summary.csv").open("w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(summary[0]))
            writer.writeheader()
            writer.writerows(summary)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as handle:
            handle.write(text)


def case_argument(text):
    try:
        count, depth = map(int, text.split("/"))
    except ValueError as error:
        raise argparse.ArgumentTypeError("Expected connections/depth") from error
    if not 1 <= count <= 1000 or not 1 <= depth <= 512:
        raise argparse.ArgumentTypeError("Expected connections 1..1000 and depth 1..512")
    return count, depth


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, default=Path("build/performance/benchmark-server"))
    parser.add_argument("--bench", type=Path, default=Path("build/performance/bench_ws"))
    parser.add_argument("--output", type=Path, default=Path("build/performance/results"))
    parser.add_argument("--duration", type=int, default=30)
    parser.add_argument("--warmup", type=int, default=5)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--payload", type=int, default=64)
    parser.add_argument("--server-workers", type=int, default=1)
    parser.add_argument("--client-workers", type=int, default=3, help="Maximum number of generator cores")
    parser.add_argument("--case", dest="cases", type=case_argument, action="append",
                        help="Override workloads with repeatable connections/depth pairs")
    args = parser.parse_args()
    if not (1 <= args.duration <= 60 and 1 <= args.warmup <= 10 and 1 <= args.repeats <= 5
            and 1 <= args.payload <= 65535 and args.server_workers >= 1 and args.client_workers >= 1):
        parser.error("Expected duration 1..60, warmup 1..10, repeats 1..5, payload 1..65535, workers >= 1")
    args.cases = list(dict.fromkeys(args.cases or CASES))
    cpus = physical_cpus()
    if args.server_workers >= len(cpus):
        parser.error("Need separate physical cores for server and generator")
    server_cpus = cpus[:args.server_workers]
    client_cpus = cpus[args.server_workers:args.server_workers + args.client_workers]
    try:
        args.server = args.server.resolve(strict=True)
        args.bench = args.bench.resolve(strict=True)
    except FileNotFoundError as error:
        parser.error(str(error))
    if not shutil.which("taskset"):
        parser.error("taskset is required")
    directory = args.output.resolve()
    directory.mkdir(parents=True, exist_ok=True)
    if any(directory.iterdir()):
        parser.error("Output directory must be empty")
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    target = 8192 if hard == resource.RLIM_INFINITY else min(8192, hard)
    if soft != resource.RLIM_INFINITY:
        resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft, target), hard))
    source = Path(__file__).resolve().parents[1] / "tests/bench_ws.c"
    metadata = dict(started_at=datetime.now(timezone.utc).isoformat(), platform=platform.platform(),
                    revision=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
                    runner=os.environ.get("RUNNER_NAME"), server_cpus=server_cpus, client_cpus=client_cpus,
                    allowed_cpus=sorted(os.sched_getaffinity(0)), server_workers=args.server_workers,
                    payload=args.payload, duration=args.duration, warmup=args.warmup, repeats=args.repeats,
                    cases=args.cases, tool="bench_ws.c", tool_sha256=hashlib.sha256(args.bench.read_bytes()).hexdigest(),
                    tool_source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
                    server_sha256=hashlib.sha256(args.server.read_bytes()).hexdigest(),
                    cpu_info=subprocess.check_output(["lscpu"], text=True),
                    nofile=resource.getrlimit(resource.RLIMIT_NOFILE))
    (directory / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    results, complete = [], False
    try:
        with (directory / "server.log").open("w") as log:
            server = subprocess.Popen(["taskset", "--cpu-list", ",".join(map(str, server_cpus)),
                                       str(args.server), str(args.server_workers)],
                                      stdout=subprocess.PIPE, stderr=log, text=True)
            try:
                if not select.select([server.stdout], [], [], 30)[0]:
                    raise TimeoutError("Echo server did not become ready")
                line = server.stdout.readline()
                log.write(line)
                log.flush()
                if not line.startswith("READY "):
                    raise RuntimeError(f"Unexpected server output {line!r}")
                port = int(line.split()[1])
                integrity_check(port, args.payload)
                for repeat in range(1, args.repeats + 1):
                    for count, depth in args.cases:
                        results.append(run_case(args, directory, server, port, client_cpus, count, depth, repeat))
                        (directory / "results.json").write_text(json.dumps(results, indent=2) + "\n")
                integrity_check(port, args.payload)
                (directory / "integrity.json").write_text(json.dumps(
                    dict(before=100, after=100, payload=args.payload)) + "\n")
                with connect(port) as sock:
                    send_frame(sock, b"__stop_benchmark__", opcode=1)
                if server.wait(timeout=10) != 0:
                    raise RuntimeError("Echo server failed during shutdown")
                complete = True
            finally:
                stop(server)
                server.stdout.close()
    finally:
        report(directory, results, metadata, complete)


if __name__ == "__main__":
    main()
