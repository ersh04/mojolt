"""Build the native bridge, Mojo package, tests and examples with configurable tools."""
import argparse
import json
from dataclasses import dataclass
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
MOJO_VERSION = "1.2.0"
NATIVE_SOURCES = ("transport", "threading", "control", "tls", "uring", "deflate")
TARGETS = {
    "benchmark-server": "scripts/benchmark_ws_server.mojo",
    "uring-fixture": "tests/uring_fixture.mojo",
    "async-fixture": "tests/async_fixture.mojo",
    "unit": "tests/unit.mojo", "protocol": "tests/protocol.mojo",
    "libc": "tests/libc.mojo", "thread-interop": "tests/thread_interop.mojo",
    "worker-fixture": "tests/worker_fixture.mojo", "workers": "tests/workers.mojo",
    "tls-server-fixture": "tests/tls_server_fixture.mojo",
    "tls-client-fixture": "tests/tls_client_fixture.mojo",
    "server-fixture": "tests/server_fixture.mojo",
    "client-fixture": "tests/client_fixture.mojo", "echo": "src/main.mojo",
    "example-io-uring": "examples/io_uring_server.mojo",
    "example-client": "examples/client.mojo",
    "example-multithreaded": "examples/multithreaded_server.mojo",
    "example-tls-server": "examples/tls_server.mojo",
    "example-tls-client": "examples/tls_client.mojo",
}
EXAMPLES = ("example-io-uring", "echo", "example-client", "example-multithreaded", "example-tls-server", "example-tls-client")
TEST_TARGETS = tuple(name for name in TARGETS if name not in EXAMPLES and name != "benchmark-server")


def run(command):
    """Print compiler diagnostics and fail on incomplete builds."""
    result = subprocess.run(command, cwd=ROOT, text=True, capture_output=True)
    if result.stdout:
        print(result.stdout, end="")
    if result.stderr:
        print(result.stderr, end="", file=sys.stderr)
    result.check_returncode()


def command(value):
    """Split a tool command without evaluating shell expressions."""
    parts = [value] if Path(value).is_file() else shlex.split(value)
    executable = shutil.which(parts[0]) if parts else None
    if not executable:
        raise ValueError(f"Executable not found: {value!r}")
    parts[0] = str(Path(executable).absolute())
    return parts


def mojo_command(configured=None):
    """Prefer the configured compiler, then Conda, then the uv environment."""
    if configured:
        result = command(configured)
    else:
        prefix = os.environ.get("CONDA_PREFIX")
        candidates = ([Path(prefix) / "bin/mojo"] if prefix else [])
        candidates.append(ROOT / ".venv/bin/mojo")
        executable = next((str(path) for path in candidates if path.is_file()), "mojo")
        result = command(executable)
    version = subprocess.check_output([*result, "--version"], text=True).strip()
    if not version.startswith(f"Mojo {MOJO_VERSION} "):
        raise ValueError(f"Expected Mojo {MOJO_VERSION}, got {version}")
    return result


def linker_arguments(flags):
    """Convert linker flags and -Wl lists to Mojo arguments."""
    result = []
    for flag in shlex.split(flags):
        values = flag[4:].split(",") if flag.startswith("-Wl,") else [flag]
        for value in values:
            result.extend(("-Xlinker", "-lpthread" if value == "-pthread" else value))
    return result


@dataclass
class BuildConfig:
    output: Path
    cc: str
    ar: str
    cppflags: str
    cflags: str
    ldflags: str
    mojo: str | None
    mojo_flags: str
    precompile_flags: str
    shared: bool = False
    tls: str = "off"


def build_native(config):
    """Build a relocatable object and the equivalent static archive."""
    cc = command(config.cc)
    objects = []
    tls_flags = ["-DMOJOLT_TLS_OPENSSL"] if config.tls == "openssl" else []
    for name in NATIVE_SOURCES:
        output = config.output / f"{name}-native.o"
        run([*cc, "-std=c11", "-Wall", "-Wextra", "-Werror", "-pedantic", "-pthread",
             *shlex.split(config.cppflags), *shlex.split(config.cflags), *tls_flags, "-fPIC", "-c",
             str(ROOT / "native" / f"{name}.c"), "-o", str(output)])
        objects.append(str(output))
    bridge = config.output / "transport.o"
    # Final link flags do not apply to a relocatable object without an entry point.
    run([*cc, "-r", *objects, "-o", str(bridge)])
    archive = config.output / "libmojolt_native.a"
    archive.unlink(missing_ok=True)
    run([*command(config.ar), "rcs", str(archive), str(bridge)])
    (config.output / "native-link.json").write_text(json.dumps({"tls": config.tls, "libraries": ["z"] + (["ssl", "crypto"] if config.tls == "openssl" else [])}) + "\n")
    if config.shared:
        run([*cc, "-shared", "-pthread", str(bridge), "-lz", *shlex.split(config.ldflags), *(["-lssl", "-lcrypto"] if config.tls == "openssl" else []),
             "-o", str(config.output / "libmojolt_native.so")])


def package_source(output):
    """Expose src/websockets as mojolt without executable sources."""
    source_root = output / "source"
    package = source_root / "mojolt"
    package.mkdir(parents=True, exist_ok=True)
    link = package / "websockets"
    source = ROOT / "src/websockets"
    if link.is_symlink() and link.resolve() != source:
        link.unlink()
    if not link.exists():
        link.symlink_to(source, target_is_directory=True)
    elif not link.is_symlink():
        raise ValueError(f"Unexpected file at generated package path: {link}")
    shutil.copyfile(ROOT / "src/__init__.mojo", package / "__init__.mojo")
    return source_root, package


def build_package(config, mojo):
    """Precompile the library and leave native linking to consumers."""
    source_root, package = package_source(config.output)
    run([*mojo, "precompile", *shlex.split(config.precompile_flags), "-I", str(source_root),
         str(package), "-o", str(config.output / "mojolt.mojoc")])


def build_executable(config, mojo, target):
    """Compile an application with the package and native object."""
    run([*mojo, "build", *shlex.split(config.mojo_flags), "-I", str(config.output),
         str(ROOT / TARGETS[target]), "-Xlinker", str(config.output / "transport.o"),
         *linker_arguments(config.ldflags), "-Xlinker", "-lz", *linker_arguments("-lssl -lcrypto" if config.tls == "openssl" else ""), "-o", str(config.output / target)])
    print(f"Built {target}", flush=True)


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("targets", nargs="*", choices=["native", "package", "examples", "test-binaries", "all", *TARGETS])
    parser.add_argument("--build-dir", "--output-dir", default=os.environ.get("MOJOLT_BUILD_DIR", "build"))
    for name, variable, default in (
        ("cc", "CC", "cc"), ("ar", "AR", "ar"), ("cppflags", "CPPFLAGS", ""),
        ("cflags", "CFLAGS", ""), ("ldflags", "LDFLAGS", ""), ("mojo", "MOJO", None),
        ("mojo-flags", "MOJOFLAGS", ""), ("precompile-flags", "MOJO_PRECOMPILE_FLAGS", ""),
    ):
        parser.add_argument(f"--{name}", default=os.environ.get(variable, default))
    parser.add_argument("--tls", choices=("off", "openssl"), default=os.environ.get("MOJOLT_TLS", "off"))
    parser.add_argument("--shared", action="store_true", help="Also build a shared native library for explicit linking")
    return parser.parse_args()


def main():
    args = arguments()
    output = Path(args.build_dir).resolve()
    output.mkdir(parents=True, exist_ok=True)
    config = BuildConfig(output, args.cc, args.ar, args.cppflags, args.cflags, args.ldflags,
                         args.mojo, args.mojo_flags, args.precompile_flags, args.shared, args.tls)
    requested = args.targets or ["all"]
    executables = []
    for target in requested:
        if target == "all":
            executables.extend(name for name in TARGETS if name != "benchmark-server")
        elif target == "examples":
            executables.extend(EXAMPLES)
        elif target == "test-binaries":
            executables.extend(TEST_TARGETS)
        elif target in TARGETS:
            executables.append(target)
    if executables or "native" in requested:
        build_native(config)
    if executables or "package" in requested:
        mojo = mojo_command(config.mojo)
        build_package(config, mojo)
        for target in dict.fromkeys(executables):
            build_executable(config, mojo, target)


if __name__ == "__main__":
    main()
