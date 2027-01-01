# Mojolt

![Mojolt logo](mojolt_logo.png)

[![CI](https://github.com/ersh04/mojolt/actions/workflows/ci.yml/badge.svg)](https://github.com/ersh04/mojolt/actions/workflows/ci.yml) [![CodeQL](https://github.com/ersh04/mojolt/actions/workflows/codeql.yml/badge.svg)](https://github.com/ersh04/mojolt/actions/workflows/codeql.yml) [![Mojo](https://img.shields.io/badge/Mojo-1.3.0-orange)](https://mojolang.org/) [![Platform](https://img.shields.io/badge/platform-Linux-blue)](https://kernel.org/) [![License](https://img.shields.io/badge/license-MIT-green)](LICENSE)

Mojolt **1.3.0** is a WebSocket library based on [mojo-websockets](https://github.com/msaelices/mojo-websockets), adapted for **Mojo 1.3.0 on Linux**.

Mojolt provides a blocking client, a callback-based asynchronous client, and a server with path-based WebSocket routing. Both clients and the server use the same transport-independent message stream. The server runs on the calling thread or a group of independent worker threads.

Both the project and the public Mojo package are named `mojolt`. The WebSocket source code lives in `src/websockets` and is imported as `mojolt.websockets`.

## Build and run

Build with Linux, Mojo 1.3.0, a C compiler with system headers and POSIX threads, zlib development files (`zlib1g-dev` on Ubuntu), Python 3.14 or later, and `uv`. No additional third-party dependencies are required for workers, synchronization, or notifications.

```sh
uv sync --locked
uv run python scripts/test.py
./build/echo
```

The test command builds the C bridge, the Mojo package, the client and server test fixtures, and the examples, then runs the unit and integration tests. The echo server listens on `127.0.0.1:8765` by default.

Run the example client in another terminal:

```sh
./build/example-client
```

You can also specify the server's bind address and port:

```sh
./build/echo ::1 8765
```

If you already have Mojo 1.3.0 installed, you can supply its executable directly:

```sh
MOJO=/path/to/mojo python3 scripts/test.py
```

The build script checks the compiler version. It generates `build/mojolt.mojoc`, `build/transport.o`, `build/libmojolt_native.a`, and `build/native-link.json`; rebuild these files when changing SDK versions. Build individual components with `native`, `package`, `examples`, or `test-binaries`. Use `--build-dir` (or `MOJOLT_BUILD_DIR`) to select a separate artifact directory. The test runner accepts the same option, `--no-build`, and `--suite unit|integration|all`.

## WebSocket performance in GitHub Actions

[WebSocket performance](.github/workflows/performance.yml) runs on relevant pull
requests and pushes to `main`, and can be started from **Actions → WebSocket
performance → Run workflow**. Manual inputs select the measurement duration,
repetitions, and binary payload size (defaults: 30 seconds, 3 runs, 64 bytes).
Each run includes a separate five-second warmup.

The workflow builds an isolated echo server and compiles
[bench_ws.c](tests/bench_ws.c) with the runner's C compiler. It measures ping-pong
with 1 and 16 connections, pipeline with 16 connections at depth 512, and pipeline
with 500 and 1000 connections at depths 4, 16, and 512. Depth is the number of
outstanding requests per connection.

By default, the server uses one physical core and the generators use up to three
other physical cores. SMT siblings are excluded. At least two available physical
cores are required. Each generator process is single-threaded, and connection
counts are distributed across processes. A one-connection workload uses one
generator. All generators complete connection setup before a common monotonic
deadline starts their warmup. The actual CPU allocation is recorded.

The Actions summary reports median responses per second, the throughput range,
mean RTT, p99, and process CPU usage. Download the run artifact for raw JSON
counters, latency histograms, CSV summaries, logs, CPU samples, source and binary
checksums, and machine details. Within each run, mean RTT is calculated from
total RTT and response counts, and p99 from pooled histogram bins. The summary
then takes medians across repetitions.

Histogram resolution is 1 µs below 10 ms and 100 µs below 1010 ms. Longer delays
share an overflow bucket, whose count is recorded. Pipeline latency includes
batching and queueing. Separate checks verify the contents of 100 binary echoes
both before and after the suite. The load generator checks frame boundaries
without validating every payload or draining every outstanding reply at the end.

Connection failures, incorrect probe echoes, invalid counters, incomplete or
unsynchronized measurements, timeouts, and server crashes fail the job.
Shared GitHub runners have variable hardware and scheduling, so the workflow
records observations without a fixed throughput or latency threshold.

Run the same suite locally with a Linux C compiler and the project dependencies.

```sh
mkdir -p build/performance
cc -std=c11 -O3 -DNDEBUG -Wall -Wextra -Werror -pedantic \
  tests/bench_ws.c -o build/performance/bench_ws
CFLAGS="-O3 -DNDEBUG" uv run --locked python scripts/build.py \
  --build-dir build/performance benchmark-server
uv run --locked python scripts/benchmark_ws.py \
  --duration 30 --repeats 3 --payload 64
```

Use a new empty `--output` directory for another suite. `--server-workers N`
selects the server core count, and `--client-workers N` limits generator cores.
Use repeated `--case connections/depth` arguments to select workloads, such as
`--case 500/4 --case 1000/16`. `--bench PATH` selects the compiled generator.

## Component builds and toolchains

The original `python scripts/build.py`, `python scripts/build.py echo
example-client`, and `python scripts/test.py` commands retain their behavior.
The build script also supports independent operations:

| Operation | uv command | Pixi task |
| --- | --- | --- |
| Native object and static archive | `uv run python scripts/build.py native` | `pixi run build-native` |
| Precompiled Mojo library, without C or examples | `uv run python scripts/build.py package` | `pixi run build-package` |
| All example applications and their prerequisites | `uv run python scripts/build.py examples` | `pixi run build-examples` |
| Test binaries and their prerequisites | `uv run python scripts/build.py test-binaries` | `pixi run python scripts/build.py test-binaries` |
| All components | `uv run python scripts/build.py` | `pixi run build` |
| Build all components and run all tests | `uv run python scripts/test.py` | `pixi run test` |

The native operation can also run directly as `python3 scripts/build.py native`
with only Python and the C toolchain installed. Combine operations to build
only the library artifacts:

```sh
uv run python scripts/build.py native package
```

The build configuration accepts the following environment variables and matching
CLI options. Tool commands and flags are split into arguments without invoking a
shell. Paths are resolved at runtime; no installation prefix is embedded in the
build configuration.

| Environment variable | CLI option | Purpose |
| --- | --- | --- |
| `MOJO` | `--mojo` | Mojo 1.3.0 compiler executable or wrapper command |
| `CC` | `--cc` | C compiler executable or wrapper command |
| `AR` | `--ar` | Static archiver, default `ar` |
| `CPPFLAGS` | `--cppflags` | Native preprocessor flags |
| `CFLAGS` | `--cflags` | Native compilation flags |
| `LDFLAGS` | `--ldflags` | Final application/shared-library linker flags |
| `MOJOFLAGS` | `--mojo-flags` | Flags for `mojo build` |
| `MOJO_PRECOMPILE_FLAGS` | `--precompile-flags` | Flags for `mojo precompile` |
| `MOJOLT_BUILD_DIR` | `--build-dir` / `--output-dir` | Artifact directory, default `build` |

An explicit `MOJO` or `--mojo` takes precedence. Otherwise, an active Conda
prefix is preferred, followed by the repository's uv environment and `mojo` on
`PATH`. The compiler version is checked before precompilation. Use separate
output directories when switching toolchains. For example:

```sh
CC=clang CFLAGS="-O2" MOJOLT_BUILD_DIR=build/clang uv run python scripts/test.py
uv run python scripts/test.py --no-build --build-dir build/clang --suite integration
```

`LDFLAGS` accepts linker arguments and conventional `-Wl,a,b` lists. These are
forwarded through Mojo's verified `-Xlinker` option when building applications.
They are not used for the intermediate `cc -r` operation, which has no entry
point. Mojo build flags and precompile flags are separate because the two
commands accept different options in Mojo 1.3.0.

## Pixi development and Conda packaging

The tested packaging tools are **Pixi 0.84.2**, **rattler-build 0.81.0**, and
**pixi-build-rattler-build 0.4.8**. `pixi.lock` records the development and package
build environments. Only **Linux x86-64 (`linux-64`)** is supported by this
recipe. The platform entry uses the `platform` field, verified with the
[Pixi 0.84.2 release](https://github.com/prefix-dev/pixi/releases/tag/v0.84.2).
Mojo 1.3.0 requires an x86-64-v3 CPU, glibc 2.34+, and a C compiler used
as a linker; see the official [system requirements](https://mojolang.org/docs/requirements/).
No GPU is required.

The workspace requires exactly Pixi 0.84.2. If Pixi is already installed,
select this release with `pixi self-update --version 0.84.2`. From a checkout,
verify the installed version and run the development environment:

```sh
pixi --version
pixi install --locked
pixi run build
pixi run test
```

Build an indexed local Conda channel, including the recipe's installed-package
smoke test:

```sh
pixi install --locked -e package
pixi run --locked -e package build-conda
```

The output is `output/linux-64/mojolt-1.3.0-<build>.conda`, with channel indexes
in `output/linux-64` and `output/noarch`. The `build-conda` task uses
`rattler-build publish` with a fixed local destination (`output`) and a relative
build-number increment (`+1`). Repeated builds receive new artifact names and
refresh the channel index without overwriting earlier builds. Intermediate build
files are placed in `build/conda-channel`; nothing is uploaded to an external
service. The recipe compiles only `native` and
`package`; it does not build examples or test fixtures for distribution. The
installed layout is:

| Installed path, relative to the environment prefix | Contents |
| --- | --- |
| `lib/mojo/mojolt.mojoc` | Precompiled `mojolt` package |
| `lib/mojolt/transport.o` | Combined native socket, thread, and control bridge |
| `lib/libmojolt_native.a` | Equivalent static archive |
| `include/mojolt/` | Native control and thread headers |
| `share/mojolt/examples/` | Example Mojo sources |
| `share/licenses/mojolt/LICENSE` | MIT license |
| `share/doc/mojolt/README.md` | Usage documentation |

The `.mojoc` location follows the official [Mojo packaging guide](https://mojolang.org/docs/tools/packaging/),
so installed imports do not require `-I`. The package pins `mojo-compiler` to
**exactly 1.3.0** and declares the glibc floor. Precompiled files are tied to
their compiler version; see [`mojo precompile`](https://mojolang.org/docs/cli/precompile/).
The native bridge links against zlib. Pixi, rattler-build, Python,
and the native compiler are development/build tools; Mojo and its existing SDK
runtime dependencies remain required.

The native Pixi backend is also supported:

```sh
pixi build --output-dir dist/conda
```

This writes `.conda` archives to `dist/conda`. Use the `build-conda` task when an
indexed local channel is needed for the installation commands below.

### Install into an independent Mojo project

Mojolt is not published to an external Conda channel by this configuration.
First build the local channel above. Create a directory outside the Mojolt
checkout and save this as its `pixi.toml`, replacing both local channel URLs
with the absolute file URL of your `output` directory:

```toml
[workspace]
name = "mojolt-app"
requires-pixi = "==0.84.2"
channels = [
    "file:///absolute/path/to/mojolt/output",
    "https://conda.modular.com/max",
    "https://prefix.dev/conda-forge",
]
platforms = [{ name = "linux-64-glibc234", platform = "linux-64", glibc = "2.34" }]

[dependencies]
mojolt = { version = "==1.3.0", channel = "file:///absolute/path/to/mojolt/output" }

[tasks]
build = 'mojo build app.mojo -Xlinker "$CONDA_PREFIX/lib/mojolt/transport.o" -Xlinker -lz -o app'
start = "./app"
```

Save the message-handler example below as `app.mojo`, then run:

```sh
pixi install
pixi run build
pixi run start
```

The `glibc` field on the platform raises Pixi's solve-time baseline to the
SDK's required version. The compiler is installed through Mojolt's exact dependency. Import paths such
as `from mojolt.websockets.sync.server import Server` remain unchanged. The
Pixi task expands `CONDA_PREFIX` inside the active environment, so a host shell
does not need that variable to be set. For the equivalent static link, replace
`$CONDA_PREFIX/lib/mojolt/transport.o` with
`$CONDA_PREFIX/lib/libmojolt_native.a` in the task.

### Native linking contract

Native calls remain direct `external_call` calls. Importing `.mojoc` does not
supply the C bridge to the application linker. Pass the object or archive followed by `-Xlinker -lz`. The negative compilation test runs with inherited compiler settings
removed, and confirms that the package does not auto-link its bridge. Both
installed forms are tested with standalone single-reactor and
two-worker WebSocket servers, a Mojo client, binary/text echo, and graceful
shutdown.

| Approach | Verification and decision |
| --- | --- |
| Relocatable `transport.o` | Existing behavior; retained as the default and exercised by the complete regression suite. |
| Static `libmojolt_native.a` | Same combined object and direct calls; installed as an alternative and tested through WebSocket exchanges. |
| Shared native library | Explicit linking compiled and ran a native-symbol probe, but requires a runtime library location. It is not installed or used by the package. |
| Compiler system-libraries setting | Mojo 1.3.0 compiled and ran a native-symbol probe with the archive path in `MODULAR_MOJO_MAX_SYSTEM_LIBS`. This is environment configuration, rather than `.mojoc` metadata; the package does not set it. |

`python scripts/build.py native --shared` can build an experimental
`libmojolt_native.so` for explicit linking. It is not a supported deployment
mode. The official [C FFI documentation](https://mojolang.org/docs/manual/c-ffi/)
distinguishes direct symbol calls from runtime loading through `OwnedDLHandle`.
Replacing calls with dynamic lookup would require changing library ownership
and failure behavior; the package keeps the existing FFI and runtime behavior.

### Validate an installed package

```sh
pixi run --locked -e package test-conda
```

This creates a temporary Pixi workspace outside the source tree, installs
Mojolt from `output`, and copies test consumers, native C test inputs, and the test
runner. It does not copy `src`, a source-package symlink, or a local `.mojoc`.
All Mojo consumers compile against the installed package without `-I`.
Inherited import paths and compiler overrides are removed.

The installer checks the actual archive SHA-256 against the channel index and
pins the selected build. It rejects stale indexes rather than testing a cached
package with the same version. Conda build numbers identify immutable artifacts;
the local `build-conda` task increments the number automatically. If an older
build left a stale index, run `pixi run --locked -e package build-conda`, then
repeat `test-conda`. For distributed releases, increment the recipe
`build.number` when changing contents without changing the package version.

The installed-package checks cover imports, package metadata, native symbols,
object/static linking, standalone applications, client connections, text and
binary exchange, and clean shutdown. The complete existing regression suite
then runs against fixtures built with the installed `.mojoc` and object.
To retain the environment for inspection, provide an empty external directory.
Choose a new directory for every run; omit `--workspace` to create and clean up
a fresh temporary workspace automatically:

```sh
pixi run --locked -e package test-conda --workspace /tmp/mojolt-consumer
```

Source tests can also be run independently after building their binaries:

```sh
pixi run python scripts/build.py test-binaries
pixi run python scripts/test.py --no-build --suite unit
pixi run python scripts/test.py --no-build --suite integration
```

[Pixi packaging CI](.github/workflows/pixi.yml) builds the recipe, runs source
regressions, installs from the local channel into a clean external workspace,
runs installed-package regressions, and uploads the tested `.conda` archive and
logs. It has only `contents: read` permission and does not publish externally.
The existing uv CI remains independent.

### Prepare a Conda release

Keep the versions in `pyproject.toml`, both version fields in `pixi.toml`, and
`recipe/recipe.yaml` consistent. The `check-versions` task rejects drift. Update
both lockfiles after changing versions or dependencies:

```sh
uv lock
pixi lock
pixi run check-versions
uv run --locked python scripts/test.py
pixi run --locked -e package build-conda
pixi run --locked -e package test-conda
```

Commit the validated sources and create the release tag. For submission to
[modular-community](https://github.com/modular/modular-community), copy the
recipe into a package directory in that repository and replace its local
`source.path` with `git: https://github.com/ersh04/mojolt.git` and
`rev: <the full 40-character release commit SHA>`. Preserve the source filter,
compiler pin, install paths, license, maintainer metadata, and tests. Build and
test that pinned recipe before opening a pull request. Increment `build.number`
when rebuilding the same Mojolt version, and reset it to zero for a new version.
Publication requires an explicitly authorized upstream submission or a
separately configured upload workflow and channel credentials; none are set up
by the packaging CI.

## Route WebSocket requests

```mojo
from std.collections import Span
from mojolt.websockets.sync.server import Router, Server, WSConnection


def echo(mut connection: WSConnection, message: Span[Byte, _]) raises:
    # Keep the original WebSocket message type in the reply.
    if connection.is_text():
        connection.send_text(String(from_utf8=message))
    else:
        connection.send_binary(message)


def uppercase(mut connection: WSConnection, message: Span[Byte, _]) raises:
    if connection.is_text():
        connection.send_text(String(from_utf8=message).upper())
    else:
        connection.close(1003, "Expected text")


def main() raises:
    var router = Router()
    router.add[echo]("/")
    router.add[echo]("/echo")
    router.add[uppercase]("/upper", subprotocols=["upper.v1"], compression=True)
    var server = Server("127.0.0.1", 8765, router=router^)
    server.serve_forever()
```

The handler receives a complete text or binary message, including messages assembled from multiple WebSocket fragments. Use `connection.is_text()` to distinguish the message type and the connection's send methods to reply to that client.

The router matches the raw, case-sensitive path before upgrading the connection.
Exact paths use a dictionary lookup and take precedence over templates. Query
parameters remain available as `connection.query_string`. The handler can also
read `connection.path` and `connection.subprotocol`. Unknown paths return HTTP 404.
`Server[handler](host, port)` retains its catch-all route.

```mojo
router.add[echo]("/chat")
router.add[echo]("/chat/{room_id}")
router.add[echo]("/users/{user_id}/events")
router.add[echo]("/notifications/*")
```

A named parameter captures one nonempty path segment. Read it with
`connection.path_param("room_id")`. A terminal `*` captures everything after its
preceding slash, including further slashes. Read it with
`connection.wildcard_tail()`. For example, `/notifications/a/b` captures `a/b`,
`/notifications/` captures an empty string, and `/notifications` requires its
own route. Both accessors return `Optional[String]` and preserve the original
percent encoding.

When templates overlap, the first differing segment decides precedence.
A literal outranks a named parameter, and a named parameter outranks a
wildcard. Registration order does not affect the match. Parameter names use
ASCII letters, digits and underscores and start with a letter or underscore.
Registration rejects duplicate exact paths, equivalent templates such as
`/chat/{room_id}` and `/chat/{id}`, and repeated names in one template.

Each call to `router.add[handler]` accepts these optional hooks.

| Argument | Signature and behavior |
| --- | --- |
| `check_request` | `def(request: HTTPRequest) raises -> Optional[HTTPResponse]` runs after handshake validation. Return `None` to proceed or an HTTP rejection with status 300–599. |
| `on_open` | `def(mut connection: WSConnection) raises` runs once after queuing HTTP 101, before the first message. |
| `on_close` | `def(mut connection: WSConnection, code: Int, reason: String) raises` runs once after transport cleanup for an upgraded connection. Code 1005 indicates an empty Close and 1006 indicates no Close was received. |

Use `RouteGroup` from `mojolt.websockets.sync.server` to share a literal prefix,
a request check, lifecycle hooks and per-connection limits. Pass the group to
each registration that should use its settings.

```mojo
var private_routes = RouteGroup(
    "/private", check_request=check_request, on_open=opened, on_close=closed,
    max_message_size=4096, max_pending_bytes=16384,
)
router.add[echo]("/", group=private_routes.copy())
router.add[echo]("/chat/{room_id}", group=private_routes^)
```

The example registers `/private` and `/private/chat/{room_id}`. The group check
runs first and short-circuits the route check when it rejects the request.
The group opens before the route and closes after it. Path parameters are
available to both sets of lifecycle hooks. Optional limits lower the server's
message-size and pending-output limits for each upgraded connection in the
group. The message-size limit applies to incoming and outgoing messages,
including fragmented messages. Set `max_message_size` to a positive byte
count and `max_pending_bytes` to at least 256 bytes.

For the request checks and lifecycle handlers, see
[the server fixture](tests/server_fixture.mojo).

To build your own application, save it as `your_app.mojo` and run:

```sh
uv run python scripts/build.py native package
uv run mojo build -I build your_app.mojo -Xlinker build/transport.o -Xlinker -lz -o build/your_app
```

The native bridge combines `native/transport.c`, `native/threading.c`, `native/control.c`, `native/tls.c`, `native/deflate.c`, and `native/uring.c` into the existing `build/transport.o` link target. These files wrap Linux socket, epoll, eventfd, opaque POSIX thread/mutex APIs, optional OpenSSL TLS operations, and io_uring readiness notifications. Worker management, task queues, and WebSocket processing remain in Mojo. Applications using the network transport must link the generated `build/transport.o` object file, as shown above.

## Ordered Sans-I/O processing

Use `MessageStream` from `mojolt.websockets.protocol.messages` with an open
`ServerProtocol` or `ClientProtocol`. Feed each input chunk once with
`MessageStream.feed(protocol, chunk)`. Call `stream.pull(protocol)` until it
returns `None`. Each result is one complete text or binary message or a control
frame. Handle it before the next pull. Drain `protocol.data_to_send()` after
each step, including when a parse error generates a Close, and flush all output
before honoring `protocol.get_eof_sent()`. The lower-level `receive_data` and
`events_received` interface remains available for batch frame inspection.

For reusable payload storage, pass a mutable `Frame` to
`stream.pull_into(protocol, frame)`. A true result makes the frame available
until the next call. Copy any bytes that must outlive the callback.
`WSConnection.send_binary` accepts both `Bytes` and a borrowed byte span.
It queues the message before returning, so a callback can pass its input
span directly.

The stream processes messages in wire order, including when Upgrade, several
messages and Close arrive in a single read. A Ping between fragments produces
a Pong without disturbing the current message. After Close the stream
discards subsequent input. See [RFC 6455 sections 5–7](https://www.rfc-editor.org/rfc/rfc6455.html#section-5).

## Client API

```mojo
from mojolt.websockets.sync.client import Client
from mojolt.websockets.utils.bytes import str_to_bytes


def main() raises:
    with Client("ws://127.0.0.1:8765/upper", subprotocols=["upper.v1"],
                compression=True, reconnect_attempts=3) as client:
        print(client.subprotocol())
        client.send_text("hel", fin=False)
        client.send_continuation(str_to_bytes("lo"), fin=True)
        print(client.recv_text())
```

Start fragments with `send_text`, `send_text_bytes` or `send_binary` and
`fin=False`. Use `send_text_bytes` to split a UTF-8 character between frames.
Pass `fin=True` on the last continuation. The client callbacks
`on_open(subprotocol: String)` and `on_close(code: Int, reason: String)` run
on the I/O thread for each established session.

Reconnects are disabled by default. `reconnect_attempts` enables bounded retries
on opening and unexpected read failures. The first retry is randomized up to `reconnect_delay_ms`
(default 250 ms). Later delays double and cap at 30 s. Each attempt uses a new nonce and
fresh protocol state. Received Close frames and rejected upgrades end the
session. Previously sent data is never replayed.

For asynchronous use, pass an unopened `Client` and a message callback to
`AsyncClient` from `mojolt.websockets.async_client`. Its `start()` returns an
`AsyncHandle` immediately. A dedicated thread handles network I/O and calls
`def message(handle: AsyncHandle, data: Bytes, is_text: Bool) raises`.
Use the handle from any thread to queue sends or a graceful `close()`.
Commands return a Boolean indicating queue admission. `stop()` requests
shutdown even with a full queue. Retain the owner and call `join()` to wait
for completion and report errors. Blocking callbacks and ongoing connect or
write operations delay shutdown. See [the compiled example](tests/async_fixture.mojo).

### Negotiation

The server selects the first configured subprotocol offered by the client.
An empty string means no protocol was selected. A client rejects unoffered
selections. Compression defaults to off. With `compression=True` on both
sides, Mojolt negotiates [permessage-deflate](https://www.rfc-editor.org/rfc/rfc7692.html)
with independent dictionaries per message. It compresses single-frame
messages, sends explicit fragments uncompressed, and accepts fragmented
compressed messages. Incoming wire bytes and decompressed data are each
limited by the message size setting. Avoid enabling compression for messages
that combine secrets with attacker-controlled input.

## Worker architecture

The default `worker_count=1` runs the existing level-triggered epoll reactor on
its calling thread. It creates no worker threads or task mailbox unless
`server.handle()` is requested. Existing server constructors, handlers, imports,
and link commands continue working.

With multiple workers, the managing thread starts one independent reactor per
worker. Each owns its listener, epoll instance, connection table, protocol state,
buffers, deadlines, and bounded task queue. `SO_REUSEPORT` distributes new TCP
connections among listeners configured before bind. IPv4, IPv6, nonblocking I/O,
and the existing backlog behavior are retained. Distribution is not guaranteed
to be perfectly balanced. An accepted connection stays on its original worker
for its complete lifetime; normal socket processing uses no global connection
lock.

`server.bind()` is an initialization barrier in multi-worker mode: it returns
after all workers have bound their listeners and registered their wake-up
channels. Port zero selects one shared port. If startup fails, all started
workers are notified and joined before their contexts are released.
`serve_forever()` then supervises the group and reports worker failures. A worker
failure stops the other workers instead of silently reducing server capacity.

Each reactor keeps one indexed deadline per connection. Earlier deadlines
update the heap immediately. When activity extends an idle deadline, the
reactor checks the new deadline when the old entry comes due. A local ready
list schedules buffered frames and TLS plaintext without another socket
event. The io_uring backend rearms only changed or completed watches.

For plain TCP connections without negotiated compression, complete binary
frames with payloads up to 125 bytes can be dispatched from the worker's receive buffer
when a read contains at least 512 bytes.
The worker owns that storage throughout the callback. This avoids copying the
payload through the stream reader and frame buffer. Header and size checks
use the same decoder as the general parser. Fragmentation, partial frames, control frames,
text, TLS and compression continue through the ordered message stream.

Each worker reuses a 64 KiB receive buffer and frame storage across connections.
When a large plain TCP queue grows, the reactor can send its two segments
together with `sendmsg`. Short writes advance only the accepted prefix.
TLS connections keep a contiguous queue for OpenSSL retries.
After a short plain TCP read, the reactor dispatches complete buffered messages
and attempts their replies before reading again. Level-triggered polling reports
any remaining input or EOF on the next turn. TLS retains its buffered-record and
retry handling.

### Configuration

```mojo
var router = Router()
router.add[echo]("/echo")
var server = Server(
    "127.0.0.1", 8765, router=router^,
    worker_count=0,
    cpu_affinity=False,
    affinity_strict=True,
    task_queue_capacity=1024,
    shutdown_timeout_ms=5000,
    startup_timeout_ms=10000,
    backlog=128,
)
server.bind()
server.serve_forever()
```

- `worker_count=1`: direct execution on the calling thread. A positive larger
  value starts that many native workers; zero selects the number of CPUs in the
  managing thread's available affinity mask. After binding, `worker_count`
  contains the resolved count.
- `cpu_affinity=False`: workers inherit the managing thread's allowed CPUs.
  When enabled for native workers, workers are assigned available logical CPU
  IDs in round-robin order. IDs may be sparse; explicit counts may oversubscribe
  them. The CPU list is read before workers apply their own masks. Direct mode
  does not change the calling thread's affinity.
- `affinity_strict=True`: an affinity error fails startup and joins the group.
  With `False`, a warning is logged and the worker retains its inherited mask.
- `max_queue_bytes=67108864` bounds retained queue storage across **all workers**.
  It charges output buffers, partial input and fragment buffers, mailbox payloads
  and batches in progress. Pending data reserves 127 bytes for a final Close.
  The service rejects excess commands and isolates overflowing connections.
  Each worker caches one drained output buffer of at most 4 KiB, including
  its Close reservation. The combined cache allowance is at most one eighth
  of the budget across all workers. Cached storage remains charged.
  A partial write keeps its buffer and reservation on the owning connection.
  Per-connection metadata, worker input and frame scratch space, fixed task
  slots, temporary codec buffers, socket buffers and OpenSSL allocations are
  outside this limit.
- `max_pending_bytes` limits unsent application output on one connection.
  The reactor pauses input between messages when pending bytes reach 75% of
  this limit (rounded up) or 256 KiB, whichever is smaller. It resumes at
  half that threshold and processes buffered frames first. A single callback
  can still exceed the hard limit, in which case the send raises an error.
- `task_queue_capacity`: maximum pending commands per worker. Each payload is
  limited by `max_request_body_size`; one additional bounded consumer batch may
  be in progress. Queue capacity does not reserve payload memory in advance.
- `shutdown_timeout_ms`: absolute deadline for closing active connections after
  the reactor observes stopping. `close_timeout_ms` still bounds each individual
  close handshake.
- `startup_timeout_ms`: deadline for waiting at the initialization barrier.
  Cleanup still joins workers already inside a blocking system resolver or
  callback; the deadline cannot preempt that operation.
- `backlog=128`: listening backlog for every worker.

Existing connection, handshake, idle, message, and outgoing-buffer limits apply
**per worker**. Logical CPU availability reflects affinity, not cgroup CPU
bandwidth quotas. Automatic worker selection can therefore exceed a container's
CPU quota; use an explicit count when appropriate. Multi-worker startup reports
an error if reuseport is unavailable; direct mode remains available.

### Connection ownership and cross-thread commands

Callbacks for one connection always execute sequentially on its owning worker.
Callbacks on different workers may execute simultaneously. Protect application
state shared by callbacks. A blocking callback blocks its worker and delays that
worker's shutdown until the callback returns. Internal queue locks are released
before protocol operations or callbacks run.

`WSConnection` and borrowed `Span` values belong to their callback/reactor and
must not be retained or passed to another thread. Instead, copy
`connection.identifier()` and `connection.server_handle()`. The identifier
contains a worker index, an increasing local connection ID, and a server-run
epoch; it is independent of reusable file descriptors. The handle uses atomic
reference counting to retain synchronized mailbox storage.

```mojo
var id = connection.identifier()
var handle = connection.server_handle()
var accepted = handle.send_text(id, "queued reply")
if not accepted:
    connection.close(1013, "Worker queue is unavailable")
```

The same handle may be copied to other application threads. `send_text`,
`send_binary`, and `close` return `False` when the queue is full, stopping, closed,
or given a token from another run. Binary payload ownership is transferred;
no borrowed data crosses threads. A successful return means **enqueued**, not
confirmed delivery. Commands for already-closed connections are discarded.
Commands preserve order within a worker's queue; concurrent producers are
ordered by mutex acquisition, with no earlier ordering implied between threads.
Commands enqueued by a callback execute after it returns.

Direct-mode applications call `server.handle()` before serving to enable the
same queue API. Multi-worker callbacks always have a handle. Handles may outlive
the server: stopped mailboxes remain valid objects and reject new commands.

### Graceful shutdown and runtime safety

Call `handle.shutdown()` from any thread or `connection.request_shutdown()` from
a callback. Requests are idempotent and do not join the calling worker. Stop
flags have reserved storage independent of ordinary queue capacity, and eventfd
wakes blocked workers without sleep-based polling. Each reactor stops accepting,
discards pending commands, sends WebSocket close code 1001, and closes remaining
connections at its deadline. The managing thread joins every created worker
before releasing stable contexts, sockets, epoll descriptors, and mailboxes.
The owning thread may also call `server.shutdown()` to stop and join a group.
In direct mode this method retains its immediate resource-cleanup behavior;
callback/handle requests initiate the graceful sequence.

The native threading and control APIs return zero on success or positive POSIX
status codes; count queries return nonnegative values or negative POSIX errors.
Join/detach clear an opaque handle only after success, so failures retain
ownership. Platform-specific pthread and CPU-mask layouts stay in native code.

Native entry points contain all exceptions and use the supported, process-wide
[`initialize_runtime()`](https://mojolang.org/docs/std/runtime/initialize_runtime/)
API. The Mojo Thread API requires an explicit, non-null, stable context pointer.
Thread destruction joins owned handles; server workers are never silently
detached. Context addresses remain stable until join. Interoperability tests
exercise concurrent native threads, Mojo allocations/destruction, context
passing, repeated joins, and initialization failures on Mojo 1.3.0. Python
interpreter access from worker callbacks is outside this verified contract.

## io_uring notifications through epoll

Select the socket readiness backend when constructing a server:

```mojo
var router = Router()
router.add[echo]("/echo")
var server = Server(
    "127.0.0.1", 8765, router=router^,
    worker_count=2,
    io_backend="io_uring",
    io_uring_entries=256,
)
server.serve_forever()
```

| Setting | Behavior |
| --- | --- |
| `io_backend="epoll"` | Default; keep the existing socket readiness path. |
| `io_backend="io_uring"` | Require an io_uring ring per worker; report initialization errors. |
| `io_backend="auto"` | Try io_uring, falling back to epoll for unsupported or denied setup. Resource exhaustion remains an error. |
| `io_uring_entries=256` | Submission queue size, from 2 to 32768; independent of the number of outstanding socket polls. |

Each reactor creates a nonblocking, close-on-exec `eventfd`, registers it using
`io_uring_register(..., IORING_REGISTER_EVENTFD, ...)`, and adds it to its existing
`epoll`. This is the syscall equivalent of liburing's `io_uring_register_eventfd`
helper; liburing is not required. New code builds with Linux UAPI headers and
uses only libc. The ring requires `IORING_FEAT_NODROP` (Linux 5.5 or later) and
permission to invoke the io_uring syscalls. The io_uring backend supports up to
32768 connections per worker. `auto` falls back only during initialization;
ring-level runtime errors stop the affected reactor through the existing worker lifecycle.

Accepted sockets use single-shot `IORING_OP_POLL_ADD`. When a poll completes,
the kernel posts a CQE and signals the registered eventfd. `epoll_wait` wakes;
the handler drains eventfd and consumes CQ entries. Notifications are hints,
and their counter is not treated as a CQE count. CQ entries left after a bounded
batch are consumed on subsequent turns before waiting. See the kernel interface
contract in [io_uring_register(2)](https://man7.org/linux/man-pages/man2/io_uring_register.2.html).

Readiness results feed the same WebSocket/TLS handlers as epoll. Actual reads
and writes remain nonblocking transport calls; this backend does not submit
`IORING_OP_RECV` or `IORING_OP_SEND`. OpenSSL keeps its existing socket BIO,
retry buffers, and worker ownership. TLS computation runs on the connection's
worker without a separate TLS pool. Listeners and worker command channels
remain registered directly in epoll, and command processing remains available
when many socket completions are ready.

Each poll carries a generation token. Mask changes and connection removal
cancel obsolete polls; late CQEs cannot affect a new connection reusing a file
descriptor or registry slot. The next reactor turn rearms consumed single-shot
polls after their handlers run. Ring teardown precedes connection destruction;
io_uring requests contain no borrowed application-buffer pointers.

Build and run the [io_uring echo example](examples/io_uring_server.mojo):

```sh
uv run --locked python scripts/build.py example-io-uring
./build/example-io-uring 127.0.0.1 8765 2
```

The `shutdown` text message requests graceful termination. Existing examples
and applications retain epoll unless they select another backend. For tests,
`--io-backend io_uring` selects the backend in the server fixtures:

```sh
uv run --locked python scripts/test.py --io-backend io_uring
uv run --locked python scripts/test.py --tls openssl --io-backend io_uring --build-dir build/uring-tls
```

The full suite also checks CQ notification, cancellation, descriptor reuse,
completion batches, and syscall denial. Protocol, worker, and TLS regressions
are repeated through io_uring when the test environment permits it; native
setup-denial and fallback tests also run when ring creation is unavailable.

## Examples and validation

- [Echo server](src/main.mojo) and [client](examples/client.mojo).
- [Multithreaded echo server](examples/multithreaded_server.mojo): automatic
  worker count, optional affinity, and shutdown from a callback. Build with
  `uv run python scripts/build.py example-multithreaded`, then run
  `./build/example-multithreaded`. Sending the text `shutdown` stops the server.
- `uv run python scripts/test.py` builds all examples and runs native, Mojo,
  single-reactor, multi-reactor, and independent wire-protocol regressions.
- `uv run --locked python scripts/benchmark_workers.py --workers 1,2 --clients 16
  --messages 2000 --scenario all --output build/benchmarks/baseline.json`
  builds a dedicated benchmark server and measures echo, connection setup,
  idle resource usage, and slow-reader isolation with warmup and repeated runs.
  Reports include RTT percentiles, throughput, CPU, RSS, and JSON summaries.
  External `ws://` and certificate-verified `wss://` echo servers are supported.
  See the [benchmark guide](benchmarks_test/README.md) for pipeline workloads, TLS,
  measurement boundaries, and functional checks. Python client overhead can
  limit the measured rate; results describe the complete test configuration.

## Native TLS

Native TLS is optional at build time. Enable it explicitly and use a separate
output directory so that the plaintext-only and OpenSSL objects cannot be
confused:

```sh
uv run --locked python scripts/build.py examples --tls openssl --build-dir build/tls
uv run --locked python scripts/test.py --tls openssl --build-dir build/tls
```

Install OpenSSL 3.x development headers, libraries, and the `openssl` CLI used by
the tests. For example, on Ubuntu these are provided by `libssl-dev` and
`openssl`. Custom toolchains can supply include and library paths through the
existing `CPPFLAGS` and `LDFLAGS` settings. With `--tls off`, the same native ABI
uses disabled-backend stubs and has no OpenSSL symbol dependencies. Attempting
`wss://` in that build raises an explicit error.

### Server and client API

```mojo
from std.collections import Span
from mojolt.websockets.sync.server import Router, Server, WSConnection
from mojolt.websockets.tls import TLSServerConfig


def echo(mut connection: WSConnection, message: Span[Byte, _]) raises:
    if connection.is_text():
        connection.send_text(String(from_utf8=message))
    else:
        connection.send_binary(message)


def main() raises:
    var router = Router()
    router.add[echo]("/echo")
    var server = Server(
        "127.0.0.1", 8765, router=router^,
        tls=TLSServerConfig("fullchain.pem", "private-key.pem"),
        worker_count=2,
        cpu_affinity=False,
        tls_handshake_timeout_ms=10000,
        max_tls_handshakes=128,
    )
    server.serve_forever()
```

A server listener is explicitly plaintext or TLS. It does not detect or switch
protocols from the first incoming bytes. Certificate loading and key matching
must succeed before a worker reports readiness; startup failure stops and joins
the group. Each worker owns a separate configured context and each accepted
connection owns its own TLS state. Connections remain on that worker throughout
their lifetime, including handshake, encryption, decryption, and shutdown.

The client automatically enables TLS for `wss://` and verifies both the certificate
chain and the DNS name or IP from the URL. It sends SNI for DNS names. System CA
paths are used by default; `TLSClientConfig(ca_file=..., ca_path=...)` selects an
explicit trust store instead. There is no option to disable peer verification
or fall back to plaintext after a TLS failure.

```mojo
from mojolt.websockets.sync.client import Client
from mojolt.websockets.tls import TLSClientConfig


def main() raises:
    with Client(
        "wss://localhost:8765/echo",
        tls=TLSClientConfig(ca_file="test-ca.pem"),
        timeout_ms=30000,
        tls_handshake_timeout_ms=10000,
    ) as connection:
        connection.send_text("Hello over TLS")
        print(connection.recv_text())
```

TLS configuration values are explicitly copyable. Pass a newly constructed
configuration as above, move a named configuration with `tls=config^`, or copy it
with `tls=config.copy()`. Supplying client TLS settings with a `ws://` URL is an
error. `minimum_version` and `maximum_version` accept `12` and `13`, defaulting to
TLS 1.2 through TLS 1.3. TLS compression, renegotiation, and early data are disabled.
The current WebSocket handshake remains HTTP/1.1; HTTP/2 is not negotiated.

The [TLS server example](examples/tls_server.mojo) accepts a certificate, key,
bind host, port, and worker count. The [TLS client example](examples/tls_client.mojo)
accepts a URL and optional CA file:

```sh
./build/tls/example-tls-server fullchain.pem private-key.pem 127.0.0.1 8765 2
./build/tls/example-tls-client wss://localhost:8765/echo test-ca.pem
```

The example server treats the text `shutdown` as a request for bounded shutdown.
For a publicly trusted server, omit the client example's CA-file argument. The
private key remains in the application configuration; it is not included in the
library package.

### Mutual TLS, SNI and certificate rotation

```mojo
var tls = TLSServerConfig("default.pem", "default.key", client_ca="clients-ca.pem")
tls.add_sni("chat.example.org", "chat.pem", "chat.key")
var client_tls = TLSClientConfig("server-ca.pem", certificate="client.pem", private_key="client.key")
```

Setting `client_ca` requires a verified client certificate, including on named
virtual hosts. SNI uses case-insensitive exact DNS names. Unknown or absent
names use the default certificate. The client still verifies the server.
After replacing the configured files, call `handle.reload_tls()` on a
`ServerHandle` obtained before serving. Each worker builds a new context and
swaps it in for future connections only after all certificates load. A failed
reload logs an error and retains that worker's previous context. Reload
requests are asynchronous and can coalesce. Workers switch independently.

### Nonblocking I/O and lifetime

A TLS handshake runs once for each new TCP connection, before HTTP Upgrade.
Messages on that connection reuse its TLS state. `SSL_write_ex` encrypts framed
WebSocket bytes while executing on the owning worker. Incoming bytes are
decrypted on that worker before reaching the WebSocket parser. The synchronous
client uses the same transport with `poll` and absolute deadlines.

The reactor follows the readiness requested by the TLS operation: reads can
need writable readiness and writes can need readable readiness. A pending write
that needs input does not keep `EPOLLOUT` enabled solely because its application
queue is nonempty. OpenSSL-buffered plaintext is scheduled locally without
waiting for a new TCP event. Ordinary idle reads do not prevent queued outgoing
commands from being sent.

The C bridge retains at most one 16 KiB plaintext retry block per connection,
allocated lazily on the first write. Its address, bytes, and length remain stable
until OpenSSL accepts that write. Appending Pong, Close, or application messages
can therefore move the Mojo output queue without violating OpenSSL's retry
contract. The logical pending-byte limit includes that prefix once; the native
copy and OpenSSL's internal allocations are additional bounded transport memory.
A socket BIO uses `MSG_NOSIGNAL` without changing the application's signal handlers.

WebSocket Close is followed by nonblocking TLS `close_notify`, using the remaining
close deadline. Abort and destructors release resources immediately without
waiting for the peer. Unexpected TCP EOF without `close_notify` is a TLS error.
The transport is the sole owner of its fd; freeing the TLS session does not close
it a second time.

`tls_handshake_timeout_ms` bounds the TLS stage. On the server,
`handshake_timeout_ms` starts when TLS completes, and `max_tls_handshakes` limits
simultaneous incomplete TLS opens per worker. Existing connection and queue
limits also include these connections. The client shares `timeout_ms` across
TCP, TLS, and HTTP Upgrade, with the TLS stage additionally capped by its own
limit. DNS resolution remains synchronous and cannot be interrupted by these
deadlines; elapsed time is checked after it returns.

### Native linking

Applications using an OpenSSL-enabled native object or archive must link its
libraries explicitly, including applications that choose plaintext connections
at runtime:

```sh
uv run --locked mojo build -I build/tls your_app.mojo \
  -Xlinker build/tls/transport.o -Xlinker -lz -Xlinker -lssl -Xlinker -lcrypto -o build/tls/your_app
```

The build script adds these flags for its own executable targets. The generated
and installed `native-link.json` records `tls` and the required `libraries`.
Importing `.mojoc` does not automatically add native or OpenSSL libraries.

## Current limitations

The native transport supports IPv4 and IPv6 on Linux and optional OpenSSL TLS for clients and servers. The asynchronous client uses one native thread per client. Compression supports the no-context-takeover profile with 15-bit windows.

The message handler runs on its owning reactor thread. Long computations, database calls, or other blocking operations delay that worker's other connections. The shutdown deadline bounds network draining after callbacks return; it cannot preempt a blocked callback. Queue commands discarded during stopping are not acknowledged individually. Linux is the supported platform; other operating systems and Python interpreter interop on workers are not validated.

## CI and release artifacts

[Source CI](https://github.com/ersh04/mojolt/actions/workflows/ci.yml) builds all
targets and runs the complete test suite with GCC and Clang on Ubuntu 24.04
x86_64 for pushes and pull requests to `main`, and for manual runs. It uses
Python 3.14, Mojo 1.3.0, and the dependencies locked by uv.

[Pixi packaging CI](https://github.com/ersh04/mojolt/actions/workflows/pixi.yml)
also runs for version tags. Successful packaging runs retain the tested Conda
package and diagnostic logs in **Artifacts** for 14 days. This workflow uses
read-only repository permissions and MIT-licensed actions pinned to commit
SHAs. Tags trigger validation and artifact creation; external channel uploads
and GitHub Release creation are separate, explicitly configured operations.

After completing the release checks above, tag version `1.3.0` with:

```sh
git tag v1.3.0
git push origin v1.3.0
```

## License

Distributed under the [MIT License](LICENSE).
