"""Compile-time defaults and resource limits for WebSocket servers."""

from mojolt.websockets.aliases import DEFAULT_BUFFER_SIZE


struct WorkerMode:
    comptime AUTO = 0
    comptime DIRECT = 1
    comptime UNPINNED = -1
    comptime LOCAL_ID = 0
    comptime THREAD_NAME_PREFIX = "mojolt-"


struct ServerDefaults:
    """Constructor defaults shared by the server, connections and transport."""
    comptime MAX_CONNECTIONS = 1024
    comptime MAX_PENDING_BYTES = 20 * 1024 * 1024
    comptime MAX_HEADER_BYTES = 64 * 1024
    comptime HANDSHAKE_TIMEOUT_MS = 10_000
    comptime IDLE_TIMEOUT_MS = 60_000
    comptime CLOSE_TIMEOUT_MS = 5_000
    comptime SHUTDOWN_TIMEOUT_MS = 5_000
    comptime STARTUP_TIMEOUT_MS = 10_000
    comptime TLS_HANDSHAKE_TIMEOUT_MS = 10_000
    comptime MAX_TLS_HANDSHAKES = 128
    comptime BACKLOG = 128
    comptime TASK_QUEUE_CAPACITY = 1024
    comptime CPU_AFFINITY = False
    comptime AFFINITY_STRICT = True
    comptime COMPRESSION = False
    comptime WORKER_COUNT = WorkerMode.DIRECT
    comptime IO_URING_ENTRIES = 256


struct ReactorLimits:
    """Bound each reactor turn and the memory retained between turns."""
    comptime MIN_QUEUE_BYTES = 256
    comptime MIN_PENDING_BYTES = 256
    comptime ACCEPT_BATCH = 64
    comptime ACCEPT_RETRY_MS = 100
    comptime READ_BATCH = 4
    comptime SHORT_MASKED_HEADER_BYTES = 6
    comptime BORROW_MIN_READ_BYTES = 512
    comptime WRITE_BATCH_BYTES = 256 * 1024
    comptime GATHER_THRESHOLD_BYTES = 16 * 1024
    comptime OUTPUT_GROWTH_FACTOR = 2

    # Pause with one quarter of the queue free, then resume at half the high mark.
    comptime HIGH_WATER_MAX_BYTES = 256 * 1024
    comptime HEADROOM_DIVISOR = 4
    comptime RESUME_DIVISOR = 2

    # Share a single drained output buffer across all connections of a worker.
    comptime OUTPUT_CACHE_MAX_BYTES = 4 * 1024
    comptime CACHE_BUDGET_DIVISOR = 8
    comptime INPUT_COMPACT_MIN_BYTES = 1024
    comptime INPUT_COMPACT_RATIO = 2
    comptime MAX_SCRATCH_BYTES = 2 * DEFAULT_BUFFER_SIZE


# Listener and wake-up identifiers are never assigned to a client.
comptime LISTENER_ID: UInt64 = 0
comptime FIRST_CLIENT_ID: UInt64 = LISTENER_ID + 1
comptime UNASSIGNED_ID: UInt64 = 0
comptime TLS_PENDING = 0
comptime NO_ROUTE = -1
comptime NO_DEADLINE = 0
comptime NO_EPOCH = 0
