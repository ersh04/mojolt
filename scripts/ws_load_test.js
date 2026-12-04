import { WebSocket } from 'k6/websockets';
import { setTimeout, clearTimeout, setInterval, clearInterval } from 'k6/timers';
import exec from 'k6/execution';
import { check } from 'k6';
import { Counter, Gauge, Rate, Trend } from 'k6/metrics';

// Run: k6 run --vus 100 --duration 30s scripts/ws_load_test.js
// WINDOW=1 measures sequential echo; WINDOW=8 allows eight requests in flight.
// MODE=interval uses paced sends to exercise many simultaneous connections.
function integer(name, fallback, min, max) {
    const value = Number(__ENV[name] === undefined ? fallback : __ENV[name]);
    if (!Number.isSafeInteger(value) || value < min || value > max) {
        throw new Error(`${name}: expected an integer between ${min} and ${max}`);
    }
    return value;
}

const MODE = __ENV.MODE || 'throughput';
const URL = __ENV.WS_URL || 'ws://127.0.0.1:8765/ws';
const WINDOW = integer('WINDOW', 1, 1, 1024);
const PAYLOAD_BYTES = integer('PAYLOAD_BYTES', 64, 32, 1048576);
const INTERVAL_MS = integer('INTERVAL_MS', 1000, 1, 60000);
const WARMUP_MS = integer('WARMUP_MS', 0, 0, 3600000);
const REPLY_TIMEOUT_MS = integer('REPLY_TIMEOUT_MS', 10000, 50, 60000);
const DRAIN_MS = integer('DRAIN_MS', 5000, 50, 60000);
const padding = 'x'.repeat(PAYLOAD_BYTES);
if (!['throughput', 'interval'].includes(MODE)) {
    throw new Error('MODE: expected throughput or interval');
}
if (WINDOW * PAYLOAD_BYTES > 8388608) {
    throw new Error('WINDOW * PAYLOAD_BYTES must not exceed 8 MiB per client');
}

const sent = new Counter('echo_sent');
const received = new Counter('echo_received');
const missing = new Counter('echo_missing');
const mismatches = new Counter('echo_mismatches');
const errors = new Counter('echo_errors');
const timeouts = new Counter('echo_timeouts');
const pacedSkips = new Counter('echo_interval_skips');
const sessionsOK = new Rate('echo_sessions_ok');
const rtt = new Trend('echo_rtt', true);
const measurementSeconds = new Gauge('echo_window_seconds');

export const options = {
    vus: 50,
    duration: '30s',
    summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
    thresholds: {
        checks: ['rate==1'],
        echo_sessions_ok: ['rate==1'],
        echo_received: ['count>0'],
        echo_missing: ['count==0'],
        echo_mismatches: ['count==0'],
        echo_errors: ['count==0'],
        echo_timeouts: ['count==0'],
        echo_interval_skips: ['count==0'],
    },
};

function durationMS(value) {
    const units = { ns: 0.000001, us: 0.001, 'µs': 0.001, ms: 1, s: 1000, m: 60000, h: 3600000 };
    const pattern = /(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h)/g;
    let total = 0;
    let end = 0;
    let match;
    while ((match = pattern.exec(value)) !== null) {
        if (match.index !== end) exec.test.abort('Unsupported test duration');
        total += Number(match[1]) * units[match[2]];
        end = pattern.lastIndex;
    }
    if (!total || end !== String(value).length) {
        exec.test.abort('Specify the test duration using --duration, for example 30s or 1m30s');
    }
    return total;
}

export default function () {
    // Use the resolved scenario duration, including CLI overrides.
    const duration = durationMS(exec.test.options.scenarios[exec.scenario.name].duration);
    if (WARMUP_MS >= duration) exec.test.abort('WARMUP_MS must be shorter than the test duration');
    const deadline = exec.scenario.startTime + duration;
    const warmupEnd = exec.scenario.startTime + WARMUP_MS;
    if (Date.now() >= deadline) return;
    measurementSeconds.add((duration - WARMUP_MS) / 1000);
    for (const counter of [sent, received, missing, mismatches, errors, timeouts, pacedSkips]) counter.add(0);

    const pending = new Array(WINDOW);
    let head = 0;
    let tail = 0;
    let opened = false;
    let draining = false;
    let closing = false;
    let finalized = false;
    let failed = false;
    let validReplies = 0;
    let paceTimer;
    let drainTimer;
    const started = Date.now();
    const socket = new WebSocket(URL, [], { tags: { mode: MODE } });
    const stopTimer = setTimeout(stopSending, Math.max(1, deadline - Date.now()));
    const watchdog = setInterval(() => {
        const oldest = pending[head % WINDOW];
        const since = opened ? (oldest ? oldest.at : Date.now()) : started;
        if (!closing && Date.now() - since >= REPLY_TIMEOUT_MS) {
            timeouts.add(1);
            failed = true;
            close();
        }
    }, Math.max(10, Math.min(1000, Math.floor(REPLY_TIMEOUT_MS / 4))));

    function close() {
        if (closing) return;
        closing = true;
        clearTimeout(stopTimer);
        clearTimeout(drainTimer);
        clearInterval(paceTimer);
        clearInterval(watchdog);
        socket.close();
    }

    function stopSending() {
        if (draining || closing) return;
        draining = true;
        clearInterval(paceTimer);
        if (head === tail) {
            close();
        } else {
            // Drain all pending echoes before closing, subject to an explicit timeout.
            drainTimer = setTimeout(() => {
                timeouts.add(1);
                failed = true;
                close();
            }, DRAIN_MS);
        }
    }

    function sendOne() {
        if (closing || draining || socket.readyState !== WebSocket.OPEN) return;
        const now = Date.now();
        if (now >= deadline) {
            stopSending();
            return;
        }
        if (tail - head >= WINDOW) return;
        // Sequence numbers distinguish replies; ASCII keeps the byte size exact.
        const prefix = `${__VU}:${__ITER}:${tail}:`;
        const payload = prefix + padding.slice(prefix.length);
        const measured = now >= warmupEnd;
        pending[tail % WINDOW] = { payload, at: now, measured };
        tail++;
        if (measured) sent.add(1);
        socket.send(payload);
    }

    socket.onopen = () => {
        opened = true;
        if (Date.now() >= deadline || closing) {
            stopSending();
            return;
        }
        sendOne();
        if (MODE === 'throughput') {
            while (tail - head < WINDOW && !draining && !closing) sendOne();
        } else {
            paceTimer = setInterval(() => {
                if (Date.now() >= deadline) {
                    stopSending();
                } else if (tail - head >= WINDOW) {
                    // A bounded window prevents an unbounded request backlog.
                    pacedSkips.add(1);
                } else {
                    sendOne();
                }
            }, INTERVAL_MS);
        }
    };

    socket.onmessage = (event) => {
        if (closing) return;
        const request = pending[head % WINDOW];
        if (!request || event.data !== request.payload) {
            mismatches.add(1);
            failed = true;
            close();
            return;
        }
        pending[head % WINDOW] = undefined;
        head++;
        validReplies++;
        if (request.measured) {
            received.add(1);
            rtt.add(Date.now() - request.at);
        }
        if (draining || Date.now() >= deadline) {
            stopSending();
            if (head === tail) close();
        } else if (MODE === 'throughput') {
            sendOne();
        }
    };

    socket.onerror = () => {
        errors.add(1);
        failed = true;
        close();
    };

    socket.onclose = () => {
        if (finalized) return;
        finalized = true;
        closing = true;
        clearTimeout(stopTimer);
        clearTimeout(drainTimer);
        clearInterval(paceTimer);
        clearInterval(watchdog);
        let unresolved = 0;
        for (const request of pending) if (request && request.measured) unresolved++;
        missing.add(unresolved);
        const complete = opened && draining && head === tail && validReplies > 0 && !failed;
        sessionsOK.add(complete);
        check(opened, { 'successful WebSocket handshake': (value) => value });
        check(complete, { 'all messages received an exact echo': (value) => value });
    };
}

export function handleSummary(data) {
    const metrics = data.metrics;
    const count = (name) => metrics[name] ? metrics[name].values.count : 0;
    const window = metrics.echo_window_seconds ? metrics.echo_window_seconds.values.value : 0;
    const values = metrics.echo_rtt ? metrics.echo_rtt.values : {};
    const format = (value) => value === undefined ? '—' : value.toFixed(2);
    // Normalize acknowledged requests by their admission window, excluding warmup and drain time.
    const lines = [
        `\nMode: ${MODE}; window: ${WINDOW}; payload: ${PAYLOAD_BYTES} B`,
        `Admission window after warmup: ${format(window)} s`,
        `echo_sent=${count('echo_sent')}  echo_received=${count('echo_received')}  echo_missing=${count('echo_missing')}`,
        `Acknowledged requests / admission window: ${format(window ? count('echo_received') / window : 0)} /s`,
        `echo_rtt, ms: avg=${format(values.avg)}  med=${format(values.med)}  p95=${format(values['p(95)'])}  p99=${format(values['p(99)'])}  max=${format(values.max)}`,
        `Errors=${count('echo_errors')}  mismatches=${count('echo_mismatches')}  timeouts=${count('echo_timeouts')}  interval skips=${count('echo_interval_skips')}`,
        `Sessions=${count('ws_sessions')}  successful=${format(metrics.echo_sessions_ok ? metrics.echo_sessions_ok.values.rate * 100 : 0)}%`,
        `RTT uses Date.now() with 1 ms resolution. Full metrics include warmup and drain time.\n`,
    ];
    const output = { stdout: lines.join('\n') };
    if (__ENV.SUMMARY_JSON) output[__ENV.SUMMARY_JSON] = JSON.stringify(data, null, 2);
    return output;
}
