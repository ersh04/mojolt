"""Exercise TLS, connection worker ownership, and queued commands."""
from std.collections import Span
from std.sys import argv
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.sync.server import Router, Server, WSConnection
from mojolt.websockets.tls import TLSServerConfig


def echo(mut connection: WSConnection, data: Span[Byte, _]) raises:
    if connection.is_text():
        var text = String(from_utf8=data)
        if text == "__stop__":
            connection.request_shutdown()
        elif text == "__reload__":
            connection.server_handle().reload_tls()
            connection.send_text("requested")
        elif text == "__worker__":
            connection.send_text(String(connection.identifier().worker))
        elif text == "__queued__":
            if not connection.server_handle().send_text(connection.identifier(), "queued"):
                raise Error("Queue rejected command")
        elif text == "__close__":
            connection.close(1000, "done")
        else:
            connection.send_text(text)
    else:
        connection.send_binary(Bytes(data))


def main() raises:
    var args = argv()
    var count = Int(String(args[3])) if len(args) > 3 else 1
    var host = String(args[4]) if len(args) > 4 else "127.0.0.1"
    var minimum = Int(String(args[5])) if len(args) > 5 else 12
    var maximum = Int(String(args[6])) if len(args) > 6 else 13
    var config = TLSServerConfig(args[1], args[2], minimum_version=minimum, maximum_version=maximum)
    if len(args) > 9 and args[9] != "-":
        config.client_ca = String(args[9])
    if len(args) > 11:
        config.add_sni("localhost", String(args[10]), String(args[11]))
    var router = Router()
    router.add[echo]("/")
    router.add[echo]("/echo")
    var server = Server(
        host, 0, router=router^, tls=config^, worker_count=count, cpu_affinity=len(args) > 7 and String(args[7]) == "pin",
        io_backend=String(args[8]) if len(args) > 8 else "epoll",
        max_connections=128, max_tls_handshakes=32, max_request_body_size=1048576,
        max_pending_bytes=4194304, tls_handshake_timeout_ms=500,
        handshake_timeout_ms=500, close_timeout_ms=500, idle_timeout_ms=10000,
        shutdown_timeout_ms=1000,
    )
    server.bind()
    var handle = server.handle()
    print("READY ", server.port, flush=True)
    server.serve_forever()
    print("STOPPED", flush=True)
