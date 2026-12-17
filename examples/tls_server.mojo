"""Serve encrypted WebSocket echo on independent worker reactors."""
from std.collections import Span
from std.sys import argv
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.sync.server import Router, Server, WSConnection
from mojolt.websockets.tls import TLSServerConfig


def echo(mut connection: WSConnection, message: Span[Byte, _]) raises:
    if connection.is_text():
        var text = String(from_utf8=message)
        if text == "shutdown":
            connection.request_shutdown()
        else:
            connection.send_text(text)
    else:
        connection.send_binary(Bytes(message))


def main() raises:
    var args = argv()
    if len(args) < 3:
        raise Error("Usage: tls-server certificate.pem private-key.pem [host] [port] [workers]")
    var host = String(args[3]) if len(args) > 3 else "127.0.0.1"
    var port = Int(String(args[4])) if len(args) > 4 else 8765
    var workers = Int(String(args[5])) if len(args) > 5 else 1
    var router = Router()
    router.add[echo]("/")
    router.add[echo]("/echo")
    var server = Server(
        host, port,
        router=router^, tls=TLSServerConfig(args[1], args[2]),
        worker_count=workers,
    )
    server.bind()
    print("Listening on wss://", server.address(), sep="", flush=True)
    server.serve_forever()
