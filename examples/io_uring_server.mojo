"""Запустить WebSocket echo с уведомлениями io_uring через eventfd и epoll."""
from std.collections import Span
from std.sys import argv
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.sync.server import Server, WSConnection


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
    var host = String(args[1]) if len(args) > 1 else "127.0.0.1"
    var port = Int(String(args[2])) if len(args) > 2 else 8765
    var workers = Int(String(args[3])) if len(args) > 3 else 1
    var server = Server[echo](host, port, worker_count=workers, io_backend="io_uring")
    server.bind()
    print("Listening on ws://", server.address(), sep="", flush=True)
    server.serve_forever()
