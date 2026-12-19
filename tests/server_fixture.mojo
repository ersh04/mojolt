from std.collections import Span, Optional
from mojolt.websockets.http import Headers, Header, HTTPRequest, HTTPResponse
from std.sys import argv
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.sync.server import Router, Server, WSConnection


def echo(mut conn: WSConnection, data: Span[Byte, _]) raises:
    if conn.is_text():
        var text = String(from_utf8=data)
        if text == "__fail__":
            raise Error("Intentional handler failure")
        if text == "__close__":
            conn.close(1000, "done")
        else:
            conn.send_text(text)
    else:
        conn.send_binary(data)


def replaced(mut connection: WSConnection, message: Bytes) raises:
    var reply: Bytes = [111, 119, 110, 101, 100]
    connection.send_binary(reply)



def uppercase(mut connection: WSConnection, message: Span[Byte, _]) raises:
    if connection.is_text():
        connection.send_text(String(from_utf8=message).upper())
    else:
        connection.close(1003, "Expected text")


def check_request(request: HTTPRequest) raises -> Optional[HTTPResponse]:
    if request.headers.get("X-Test") == "yes":
        return None
    return HTTPResponse(403, "Forbidden", Headers(Header("Connection", "close")), Bytes())


def opened(mut connection: WSConnection) raises:
    connection.send_text(connection.path + "?" + connection.query_string)


def closed(mut connection: WSConnection, code: Int, reason: String) raises:
    print("CLOSED", code, reason, flush=True)


def main() raises:
    var args = argv()
    var host = String(args[1]) if len(args) > 1 else "127.0.0.1"
    var io_backend = String(args[2]) if len(args) > 2 else "epoll"
    var router = Router()
    router.add[echo]("/")
    router.add[echo]("/echo")
    router.add[echo]("/replaced")
    router.handlers[len(router.handlers) - 1].handler = replaced
    router.add[echo]("/guard", on_open=opened, on_close=closed, check_request=check_request)
    router.add[uppercase]("/upper", subprotocols=["upper.v1"], compression=True)
    var server = Server(host, 0, router=router^, io_backend=io_backend, max_request_body_size=1048576, max_connections=64, max_pending_bytes=2097152, handshake_timeout_ms=500, idle_timeout_ms=3000, close_timeout_ms=300)
    server.bind()
    print("READY ", server.port, flush=True)
    server.serve_forever()
