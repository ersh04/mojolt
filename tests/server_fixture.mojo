from std.collections import Span, Optional
from mojolt.websockets.http import Headers, Header, HTTPRequest, HTTPResponse
from std.sys import argv
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.sync.server import RouteGroup, Router, Server, WSConnection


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


def describe_route(mut connection: WSConnection, message: Span[Byte, _]) raises:
    var room = connection.path_param("room_id").or_else("-")
    var user = connection.path_param("user_id").or_else("-")
    var tail = connection.wildcard_tail().or_else("-")
    connection.send_text(room + "|" + user + "|" + tail + "|" + connection.query_string)


def check_room(request: HTTPRequest) raises -> Optional[HTTPResponse]:
    if request.headers.get("X-Room") == "yes":
        return None
    return HTTPResponse(401, "Unauthorized", Headers(Header("Connection", "close")), Bytes())


def group_opened(mut connection: WSConnection) raises:
    connection.send_text(connection.path_param("room_id").or_else("private"))
    connection.send_text(String(connection.max_pending_bytes))


def room_opened(mut connection: WSConnection) raises:
    connection.send_text("room")


def room_closed(mut connection: WSConnection, code: Int, reason: String) raises:
    connection.query_string = "room"
    raise Error("Intentional route close hook failure")


def group_closed(mut connection: WSConnection, code: Int, reason: String) raises:
    print("GROUP CLOSED", connection.query_string, connection.path_param("room_id").or_else("-"), code, flush=True)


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
    router.add[describe_route]("/chat/{room_id}")
    router.add[echo]("/chat")
    router.add[echo]("/chat/admin")
    router.add[describe_route]("/users/{user_id}/events")
    router.add[describe_route]("/notifications/*")
    var private_group = RouteGroup(
        "/private", check_request=check_request, on_open=group_opened, on_close=group_closed,
        max_message_size=8, max_pending_bytes=512,
    )
    router.add[echo]("/", group=private_group.copy())
    router.add[echo]("/{room_id}", group=private_group^, check_request=check_room,
                     on_open=room_opened, on_close=room_closed)
    var server = Server(host, 0, router=router^, io_backend=io_backend, max_request_body_size=1048576, max_connections=64, max_pending_bytes=2097152, handshake_timeout_ms=500, idle_timeout_ms=3000, close_timeout_ms=300)
    server.bind()
    print("READY ", server.port, flush=True)
    server.serve_forever()
