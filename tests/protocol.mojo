"""Regression cases for protocol state independent of network scheduling."""
from std.collections import Optional, Span
from std.memory import Pointer
from std.sys import argv
from std.testing import assert_equal, assert_true, assert_false
from mojolt.websockets.aliases import Bytes
from mojolt.websockets.frames import Frame, Close, OpCode
from mojolt.websockets.http import HTTPRequest, Headers, Header, HTTPResponse, has_token, encode
from mojolt.websockets.net import join_host_port, parse_address, split_host_port
from mojolt.websockets.protocol import OPEN, CLOSING, CLOSED, CONNECTING
from mojolt.websockets.protocol.base import receive_data, receive_eof, send_text, send_binary, send_continuation, send_close
from mojolt.websockets.protocol.messages import MessageStream
from mojolt.websockets.treading.budget import QueueBudget, Reservation
from mojolt.websockets.protocol.client import ClientProtocol
from mojolt.websockets.protocol.server import ServerProtocol
from mojolt.websockets.streams import StreamReader
from mojolt.websockets.sync.server import WSConnection, Router
from mojolt.websockets.transport import Transport
from mojolt.websockets.utils.bytes import str_to_bytes, bytes_to_str, b64decode
from mojolt.websockets.utils.uri import URI
from mojolt.websockets.utils.utf8 import UTF8Validator


def open_server(size: Int = 1024) -> ServerProtocol:
    var protocol = ServerProtocol(max_size=size)
    protocol.set_state(OPEN)
    return protocol^


def deliver(mut protocol: ServerProtocol, opcode: Int, data: Bytes, fin: Bool = True) raises:
    receive_data(protocol, Frame(opcode, data, fin).serialize(mask=True))


def test_fragmented_utf8_state() raises:
    var protocol = open_server()
    var a: Bytes = [240]
    var b: Bytes = [159, 140, 141]
    deliver(protocol, 1, a, False)
    deliver(protocol, 9, str_to_bytes("ping"))
    deliver(protocol, 0, b)
    assert_false(Bool(protocol.get_parser_exc()))
    assert_false(Bool(protocol.get_curr_size()))
    assert_equal(protocol.incoming_utf8.remaining, 0)


def test_invalid_utf8_close_code() raises:
    var protocol = open_server()
    var invalid: Bytes = [255]
    deliver(protocol, 1, invalid)
    assert_true(Bool(protocol.get_parser_exc()))
    assert_equal(protocol.get_close_sent().value().code, UInt16(1007))


def test_fragmented_limit_close_code() raises:
    var protocol = open_server(3)
    deliver(protocol, 2, str_to_bytes("abc"), False)
    deliver(protocol, 0, str_to_bytes("d"))
    assert_equal(protocol.get_close_sent().value().code, UInt16(1009))


def test_ping_at_message_limit() raises:
    var protocol = open_server(1)
    deliver(protocol, 2, str_to_bytes("a"), False)
    deliver(protocol, 9, str_to_bytes("longer ping"))
    deliver(protocol, 0, Bytes())
    assert_false(Bool(protocol.get_parser_exc()))


def test_copy_retains_partial_input_events_and_output() raises:
    var original = open_server()
    deliver(original, 2, str_to_bytes("event"))
    send_text(original, str_to_bytes("pending"))
    var wire = Frame(2, str_to_bytes("partial")).serialize(mask=True)
    receive_data(original, Bytes(wire[:3]))
    var clone = original.copy()
    assert_equal(clone.reader.buffer, original.reader.buffer)
    assert_equal(clone.reader.offset, original.reader.offset)
    assert_equal(clone.writes, original.writes)
    assert_equal(len(clone.events), len(original.events))
    receive_data(clone, Bytes(wire[3:]))
    assert_equal(len(clone.events), 2)
    assert_equal(len(original.events), 1)


def test_client_copy_retains_input_and_output() raises:
    var original = ClientProtocol(URI.parse("ws://localhost/"))
    original.send_request(original.connect())
    original.reader.feed_data(str_to_bytes("partial HTTP"))
    var clone = original.copy()
    assert_equal(clone.reader.buffer, original.reader.buffer)
    assert_equal(clone.writes, original.writes)
    assert_equal(clone.key, original.key)


def test_outgoing_fragmentation_state() raises:
    var protocol = open_server()
    send_text(protocol, str_to_bytes("a"), fin=False)
    var failed = False
    try:
        send_binary(protocol, str_to_bytes("wrong"))
    except:
        failed = True
    assert_true(failed)
    send_continuation(protocol, str_to_bytes("b"), fin=True)
    assert_false(protocol.expect_continuation_frame())


def test_failed_outgoing_utf8_does_not_corrupt_state() raises:
    var protocol = open_server()
    var invalid: Bytes = [255]
    var failed = False
    try:
        send_text(protocol, invalid, fin=False)
    except:
        failed = True
    assert_true(failed)
    assert_false(protocol.expect_continuation_frame())
    assert_equal(len(protocol.writes), 0)
    send_text(protocol, str_to_bytes("valid"))


def test_frame_limit_is_configurable() raises:
    var reader = StreamReader()
    var header: Bytes = [130, 127, 0, 0, 0, 0, 0, 160, 0, 1]
    reader.feed_data(header)
    var partial = Frame.parse(Pointer(to=reader), mask=False, max_size=20*1024*1024)
    assert_false(Bool(partial))
    assert_equal(reader.offset, 0)


def test_nonminimal_extended_length() raises:
    var protocol = open_server()
    var header: Bytes = [130, 255, 0, 0, 0, 0, 0, 0, 0, 126]
    receive_data(protocol, header)
    assert_equal(protocol.get_close_sent().value().code, UInt16(1002))


def test_close_code_cannot_wrap() raises:
    var protocol = open_server()
    var failed = False
    try:
        send_close(protocol, 66536)
    except:
        failed = True
    assert_true(failed)
    assert_equal(protocol.get_state(), OPEN)
    assert_equal(len(protocol.writes), 0)


def test_eof_before_handshake_closes_state() raises:
    var protocol = ServerProtocol()
    receive_eof(protocol)
    assert_equal(protocol.get_state(), CLOSED)
    assert_true(Bool(protocol.get_handshake_exc()))


def test_server_does_not_parse_handshake_twice() raises:
    var server = ServerProtocol()
    var client = ClientProtocol(URI.parse("ws://localhost/"))
    client.send_request(client.connect())
    receive_data(server, client.data_to_send())
    receive_data(server, Bytes())
    assert_equal(len(server.events), 1)


def test_http_tokens() raises:
    assert_true(has_token("keep-alive, UpGrAdE", "upgrade"))
    assert_false(has_token("notupgrade", "upgrade"))


def test_base64_rejects_excess_padding() raises:
    for encoded in ["AAAA====", "====", "A===", "AA=A", "AAA=====", "AAAB==AA"]:
        var failed = False
        try:
            _ = b64decode(encoded)
        except:
            failed = True
        assert_true(failed)


def test_uri_query_and_ipv6() raises:
    var uri = URI.parse("ws://example.com?token=abc")
    assert_equal(uri.get_hostname(), "example.com")
    assert_equal(uri.get_path(), "/?token=abc")
    uri = URI.parse("ws://user:pass@[::1]:8080/path")
    assert_equal(uri.get_hostname(), "::1")
    assert_equal(uri.get_port(), 8080)
    assert_equal(uri.get_user_info().value()[1], "pass")


def test_uri_rejects_invalid_authority() raises:
    for uri in ["ws://", "ws://localhost:", "ws://localhost:-1", "ws://localhost:65536", "ws://::1/", "ws://[::1]oops/", "ws://localhost/#fragment", "ws://a\r\nb"]:
        var failed = False
        try:
            _ = URI.parse(uri)
        except:
            failed = True
        assert_true(failed)


def test_host_port_with_and_without_brackets() raises:
    for host in ["example.com", "::1"]:
        var address = join_host_port(host, "8080")
        assert_equal(address, "[::1]:8080" if host == "::1" else "example.com:8080")
        var parts = split_host_port(address)
        assert_equal(parts.host, host)
        assert_equal(parts.port, "8080")
        var parsed = parse_address(address)
        assert_equal(parsed[0], host)
        assert_equal(parsed[1], UInt16(8080))


def test_http_body_views() raises:
    var uri = URI.parse("ws://localhost/")
    for text in ["", "café"]:
        var body = str_to_bytes(text)
        var request = HTTPRequest(uri, body=body)
        var response = HTTPResponse(200, "OK", Headers(), body[:])
        assert_equal(String(request.get_body()), text)
        assert_equal(String(response.get_body()), text)


def test_http_header_injection_rejected() raises:
    var uri = URI.parse("ws://localhost/")
    var headers = Headers(Header("X", "value\r\nInjected: yes"))
    var request = HTTPRequest(uri, headers=headers)
    var failed = False
    try:
        _ = encode(request^)
    except:
        failed = True
    assert_true(failed)


def test_invalid_response_negotiation() raises:
    var client = ClientProtocol(URI.parse("ws://localhost/"))
    var headers = Headers(Header("Connection", "Upgrade"), Header("Upgrade", "websocket"), Header("Sec-WebSocket-Accept", "bad"))
    var response = HTTPResponse(101, "Switching Protocols", headers, Bytes())
    var failed = False
    try:
        client.process_response(response)
    except:
        failed = True
    assert_true(failed)
    assert_equal(client.get_state(), CONNECTING)


def test_utf8_rejects_overlong_surrogate_and_out_of_range() raises:
    var payloads: List[Bytes] = [[192,128], [237,160,128], [244,144,128,128]]
    for wire in payloads:
        var validator = UTF8Validator()
        var failed = False
        try:
            validator.feed(wire, True)
        except:
            failed = True
        assert_true(failed)


def test_eof_is_idempotent() raises:
    var protocol = open_server()
    receive_eof(protocol)
    var first = String(protocol.get_parser_exc().value())
    receive_eof(protocol)
    assert_equal(String(protocol.get_parser_exc().value()), first)
    assert_equal(protocol.get_state(), CLOSED)


def test_outgoing_message_limit() raises:
    var protocol = open_server(3)
    send_binary(protocol, str_to_bytes("abc"), fin=False)
    var failed = False
    try:
        send_continuation(protocol, str_to_bytes("d"), fin=True)
    except:
        failed = True
    assert_true(failed)
    assert_true(protocol.expect_continuation_frame())


def test_integer_pack_rejects_overflow() raises:
    from mojolt.websockets.utils.bytes import pack
    for value in [-1, 256, 1000]:
        var failed = False
        try:
            _ = pack["!B"](value)
        except:
            failed = True
        assert_true(failed)


def test_percent_encoded_credentials() raises:
    var uri = URI.parse("ws://user%40name:p%3Ass@localhost/")
    assert_equal(uri.get_user_info().value()[0], "user@name")
    assert_equal(uri.get_user_info().value()[1], "p:ss")


def test_nonminimal_length_precedes_size_policy() raises:
    var protocol = open_server(1)
    var wire: Bytes = [130,254,0,2]
    receive_data(protocol, wire)
    assert_equal(protocol.get_close_sent().value().code, UInt16(1002))


def test_http_chunk_terminator_inside_payload() raises:
    from mojolt.websockets.http import parse_chunked_body
    var data = str_to_bytes("a\r\nX\r\n0\r\n\r\nYZ\r\n0\r\nX-Test: yes\r\n\r\n")
    var body = parse_chunked_body(data[:])
    assert_true(Bool(body))
    assert_equal(bytes_to_str(body.value()), "X\r\n0\r\n\r\nYZ")
    for i in range(len(data)):
        var partial = parse_chunked_body(data[:i])
        assert_false(Bool(partial))


def test_http_chunk_rejects_invalid_size_and_delimiter() raises:
    from mojolt.websockets.http import parse_chunked_body
    for encoded in ["z\r\nx\r\n0\r\n\r\n", "1\r\nxXX", "1000000000000000000000\r\n"]:
        var data = str_to_bytes(encoded)
        var failed = False
        try:
            _ = parse_chunked_body(data[:])
        except:
            failed = True
        assert_true(failed)

def test_utf8_ascii_blocks_respect_multibyte_boundaries() raises:
    for prefix in range(32):
        var data = str_to_bytes("a" * prefix + "Я🌍" + "z" * 40)
        for split in range(len(data) + 1):
            var validator = UTF8Validator()
            validator.feed(Bytes(data[:split]), False)
            validator.feed(Bytes(data[split:]), True)
            assert_equal(validator.remaining, 0)
        for value in [255, 194]:
            var invalid = str_to_bytes("a" * prefix)
            invalid.append(Byte(value))
            invalid.extend(str_to_bytes("z" * 40)[:])
            var validator = UTF8Validator()
            var failed = False
            try:
                validator.feed(invalid, True)
            except:
                failed = True
            assert_true(failed)


def test_receive_retains_partial_frame_after_complete_frames() raises:
    var protocol = open_server()
    var first = Frame(2, str_to_bytes("first")).serialize(mask=True)
    var second = Frame(2, str_to_bytes("second")).serialize(mask=True)
    for split in range(1, len(second)):
        var combined = first.copy()
        combined.extend(second[:split])
        receive_data(protocol, combined)
        var events = protocol.events_received()
        assert_equal(len(events), 1)
        assert_equal(bytes_to_str(events[0][Frame].data), "first")
        assert_equal(protocol.reader.offset, 0)
        assert_equal(protocol.reader.buffer, Bytes(second[:split]))
        receive_data(protocol, Bytes(second[split:]))
        events = protocol.events_received()
        assert_equal(len(events), 1)
        assert_equal(bytes_to_str(events[0][Frame].data), "second")
        assert_equal(len(protocol.reader.buffer), 0)
        assert_equal(protocol.reader.offset, 0)
        assert_false(Bool(protocol.get_parser_exc()))


def test_write_buffers_preserve_borrowed_input() raises:
    var server = open_server()
    var client = ClientProtocol(URI.parse("ws://localhost/"))
    var data = str_to_bytes("first")
    server.write_data(data)
    client.write_data(data)
    data[0] = Byte(88)
    server.write_data(str_to_bytes("second"))
    client.write_data(str_to_bytes("second"))
    assert_equal(bytes_to_str(server.data_to_send()), "firstsecond")
    assert_equal(bytes_to_str(client.data_to_send()), "firstsecond")
    assert_equal(len(server.data_to_send()), 0)
    assert_equal(len(client.data_to_send()), 0)


def test_collect_preserves_partial_output_and_eof() raises:
    var connection = WSConnection(Transport(), open_server(), max_pending_bytes=256)
    connection.protocol.write_data(str_to_bytes("abcdef"))
    connection.collect()
    connection.outgoing_offset += 2
    connection.collect()
    assert_equal(connection.pending(), 4)
    connection.protocol.write_data(str_to_bytes("gh"))
    connection.collect()
    assert_equal(bytes_to_str(Bytes(connection.outgoing[connection.outgoing_offset:])), "cdefgh")
    connection.outgoing_offset += 4
    connection.protocol.write_data(str_to_bytes("ijk"))
    connection.collect()
    assert_equal(bytes_to_str(Bytes(connection.outgoing[connection.outgoing_offset:])), "ghijk")
    connection.outgoing_offset = len(connection.outgoing)
    connection.protocol.write_data(str_to_bytes("last"))
    connection.collect()
    assert_equal(bytes_to_str(Bytes(connection.outgoing[connection.outgoing_offset:])), "last")
    connection.protocol.set_eof_sent(True)
    connection.collect()
    assert_true(connection.close_after_write)
    assert_equal(connection.pending(), 4)


def test_collect_limit_counts_only_unsent_bytes() raises:
    var connection = WSConnection(Transport(), open_server(), max_pending_bytes=256)
    connection.protocol.write_data(Bytes(length=256, fill=17))
    connection.collect()
    connection.outgoing_offset = 200
    connection.protocol.write_data(Bytes(length=200, fill=42))
    connection.collect()
    assert_equal(connection.pending(), 256)
    var pending = Bytes(connection.outgoing[connection.outgoing_offset:])
    assert_equal(Bytes(pending[:56]), Bytes(length=56, fill=17))
    assert_equal(Bytes(pending[56:]), Bytes(length=200, fill=42))
    connection.protocol.write_data(Bytes(length=1, fill=99))
    var failed = False
    try:
        connection.collect()
    except:
        failed = True
    assert_true(failed)
    assert_equal(Bytes(connection.outgoing[connection.outgoing_offset:]), pending)


def test_ordered_stream_preserves_reply_before_close() raises:
    var protocol = open_server()
    var messages = MessageStream()
    var wire = Frame(1, str_to_bytes("hello")).serialize(mask=True)
    wire.extend(Frame(8, Bytes()).serialize(mask=True)[:])
    MessageStream.feed(protocol, wire)
    var first = messages.pull(protocol)
    assert_equal(first.value().opcode, 1)
    assert_equal(protocol.state, OPEN)
    send_text(protocol, first.value().data)
    assert_equal(messages.pull(protocol).value().opcode, 8)
    assert_equal(protocol.state, CLOSING)
    var expected = Frame(1, str_to_bytes("hello")).serialize(mask=False)
    expected.extend(Frame(8, Bytes()).serialize(mask=False)[:])
    assert_equal(protocol.data_to_send(), expected)
    assert_equal(len(protocol.events), 0)


def test_close_reservation_and_shared_output_limit() raises:
    var budget = QueueBudget(383)
    var a = WSConnection(Transport(), open_server(), max_pending_bytes=256, budget=budget)
    var b = WSConnection(Transport(), open_server(), max_pending_bytes=256, budget=budget)
    a.send_binary(Bytes(length=252, fill=42))
    assert_equal(a.pending(), 256)
    assert_equal(budget.used(), 383)
    var rejected = False
    try:
        b.send_text("full")
    except:
        rejected = True
    assert_true(rejected)
    a.close(1000, "x" * 123)
    assert_equal(a.pending(), 383)
    assert_equal(a.outgoing[256], 136)


def test_queue_segments_and_pressure_thresholds() raises:
    var budget = QueueBudget(32800 + 127)
    var connection = WSConnection(Transport(), open_server(32768), max_pending_bytes=40000, budget=budget)
    var payload = Bytes(length=16396, fill=17)
    connection.send_binary(payload[:])
    connection._check_pressure()
    assert_false(connection._paused)
    connection.send_binary(payload)
    connection._check_pressure()
    assert_true(connection._paused)
    assert_equal(connection.pending(), 32800)
    assert_equal(budget.used(), 32927)
    assert_equal(len(connection._front), 16400)
    connection._front_offset = 10000
    connection._check_pressure()
    assert_true(connection._paused)
    connection._front_offset = 16400
    connection.outgoing_offset = 1400
    connection._check_pressure()
    assert_false(connection._paused)
    connection.close(1000, "x" * 123)
    assert_equal(connection.pending(), 15127)
    assert_true(budget.used() <= budget.limit)


def test_direct_send_respects_protocol_state() raises:
    var connection = WSConnection(Transport(), open_server(4))
    send_text(connection.protocol, str_to_bytes("a"), fin=False)
    var rejected = False
    try:
        connection.send_binary(Bytes())
    except:
        rejected = True
    assert_true(rejected)
    send_continuation(connection.protocol, str_to_bytes("b"), True)
    connection.send_text("done")
    var expected = Frame(1, str_to_bytes("a"), fin=False).serialize(mask=False)
    expected.extend(Frame(0, str_to_bytes("b")).serialize(mask=False)[:])
    expected.extend(Frame(1, str_to_bytes("done")).serialize(mask=False)[:])
    assert_equal(connection.outgoing, expected)
    rejected = False
    try:
        connection.send_text("oversize")
    except:
        rejected = True
    assert_true(rejected)
    assert_equal(connection.outgoing, expected)


def test_generic_stream_frame_adapter() raises:
    var payload = Bytes(length=126, fill=83)
    var wire = Frame(2, payload).serialize(mask=True)
    var reader = StreamReader()
    reader.feed_span(wire[:3])
    assert_false(Bool(Frame.parse[StreamReader](Pointer(to=reader), mask=True)))
    assert_equal(reader.position(), 0)
    reader.feed_span(wire[3:])
    var parsed = Frame.parse[StreamReader](Pointer(to=reader), mask=True)
    assert_equal(parsed.value().data, payload)
    assert_equal(reader.position(), len(wire))


def test_queue_reservation_transfer() raises:
    var budget = QueueBudget(64)
    var output = Reservation(budget)
    var pending = Reservation(budget)
    assert_true(output.resize(40))
    assert_true(pending.resize(24))
    output.absorb(pending)
    assert_equal(output.size, 64)
    assert_equal(pending.size, 0)
    assert_equal(budget.used(), 64)
    assert_true(output.resize(0))
    assert_equal(budget.used(), 0)
    var foreign = Reservation(QueueBudget(64))
    var rejected = False
    try:
        output.absorb(foreign)
    except:
        rejected = True
    assert_true(rejected)


comptime TestCase = def() raises thin -> None

def borrowed_route_handler(mut connection: WSConnection, data: Span[Byte, _]) raises:
    connection.messages.opcode = OpCode.OP_BINARY


def owned_route_handler(mut connection: WSConnection, data: Bytes) raises:
    connection.messages.opcode = OpCode.OP_TEXT


def test_route_adapter_tracks_public_handler_replacement() raises:
    var router = Router()
    router.add[borrowed_route_handler]("/echo")
    assert_true(Bool(router.handlers[0]._borrowed()))
    var copied = router.copy()
    router.handlers[0].handler = owned_route_handler
    assert_false(Bool(router.handlers[0]._borrowed()))
    assert_true(Bool(copied.handlers[0]._borrowed()))


def test_route_template_precedence_and_copy() raises:
    var router = Router()
    router.add[borrowed_route_handler]("/*")
    router.add[borrowed_route_handler]("/chat/*")
    router.add[borrowed_route_handler]("/chat/{room_id}")
    router.add[borrowed_route_handler]("/chat")
    router.add[borrowed_route_handler]("/chat/admin")
    router.add[borrowed_route_handler]("/users/{user_id}/events")
    router.add[borrowed_route_handler]("/users/admin/{event}")
    router.add[borrowed_route_handler]("/file*.txt")
    var copied = router.copy()
    for test in [
        ("/", 0), ("/Chat", 0), ("/chat", 3), ("/chat/", 1),
        ("/chat/admin", 4), ("/chat/room", 2), ("/chat/room/topic", 1),
        ("/users/12/events", 5), ("/users/admin/events", 6),
        ("/users//events", 0), ("/file*.txt", 7), ("no/leading/slash", -1),
    ]:
        assert_equal(copied.resolve(test[0]), test[1])


def test_invalid_route_templates_leave_router_unchanged() raises:
    var router = Router()
    router.add[borrowed_route_handler]("/chat/{room_id}")
    for path in [
        "/chat/{another}", "/chat/{}", "/chat/{2id}", "/chat/{id",
        "/{id}/{id}", "/chat/*/topic", "/chat/*?sort=1",
    ]:
        var rejected = False
        try:
            router.add[borrowed_route_handler](path)
        except:
            rejected = True
        assert_true(rejected)
        assert_equal(len(router.handlers), 1)
    assert_equal(router.resolve("/chat/a"), 0)
    assert_equal(router.resolve("/chat/"), -1)


def main() raises:
    var cases: List[Tuple[String, TestCase]] = [
        ("test_queue_reservation_transfer", test_queue_reservation_transfer),
        ("test_generic_stream_frame_adapter", test_generic_stream_frame_adapter),
        ("test_direct_send_respects_protocol_state", test_direct_send_respects_protocol_state),
        ("test_queue_segments_and_pressure_thresholds", test_queue_segments_and_pressure_thresholds),
        ("test_utf8_ascii_blocks_respect_multibyte_boundaries", test_utf8_ascii_blocks_respect_multibyte_boundaries),
        ("test_receive_retains_partial_frame_after_complete_frames", test_receive_retains_partial_frame_after_complete_frames),
        ("test_write_buffers_preserve_borrowed_input", test_write_buffers_preserve_borrowed_input),
        ("test_ordered_stream_preserves_reply_before_close", test_ordered_stream_preserves_reply_before_close),
        ("test_close_reservation_and_shared_output_limit", test_close_reservation_and_shared_output_limit),
        ("test_collect_preserves_partial_output_and_eof", test_collect_preserves_partial_output_and_eof),
        ("test_collect_limit_counts_only_unsent_bytes", test_collect_limit_counts_only_unsent_bytes),
        ("test_fragmented_utf8_state", test_fragmented_utf8_state),
        ("test_invalid_utf8_close_code", test_invalid_utf8_close_code),
        ("test_fragmented_limit_close_code", test_fragmented_limit_close_code),
        ("test_ping_at_message_limit", test_ping_at_message_limit),
        ("test_copy_retains_partial_input_events_and_output", test_copy_retains_partial_input_events_and_output),
        ("test_client_copy_retains_input_and_output", test_client_copy_retains_input_and_output),
        ("test_outgoing_fragmentation_state", test_outgoing_fragmentation_state),
        ("test_failed_outgoing_utf8_does_not_corrupt_state", test_failed_outgoing_utf8_does_not_corrupt_state),
        ("test_frame_limit_is_configurable", test_frame_limit_is_configurable),
        ("test_nonminimal_extended_length", test_nonminimal_extended_length),
        ("test_close_code_cannot_wrap", test_close_code_cannot_wrap),
        ("test_eof_before_handshake_closes_state", test_eof_before_handshake_closes_state),
        ("test_server_does_not_parse_handshake_twice", test_server_does_not_parse_handshake_twice),
        ("test_http_tokens", test_http_tokens),
        ("test_base64_rejects_excess_padding", test_base64_rejects_excess_padding),
        ("test_uri_query_and_ipv6", test_uri_query_and_ipv6),
        ("test_uri_rejects_invalid_authority", test_uri_rejects_invalid_authority),
        ("test_host_port_with_and_without_brackets", test_host_port_with_and_without_brackets),
        ("test_http_body_views", test_http_body_views),
        ("test_http_header_injection_rejected", test_http_header_injection_rejected),
        ("test_invalid_response_negotiation", test_invalid_response_negotiation),
        ("test_utf8_rejects_overlong_surrogate_and_out_of_range", test_utf8_rejects_overlong_surrogate_and_out_of_range),
        ("test_eof_is_idempotent", test_eof_is_idempotent),
        ("test_outgoing_message_limit", test_outgoing_message_limit),
        ("test_integer_pack_rejects_overflow", test_integer_pack_rejects_overflow),
        ("test_percent_encoded_credentials", test_percent_encoded_credentials),
        ("test_route_adapter_tracks_public_handler_replacement", test_route_adapter_tracks_public_handler_replacement),
        ("test_route_template_precedence_and_copy", test_route_template_precedence_and_copy),
        ("test_invalid_route_templates_leave_router_unchanged", test_invalid_route_templates_leave_router_unchanged),
        ("test_nonminimal_length_precedes_size_policy", test_nonminimal_length_precedes_size_policy),
        ("test_http_chunk_terminator_inside_payload", test_http_chunk_terminator_inside_payload),
        ("test_http_chunk_rejects_invalid_size_and_delimiter", test_http_chunk_rejects_invalid_size_and_delimiter),
    ]
    var args = argv()
    var selected = args[1] if len(args) > 1 else String("all")
    for test_case in cases:
        if selected == "all" or selected == test_case[0]:
            test_case[1]()
            print("ok", test_case[0])
