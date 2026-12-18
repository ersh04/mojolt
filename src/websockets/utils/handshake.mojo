"""Compute the RFC 6455 accept proof from the client key and fixed GUID.

Base64 wraps the raw 20-byte SHA-1 digest. Interpreting that digest as text
would change arbitrary bytes and break the handshake. The proof validates
the protocol exchange; it does not authenticate a user or encrypt traffic.
"""

# This code is taken from a publicly available repository distributed under the terms of the MIT license:
# https://github.com/msaelices/mojo-websockets/blob/main/LICENSE
from std.base64 import b64encode
from mojolt.websockets.aliases import MAGIC_CONSTANT
from mojolt.websockets.utils.sha1 import sha1_digest_string


struct Handshake:
    """Wire values for the RFC 6455 opening handshake."""
    comptime METHOD = "GET"
    comptime VERSION = "13"
    comptime KEY_BYTES = 16
    comptime PROTOCOL = "websocket"
    comptime CONNECTION = "Connection"
    comptime UPGRADE = "Upgrade"
    comptime ORIGIN = "Origin"
    comptime KEY = "Sec-WebSocket-Key"
    comptime ACCEPT = "Sec-WebSocket-Accept"
    comptime VERSION_HEADER = "Sec-WebSocket-Version"
    comptime SUBPROTOCOL = "Sec-WebSocket-Protocol"
    comptime EXTENSIONS = "Sec-WebSocket-Extensions"
    comptime DATE = "Date"
    comptime CLOSE = "close"
    comptime CONTENT_LENGTH = "Content-Length"
    comptime CONTENT_TYPE = "Content-type"
    comptime REJECTION_TYPE = "text/plain; charset=utf-8"


def ws_accept_key(key: String) raises -> String:
    # Pass the binary SHA-1 digest to base64 without converting it to UTF-8
    var digest = sha1_digest_string(key + MAGIC_CONSTANT)
    return b64encode(digest[:])
