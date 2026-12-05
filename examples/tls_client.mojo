"""Connect with certificate and hostname verification, using system or custom trust."""
from std.sys import argv
from mojolt.websockets.sync.client import Client
from mojolt.websockets.tls import TLSClientConfig


def main() raises:
    var args = argv()
    if len(args) < 2:
        raise Error("Usage: tls-client wss://hostname:port/path [ca.pem]")
    var ca = String(args[2]) if len(args) > 2 else ""
    with Client(args[1], tls=TLSClientConfig(ca_file=ca)) as connection:
        connection.send_text("Hello over TLS")
        print(connection.recv_text())
