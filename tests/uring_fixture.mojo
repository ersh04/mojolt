"""Проверить выбор реактора и его поведение при недоступном io_uring."""
from std.sys import argv
from mojolt.websockets.transport import Poller, io_uring_available


def main() raises:
    var args = argv()
    if len(args) == 1 or String(args[1]) == "probe":
        print(1 if io_uring_available() else 0)
        return
    var poller = Poller(String(args[1]), max_connections=64, io_uring_entries=8)
    print("io_uring" if poller.using_io_uring() else "epoll")
