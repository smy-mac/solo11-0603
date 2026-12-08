"""Test-only launcher. The production CLI has no fault controls."""
from pathlib import Path
import sys
import array
import json
import socket
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import durable_rectangle_tree
from durable_rectangle_tree.__main__ import _serve, error, main

hook, directory, transport = sys.argv[1:4]
del sys.argv[1:4]
control = Path(directory)


def barrier(name):
    if name != hook or not (control / 'armed').exists():
        return
    try:
        (control / 'armed').unlink()
    except FileNotFoundError:
        return
    (control / 'arrived').touch()
    deadline = time.monotonic() + 25
    while not (control / 'release').exists():
        if time.monotonic() >= deadline:
            raise RuntimeError('test barrier was not released')
        time.sleep(0.005)


durable_rectangle_tree._barrier = barrier
if transport == 'ipv4-loopback':
    sys.exit(main())

# Anonymous socketpairs exercise the production connection handler on
# hosts that prohibit binding listeners. Only tests can supply this adapter.
from tools._harness import LocalStream


class SocketPairListener:
    family = socket.AF_UNIX

    def __init__(self, broker):
        self.broker = broker

    def listen(self, backlog):
        pass

    def settimeout(self, timeout):
        self.broker.settimeout(timeout)

    def getsockname(self):
        return 'anonymous socketpair'

    def accept(self):
        fds = array.array('i')
        _, control, _, _ = self.broker.recvmsg(1, socket.CMSG_SPACE(fds.itemsize))
        for level, kind, data in control:
            if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                fds.frombytes(data)
                return LocalStream(socket.socket(socket.AF_UNIX, socket.SOCK_STREAM, 0, fileno=fds[0])), None
        raise RuntimeError('test broker did not pass a socket')


try:
    fd = int(sys.argv[sys.argv.index('--broker-fd') + 1])
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM, 0, fileno=fd) as broker:
        _serve(sys.argv[sys.argv.index('--dir') + 1], SocketPairListener(broker))
except (durable_rectangle_tree.IndexErrorBase, OSError) as exc:
    print(json.dumps(error(exc)), file=sys.stderr, flush=True)
    sys.exit(1)
