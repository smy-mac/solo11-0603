"""Process ownership, complete logs and baseline protocol helpers."""
import array
import json
import os
from pathlib import Path
import resource
import shutil
import select
import signal
import socket
import subprocess
import sys
import time

from durable_rectangle_tree.__main__ import receive, send

ROOT = Path(__file__).resolve().parents[1]
ALL = [-(1 << 31), -(1 << 31), (1 << 31) - 1, (1 << 31) - 1]
PYTHON = sys.executable or shutil.which("python3", path=os.defpath + ":/usr/local/bin")


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def insert(key, rect):
    return {'op': 'insert', 'id': key, 'rect': rect}


def delete(key):
    return {'op': 'delete', 'id': key}


def oracle(objects, window):
    return sorted(key for key, box in objects.items() if
                  max(box[0], window[0]) <= min(box[2], window[2]) and
                  max(box[1], window[1]) <= min(box[3], window[3]))


def probe_transport():
    try:
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
    except PermissionError:
        return 'socketpair-test-adapter'
    return 'ipv4-loopback'


TRANSPORT = probe_transport()


class LocalStream:
    """Socketpair byte stream using descriptor I/O in restricted sandboxes."""
    def __init__(self, sock):
        self.sock = sock
        self.timeout = 10
        sock.setblocking(False)

    def settimeout(self, timeout):
        self.timeout = timeout

    def recv(self, count):
        if not select.select([self.sock], [], [], self.timeout)[0]:
            raise TimeoutError('local stream read deadline')
        return os.read(self.sock.fileno(), count)

    def sendall(self, raw):
        data = memoryview(raw)
        deadline = time.monotonic() + self.timeout
        while data:
            if not select.select([], [self.sock], [], max(0, deadline - time.monotonic()))[1]:
                raise TimeoutError('local stream write deadline')
            try:
                data = data[os.write(self.sock.fileno(), data):]
            except BlockingIOError:
                continue

    def shutdown(self, how):
        self.sock.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.sock.close()


def connect(port):
    if isinstance(port, socket.socket):
        client, server = socket.socketpair()
        try:
            port.sendmsg([b'c'], [(socket.SOL_SOCKET, socket.SCM_RIGHTS,
                                   array.array('i', [server.fileno()]))])
            return LocalStream(client)
        except BaseException:
            client.close()
            raise
        finally:
            server.close()
    return socket.create_connection(('127.0.0.1', port), timeout=10)


def rpc(sock, cmd, **fields):
    send(sock, dict(cmd=cmd, **fields))
    result = receive(sock)
    require(result.get('ok') is True, result)
    return result


class Service:
    def __init__(self, run, data, hook=None, memory_mib=None):
        self.stdout = run / 'stdout'
        self.stderr = run / 'stderr'
        self.command = [PYTHON, '-B']
        if hook or TRANSPORT != 'ipv4-loopback':
            self.command += [str(ROOT / 'tests' / 'instrumented_service.py'), hook or '-', str(run), TRANSPORT]
        else:
            self.command += ['-m', 'durable_rectangle_tree']
        self.command += ['serve', '--dir', str(data), '--port', '0']
        run.mkdir()
        preexec = None
        if memory_mib:
            limit = memory_mib << 20

            def preexec():
                resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
        self.broker = peer = None
        if TRANSPORT != 'ipv4-loopback':
            self.broker, peer = socket.socketpair(type=socket.SOCK_DGRAM)
            self.broker.settimeout(10)
            self.command += ['--broker-fd', str(peer.fileno())]
        with self.stdout.open('wb') as out, self.stderr.open('wb') as err:
            try:
                self.process = subprocess.Popen(self.command, cwd=ROOT, stdout=out, stderr=err,
                                                pass_fds=(peer.fileno(),) if peer else (),
                                                preexec_fn=preexec)
            finally:
                if peer:
                    peer.close()
        self.code = self.rss = None
        self.port = None
        self.run = run

    def wait(self, timeout):
        deadline = time.monotonic() + timeout
        while self.code is None:
            pid, status, usage = os.wait4(self.process.pid, os.WNOHANG)
            if pid:
                self.code = self.process.returncode = os.waitstatus_to_exitcode(status)
                self.rss = usage.ru_maxrss
                break
            if time.monotonic() >= deadline:
                raise TimeoutError(f'service {self.process.pid} failed to exit')
            time.sleep(0.01)
        return self.code

    def ready(self):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            with self.stdout.open() as f:
                line = f.readline()
            if line.endswith('\n'):
                record = json.loads(line)
                require(record['ready'], record)
                require(Path(record['module']).resolve().is_relative_to(ROOT), record)
                self.port = self.broker if self.broker is not None else record['port']
                self.platform = record['platform']
                return self.port
            try:
                code = self.wait(0)
            except TimeoutError:
                time.sleep(0.01)
            else:
                raise AssertionError(f'service exited before readiness: {code}')
        raise TimeoutError('service readiness deadline')

    def barrier(self):
        deadline = time.monotonic() + 10
        while not (self.run / 'arrived').exists():
            if time.monotonic() >= deadline:
                raise TimeoutError('private service barrier deadline')
            time.sleep(0.005)

    def kill(self):
        if self.code is None:
            os.kill(self.process.pid, signal.SIGKILL)
        require(self.wait(10) == -signal.SIGKILL, 'expected actual SIGKILL')

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        try:
            if self.code is None:
                os.kill(self.process.pid, signal.SIGTERM if exc_type is None else signal.SIGKILL)
                try:
                    self.wait(15)
                except TimeoutError:
                    self.kill()
                    raise
            if exc_type is None:
                require(self.code in (0, -signal.SIGKILL) or self.port is None, self.code)
        finally:
            if self.broker is not None:
                self.broker.close()
            print(json.dumps({'command': self.command, 'pid': self.process.pid, 'exit': self.code,
                              'stdout': self.stdout.read_text(), 'stderr': self.stderr.read_text()}), flush=True)
