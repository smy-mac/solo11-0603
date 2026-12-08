"""Length-prefixed JSON transport on IPv4 loopback."""
import argparse
import json
import os
import signal
import socket
import struct
import sys
import threading
import time

from . import Index, IndexErrorBase

LIMIT = 256 * 1024
HEADER = struct.Struct('!I')


def _receive(sock, count, deadline):
    data = bytearray()
    while len(data) < count:
        sock.settimeout(max(0.001, deadline - time.monotonic()))
        if time.monotonic() >= deadline:
            raise TimeoutError('frame deadline exceeded')
        part = sock.recv(count - len(data))
        if not part:
            if not data:
                raise EOFError
            raise IndexErrorBase('incomplete frame')
        data.extend(part)
    return data


def parse(raw):
    def unique(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError('duplicate JSON field')
        return result

    def invalid(value):
        raise ValueError(f'invalid JSON constant {value}')

    try:
        return json.loads(raw, object_pairs_hook=unique, parse_constant=invalid)
    except (ValueError, RecursionError) as exc:
        raise IndexErrorBase('invalid JSON') from exc


def receive(sock):
    deadline = time.monotonic() + 10
    size, = HEADER.unpack(_receive(sock, HEADER.size, deadline))
    if not 0 < size <= LIMIT:
        raise IndexErrorBase('invalid frame size')
    return parse(_receive(sock, size, deadline))


def send(sock, data):
    encoded = json.dumps(data, separators=(',', ':'), allow_nan=False).encode()
    if len(encoded) > LIMIT:
        raise IndexErrorBase('frame too large', 'capacity')
    sock.settimeout(10)
    sock.sendall(HEADER.pack(len(encoded)) + encoded)


def dispatch(index, views, request):
    if type(request) is not dict:
        raise IndexErrorBase('request must be an object')
    method = request.get('cmd')
    if method in ('status', 'compact', 'open_view') and request.keys() == {'cmd'}:
        if method == 'open_view':
            for token, expires in list(views.items()):
                if time.monotonic() >= expires:
                    del views[token]
            expires = time.monotonic() + 60
            result = index.open_view()
            views[result['view']] = expires
            return result
        return index.status() if method == 'status' else index.compact()
    if method == 'apply' and request.keys() == {'cmd', 'expected_version', 'operations'}:
        return index.apply(request['expected_version'], request['operations'])
    if method in ('undo_batch', 'undo'):
        allowed = {'cmd', 'expected_version', 'target_version', 'target', 'version'}
        if request.keys() - allowed or 'expected_version' not in request:
            raise IndexErrorBase('invalid undo request fields')
        target = request.get('target_version')
        if target is None:
            target = request.get('target', request.get('version'))
        if target is None:
            raise IndexErrorBase('undo request requires target_version')
        return index.undo_batch(request['expected_version'], target)
    if method == 'undo_window' and request.keys() == {'cmd'}:
        return index.undo_window()
    fields = {'cmd', 'view', 'window'} if method == 'intersect' else {'cmd', 'view'}
    if method in ('intersect', 'close_view') and request.keys() == fields:
        token = request['view']
        if type(token) is not str or token not in views:
            raise IndexErrorBase('unknown or expired connection view', 'expired')
        if method == 'intersect':
            return index.intersect(token, request['window'])
        del views[token]
        index.close_view(token)
        return {}
    raise IndexErrorBase('unknown command or invalid fields')


def error(exc):
    code = getattr(exc, 'code', 'timeout' if isinstance(exc, TimeoutError) else 'io')
    result = {'ok': False, 'error': code, 'message': str(exc)}
    reason = getattr(exc, 'reason', None)
    if reason:
        result['reason'] = reason
    blocked_by = getattr(exc, 'blocked_by', None)
    if blocked_by:
        result['blocked_by'] = list(blocked_by)
    return result


def serve(directory, port):
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', port))
        _serve(directory, listener)


def _serve(directory, listener):
    stopped = threading.Event()
    connections = {}
    lock = threading.Lock()

    def handle(index, sock):
        views = {}
        try:
            with sock:
                while not stopped.is_set():
                    try:
                        request = receive(sock)
                    except (IndexErrorBase, TimeoutError) as exc:
                        send(sock, error(exc))
                        break
                    try:
                        send(sock, {'ok': True, **dispatch(index, views, request)})
                    except (IndexErrorBase, OSError) as exc:
                        send(sock, error(exc))
        except (EOFError, OSError):
            pass
        finally:
            for token in views:
                try:
                    index.close_view(token)
                except IndexErrorBase:
                    pass
            with lock:
                connections.pop(sock)

    with Index(directory) as index:
        listener.listen(8)
        listener.settimeout(0.2)
        signal.signal(signal.SIGTERM, lambda *_: stopped.set())
        signal.signal(signal.SIGINT, lambda *_: stopped.set())
        print(json.dumps({'ready': True, 'port': listener.getsockname()[1] if listener.family == socket.AF_INET
                          else listener.getsockname(),
                          'platform': sys.platform, 'module': __file__}), flush=True)
        try:
            while not stopped.is_set():
                with index._state:
                    if index._failed:
                        raise IndexErrorBase('commit outcome requires recovery', 'unavailable')
                try:
                    sock, _ = listener.accept()
                except TimeoutError:
                    continue
                with lock:
                    if len(connections) < 8:
                        worker = threading.Thread(target=handle, args=(index, sock), daemon=True)
                        connections[sock] = worker
                        worker.start()
                        continue
                with sock:
                    try:
                        send(sock, error(IndexErrorBase('connection limit reached', 'busy')))
                    except OSError:
                        pass
        finally:
            stopped.set()
            with lock:
                active = list(connections.items())
            for sock, _ in active:
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
            deadline = time.monotonic() + 12
            for _, worker in active:
                worker.join(max(0, deadline - time.monotonic()))
            if any(worker.is_alive() for _, worker in active):
                print('service shutdown deadline exceeded', file=sys.stderr, flush=True)
                os._exit(1)


def client(port):
    with socket.create_connection(('127.0.0.1', port), timeout=10) as sock:
        while line := sys.stdin.buffer.readline(LIMIT + 2):
            if len(line.rstrip(b'\r\n')) > LIMIT or len(line) == LIMIT + 2 and not line.endswith(b'\n'):
                raise IndexErrorBase('stdin line exceeds frame limit', 'capacity')
            send(sock, parse(line))
            print(json.dumps(receive(sock)), flush=True)


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest='command', required=True)
    server = sub.add_parser('serve')
    server.add_argument('--dir', required=True)
    server.add_argument('--port', type=int, default=0)
    sub.add_parser('client').add_argument('--port', type=int, required=True)
    args = parser.parse_args()
    if not 0 <= args.port <= 65535:
        parser.error('port outside TCP range')
    try:
        if args.command == 'serve':
            serve(args.dir, args.port)
        else:
            client(args.port)
    except (IndexErrorBase, OSError, EOFError) as exc:
        print(json.dumps(error(exc)), file=sys.stderr, flush=True)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
