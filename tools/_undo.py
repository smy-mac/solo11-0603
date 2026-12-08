"""Shared drivers and independent oracles for the batch-undo regression.

The oracle is replayed from the fixed seed-43127 payload in
``tools._workload.plan``; it never reads the engine's undo journal, so the
undo results are checked against an independent rectangle set.
"""
import json
import os
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from durable_rectangle_tree.__main__ import receive, send  # noqa: E402
from tools._harness import (ALL, Service, connect, insert, oracle,  # noqa: E402
                             require, rpc)
from tools._workload import SEED, plan  # noqa: E402

UNDO_WINDOW = 16
SEED_DATA = plan()
NEW_EDIT_ID = 900001
NEW_EDIT_RECT = [12345, 6789, 12346, 6790]
CRASH_EDIT_ID = 910001
CRASH_EDIT_RECT = [23456, 7890, 23457, 7891]


def call(sock, cmd, **fields):
    """Send one request and return the raw envelope (errors are not raised)."""
    send(sock, dict(cmd=cmd, **fields))
    return receive(sock)


def load_states():
    """Replay the fixed payload and return maps at every logical version."""
    data = SEED_DATA
    states = {0: {}}
    ops_at = {}
    current = {}
    for chunk in range(32):
        version = chunk + 1
        for op in data['initial'][chunk * 32:(chunk + 1) * 32]:
            ops_at.setdefault(version, []).append(op)
            if op['op'] == 'insert':
                current[op['id']] = tuple(op['rect'])
        states[version] = dict(current)
    version = 32
    for stage in data['stages']:
        for batch in stage['batches']:
            version += 1
            ops_at[version] = batch
            for op in batch:
                if op['op'] == 'insert':
                    current[op['id']] = tuple(op['rect'])
                else:
                    del current[op['id']]
            states[version] = dict(current)
    assert version == 80, version
    return data, states, ops_at


DATA, STATES, OPS_AT = load_states()
BATCH65_IDS = sorted({op['id'] for op in OPS_AT[65]})
# Independent expected map after undoing the batch that produced version 65:
# restore every batch-65 ID to its state immediately before version 65.
EXPECTED_V81 = dict(STATES[80])
for key in BATCH65_IDS:
    if key in STATES[64]:
        EXPECTED_V81[key] = STATES[64][key]
    else:
        EXPECTED_V81.pop(key, None)
EXPECTED_V82 = dict(EXPECTED_V81)
EXPECTED_V82[NEW_EDIT_ID] = tuple(NEW_EDIT_RECT)
FIXED_WINDOWS = [window for stage in DATA['stages'] for window in stage['windows']]
assert len(FIXED_WINDOWS) == 48


def check(checks, name, condition, detail=None):
    checks.append({'name': name, 'passed': bool(condition),
                   'detail': None if detail is None else _jsonable(detail)})
    if not condition:
        raise AssertionError(f'undo check failed: {name} :: {detail}')


def _jsonable(value):
    try:
        json.dumps(value)
        return value
    except TypeError:
        return repr(value)


def contact_windows():
    """Deterministic edge/corner contact probes against restored id 10."""
    rect = STATES[64][10]  # (208, 103, 221, 110), restored by undo of v65
    x1, y1, x2, y2 = rect
    return {
        'corner': [x2, y2, x2, y2],
        'edge': [x1, y1, x2, y1],
        'outside': [x2 + 1, y2 + 1, x2 + 1, y2 + 1],
        'rect': [x1, y1, x2, y2],
        'anchor_id': 10,
    }


def build_v80(endpoint, queries=True):
    """Load the seed payload through one service endpoint in original order.

    Preload 1024 rectangles in 32 batches (versions 1..32), then run the
    48 staged edit batches (versions 33..80) with the three compactions.
    When ``queries`` is true, also perform the 96 fixed-window queries:
    48 on a view pinned at version 32 and 48 on fresh current views.
    """
    writer = connect(endpoint)
    old = fresh = None
    old_token = None
    query_count = 0
    try:
        for offset in range(0, len(DATA['initial']), 32):
            result = rpc(writer, 'apply', expected_version=offset // 32,
                         operations=DATA['initial'][offset:offset + 32])
            require(result['version'] == offset // 32 + 1, result)
        status = rpc(writer, 'status')
        require(status['version'] == 32 and status['objects'] == 1024, status)
        if queries:
            old = connect(endpoint)
            pinned = rpc(old, 'open_view')
            old_token = pinned['view']
            require(pinned['version'] == 32, pinned)
            fresh = connect(endpoint)
        version = 32
        for stage in DATA['stages']:
            for batch in stage['batches']:
                result = rpc(writer, 'apply', expected_version=version, operations=batch)
                version += 1
                require(result['version'] == version, result)
            if stage['compact']:
                compacted = rpc(writer, 'compact')
                require(compacted['version'] == version, compacted)
            if queries:
                for window in stage['windows']:
                    hit = rpc(old, 'intersect', view=old_token, window=window)
                    require(hit['version'] == 32, hit)
                    require(hit['ids'] == oracle(STATES[32], window),
                            ('old', version, window, hit['ids']))
                    query_count += 1
                token = rpc(fresh, 'open_view')['view']
                try:
                    for window in stage['windows']:
                        hit = rpc(fresh, 'intersect', view=token, window=window)
                        require(hit['version'] == version, hit)
                        require(hit['ids'] == oracle(STATES[version], window),
                                ('new', version, window, hit['ids']))
                        require(hit['ids'] == sorted(set(hit['ids'])), hit)
                        query_count += 1
                finally:
                    rpc(fresh, 'close_view', view=token)
        if queries:
            rpc(old, 'close_view', view=old_token)
        return {'version': version, 'queries': query_count,
                'generation': status['generation'] + sum(1 for s in DATA['stages'] if s['compact'])}
    finally:
        for sock in (writer, old, fresh):
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass


def query_all_windows(sock, token, expected_map, version, checks, prefix):
    """ALL plus the 48 fixed windows; verify version, oracle and ordering."""
    all_hit = rpc(sock, 'intersect', view=token, window=ALL)
    expected_all = oracle(expected_map, ALL)
    check(checks, f'{prefix}: ALL window matches independent set at v{version}',
          all_hit['version'] == version and all_hit['ids'] == expected_all,
          {'got_version': all_hit['version'], 'got_count': len(all_hit['ids']),
           'expected_count': len(expected_all)})
    check(checks, f'{prefix}: ALL ids sorted and deduplicated',
          all_hit['ids'] == sorted(set(all_hit['ids'])))
    for index, window in enumerate(FIXED_WINDOWS):
        hit = rpc(sock, 'intersect', view=token, window=window)
        expected = oracle(expected_map, window)
        ok = (hit['version'] == version and hit['ids'] == expected
              and hit['ids'] == sorted(set(hit['ids'])))
        check(checks, f'{prefix}: fixed window {index} {window}', ok,
              {'window': window, 'got': hit['ids'], 'expected': expected,
               'version': hit['version']})
    return all_hit


def environment_report():
    affinity = sorted(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else []
    if len(affinity) > 2:
        try:
            os.sched_setaffinity(0, affinity[:2])
        except OSError:
            pass
        affinity = sorted(os.sched_getaffinity(0))
    cgroup = {}
    for name in ('cpu.max', 'memory.max'):
        try:
            cgroup[name] = (Path('/sys/fs/cgroup') / name).read_text().strip()
        except OSError:
            cgroup[name] = 'unknown'
    return {'cpu_affinity': affinity, 'cgroup': cgroup,
            'python': sys.version.split()[0], 'pid': os.getpid()}


def now_ns():
    return time.monotonic_ns()
