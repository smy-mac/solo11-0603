"""Fixed, staged workload with independent writer and snapshot reader processes."""
from contextlib import ExitStack
import hashlib
import json
import multiprocessing
from pathlib import Path
import random
import sys
import time
import traceback

from tools._harness import ALL, Service, connect, delete, insert, oracle, require, rpc

SEED = 43127
STAGES = 12


def plan():
    rng = random.Random(SEED)

    def rect(cluster):
        x, y = rng.randrange(400), rng.randrange(400)
        x += cluster * 10000
        return [x, y, x + rng.randrange(15), y + rng.randrange(15)]

    initial = []
    cohorts = []
    for c in range(8):
        base = c * 10000
        cohort = list(range(c * 128, (c + 1) * 128))
        cohorts.append(cohort[3:])
        initial.extend(insert(key, ([base, 0, base, 0], [base, 0, base + 2, 0],
                                    [base + 2, 0, base + 4, 2])[i] if i < 3 else rect(c))
                       for i, key in enumerate(cohort))
    next_id = 1024
    stages = []
    for s in range(STAGES):
        batches = []
        for b in range(4):
            cluster = (s * 4 + b) % 8
            adjacent = (cluster + 1) % 8
            selected = rng.sample(cohorts[cluster], 8)
            batch = []
            for key in selected:
                cohorts[cluster].remove(key)
                batch.append(delete(key))
            for key in selected[4:]:
                batch.append(insert(key, rect(adjacent)))
                cohorts[adjacent].append(key)
            for _ in range(4):
                batch.append(insert(next_id, rect(cluster)))
                cohorts[cluster].append(next_id)
                next_id += 1
            batches.append(batch)
        origin = (s % 8) * 10000
        windows = [[origin + 2, 0, origin + 2, 0], [origin, -10, origin + 425, 425],
                   [origin + 120, 80, origin + 240, 220], ALL if s % 3 == 0 else [-100, -100, -1, -1]]
        stages.append({'batches': batches, 'compact': (s + 1) % 4 == 0, 'windows': windows})
    return {'initial': initial, 'stages': stages, 'sync': {
        'old': 'pin before stage 1, query concurrently with writer, repeat first window after stage 12',
        'writer': 'four ordered durable batches then optional compaction',
        'new': 'pin and query after writer and compaction in each stage',
    }}


def summary(data):
    canonical = json.dumps(data, sort_keys=True, separators=(',', ':')).encode()
    return hashlib.sha256(canonical).hexdigest()


def worker(pipe, endpoint):
    token = None
    try:
        with connect(endpoint) as sock:
            while True:
                command, payload = pipe.recv()
                if command == 'stop':
                    return
                if command == 'pin':
                    result = rpc(sock, 'open_view')
                    token = result['view']
                elif command == 'stage':
                    version, stage = payload
                    commits = []
                    for batch in stage['batches']:
                        result = rpc(sock, 'apply', expected_version=version, operations=batch)
                        version += 1
                        commits.append(result['version'])
                    compaction = rpc(sock, 'compact') if stage['compact'] else None
                    result = commits, compaction
                elif command in ('query', 'fresh'):
                    if command == 'fresh':
                        token = rpc(sock, 'open_view')['view']
                    result = []
                    for window in payload:
                        start = time.monotonic_ns()
                        hit = rpc(sock, 'intersect', view=token, window=window)
                        result.append((hit, time.monotonic_ns() - start))
                    if command == 'fresh':
                        rpc(sock, 'close_view', view=token)
                elif command == 'release':
                    result = rpc(sock, 'close_view', view=token)
                else:
                    raise AssertionError(command)
                pipe.send(result)
    except BaseException:
        traceback.print_exc()
        raise
    finally:
        pipe.close()


def stop_worker(process, pipe):
    try:
        if process.is_alive():
            try:
                pipe.send(('stop', None))
            except (EOFError, OSError):
                pass
        process.join(2)
        if process.is_alive():
            process.kill()
            process.join(2)
        require(process.exitcode == 0, f'worker {process.pid} exit {process.exitcode}')
    finally:
        pipe.close()
        print(json.dumps({'worker_pid': process.pid, 'exit': process.exitcode}), flush=True)


def checked_query(actual, expected, version, window):
    require(actual['version'] == version, (actual['version'], version))
    require(actual['ids'] == oracle(expected, window), (version, window, actual['ids']))


def round_run(run, data):
    run.mkdir()
    observed = []
    with Service(run / 'svc', run / 'db') as service:
        endpoint = service.ready()
        with connect(endpoint) as control:
            for offset in range(0, len(data['initial']), 32):
                rpc(control, 'apply', expected_version=offset // 32, operations=data['initial'][offset:offset + 32])
            before = rpc(control, 'status')
            require(before['objects'] == 1024 and before['height'] >= 3, before)
        with ExitStack() as workers:
            pipes = []
            ctx = multiprocessing.get_context('fork')
            for _ in range(3):
                local, peer = ctx.Pipe()
                process = ctx.Process(target=worker, args=(peer, endpoint))
                process.start()
                peer.close()
                workers.callback(stop_worker, process, local)
                pipes.append(local)
            writer, old, new = pipes

            def get(pipe, deadline):
                if not pipe.poll(max(0, deadline - time.monotonic())):
                    raise TimeoutError('client phase watchdog')
                return pipe.recv()

            version = before['version']
            old.send(('pin', None))
            require(get(old, time.monotonic() + 10)['version'] == version, 'old reader pin')
            start = time.monotonic()
            deadline = start + 90
            for stage in data['stages']:
                writer.send(('stage', (version, stage)))
                old.send(('query', stage['windows']))
                writes = get(writer, deadline)
                version += 4
                new.send(('fresh', stage['windows']))
                observed.append((writes, get(old, deadline), get(new, deadline)))
            seconds = time.monotonic() - start
            first_window = data['stages'][0]['windows'][0]
            old.send(('query', [first_window]))
            repeated = get(old, time.monotonic() + 10)[0][0]
            with connect(endpoint) as control:
                pinned = rpc(control, 'status')
                require(pinned['pending_reclaim_bytes'] > 0 and (run / 'db' / 'pages.1').exists(), pinned)
                old.send(('release', None))
                get(old, time.monotonic() + 10)
                status = rpc(control, 'status')
                require(status['pending_reclaim_bytes'] == 0 and not (run / 'db' / 'pages.1').exists(), status)

        original = {op['id']: op['rect'] for op in data['initial']}
        current = original.copy()
        version = before['version']
        generation = before['generation']
        samples = []
        for stage, (writes, old_results, new_results) in zip(data['stages'], observed, strict=True):
            require(writes[0] == list(range(version + 1, version + 5)), writes)
            version += 4
            if stage['compact']:
                generation += 1
                require((writes[1]['version'], writes[1]['generation']) == (version, generation), writes)
            else:
                require(writes[1] is None, writes)
            for batch in stage['batches']:
                for op in batch:
                    if op['op'] == 'delete':
                        del current[op['id']]
                    else:
                        current[op['id']] = op['rect']
            for window, (old_hit, old_ns), (new_hit, new_ns) in zip(stage['windows'], old_results, new_results, strict=True):
                checked_query(old_hit, original, before['version'], window)
                checked_query(new_hit, current, version, window)
                for result, ns in ((old_hit, old_ns), (new_hit, new_ns)):
                    samples.append({'version': result['version'], 'round_trip_ns': ns,
                                    'page_reads': result['page_reads'], 'pruned': result['pruned']})
        checked_query(repeated, original, before['version'], first_window)
        require(repeated == observed[0][1][0][0], 'old snapshot changed across compactions')
        require(status['compactions'] == 3 and status['splits'] > before['splits'] and
                status['condensed'] > before['condensed'] and status['reclaimed_bytes'] > 0, status)
        require(len(samples) == 96 and version - before['version'] == 48, 'wrong workload size')
    require(service.code == 0 and service.rss > 0 and service.platform in ('linux', 'darwin'),
            'service did not yield a valid direct wait4 measurement')
    return {'seconds': seconds, 'batches_per_second': 48 / seconds, 'pid': service.process.pid,
            'service_platform': service.platform, 'raw_ru_maxrss': service.rss,
            'peak_rss_KiB': service.rss / 1024 if service.platform == 'darwin' else service.rss,
            'query_samples': samples, 'splits': status['splits'] - before['splits'],
            'condensed': status['condensed'] - before['condensed'], 'compactions': status['compactions'],
            'reclaimed_bytes': status['reclaimed_bytes']}
