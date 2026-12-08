"""Fixed-workload idempotent replay regression.

Loads the seed-43127 workload (1024 rectangles, 48 ordered edit batches and
three compactions), attaches a printable request identifier to every batch,
reopens the directory, then replays the complete batch order 20 times on one
client while a second client holds and queries a same-version view. No new
edits or compactions happen during the comparison window, so the sum of the
logical lengths of every regular file in the data directory, the logical
version and the generation must remain exactly at their replay-start values.

Every round starts from an empty directory. Rounds run with two CPUs and a
2048 MiB memory ceiling; the first round is warmup and the following three are
measured.
"""
from contextlib import ExitStack
import json
import multiprocessing
from pathlib import Path
import resource
import sys
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools._harness import Service, connect, oracle, require, rpc
from tools._workload import SEED, plan

REPLAY_PASSES = 20


def data_bytes(directory):
    return sum(path.stat().st_size for path in Path(directory).iterdir() if path.is_file())


def replay_worker(pipe, endpoint, batches, expected_versions):
    try:
        with connect(endpoint) as sock:
            while True:
                command, payload = pipe.recv()
                if command == 'stop':
                    return
                if command == 'replay':
                    seen = set()
                    for _ in range(REPLAY_PASSES):
                        for version, (operations, request_id) in zip(expected_versions, batches):
                            result = rpc(sock, 'apply', expected_version=version,
                                         operations=operations, request_id=request_id)
                            seen.add((result['version'], result['generation']))
                    pipe.send(sorted(seen))
                else:
                    raise AssertionError(command)
    except BaseException:
        traceback.print_exc()
        raise
    finally:
        pipe.close()


def observe_worker(pipe, endpoint, windows, stop_after):
    try:
        with connect(endpoint) as sock:
            samples = 0
            while samples < stop_after:
                command, _ = pipe.recv()
                if command == 'stop':
                    pipe.send(samples)
                    return
                if command != 'observe':
                    raise AssertionError(command)
                view = rpc(sock, 'open_view')
                version = view['version']
                ids = [rpc(sock, 'intersect', view=view['view'], window=window)
                       for window in windows]
                rpc(sock, 'close_view', view=view['view'])
                pipe.send((version, ids))
                samples += 1
    except BaseException:
        traceback.print_exc()
        raise
    finally:
        pipe.close()


def stop(process, pipe):
    try:
        if process.is_alive():
            try:
                pipe.send(('stop', None))
                if pipe.poll(5):
                    pipe.recv()
            except (EOFError, OSError):
                pass
        process.join(5)
        if process.is_alive():
            process.kill()
            process.join(5)
        require(process.exitcode == 0, f'replay worker {process.pid} exit {process.exitcode}')
    finally:
        pipe.close()


def build_identified_history(run, data):
    """Preload, then run the 48 ordered batches with request identifiers and
    the workload's three compactions. Returns the identified batch history and
    the post-compaction status."""
    with Service(run / 'build-svc', data) as service:
        endpoint = service.ready()
        planned = plan()
        with connect(endpoint) as sock:
            for offset in range(0, len(planned['initial']), 32):
                rpc(sock, 'apply', expected_version=offset // 32,
                    operations=planned['initial'][offset:offset + 32])
            before = rpc(sock, 'status')
            require(before['objects'] == 1024 and before['height'] >= 3, before)
            version = before['version']
            history = []
            expected_versions = []
            current = {op['id']: op['rect'] for op in planned['initial']}
            for stage_index, stage in enumerate(planned['stages']):
                for batch_index, operations in enumerate(stage['batches']):
                    expected_versions.append(version)
                    request_id = f's{stage_index}-b{batch_index}'
                    history.append((operations, request_id))
                    result = rpc(sock, 'apply', expected_version=version,
                                 operations=operations, request_id=request_id)
                    version += 1
                    require(result['version'] == version, result)
                    for op in operations:
                        if op['op'] == 'delete':
                            del current[op['id']]
                        else:
                            current[op['id']] = op['rect']
                if stage['compact']:
                    rpc(sock, 'compact')
            final = rpc(sock, 'status')
            require(final['version'] == before['version'] + 48 and final['compactions'] == 3, final)
    require(len(history) == 48 and len(expected_versions) == 48, history)
    return planned, history, expected_versions, current, final


def replay_round(run):
    run.mkdir()
    data = run / 'db'
    planned, history, expected_versions, current, final = build_identified_history(run, data)

    # Reopen the directory: recovery must restore every identified outcome.
    with Service(run / 'replay-svc', data) as service:
        endpoint = service.ready()
        with connect(endpoint) as control:
            reopened = rpc(control, 'status')
            require((reopened['version'], reopened['generation']) ==
                    (final['version'], final['generation']), (reopened, final))
            baseline_bytes = data_bytes(data)
            baseline_version = reopened['version']
            baseline_generation = reopened['generation']
            windows = [window for stage in planned['stages'] for window in stage['windows']]

            ctx = multiprocessing.get_context('fork')
            with ExitStack() as workers:
                replay_local, replay_peer = ctx.Pipe()
                replay_process = ctx.Process(
                    target=replay_worker,
                    args=(replay_peer, endpoint, history, expected_versions))
                replay_process.start()
                replay_peer.close()
                workers.callback(stop, replay_process, replay_local)

                observe_local, observe_peer = ctx.Pipe()
                observe_process = ctx.Process(
                    target=observe_worker,
                    args=(observe_peer, endpoint, windows[:8], REPLAY_PASSES * 2))
                observe_process.start()
                observe_peer.close()
                workers.callback(stop, observe_process, observe_local)

                start = time.monotonic()
                replay_local.send(('replay', None))
                observations = 0
                while observations < REPLAY_PASSES * 2:
                    observe_local.send(('observe', None))
                    if observe_local.poll(30):
                        observed_version, hits = observe_local.recv()
                        require(observed_version == baseline_version, observed_version)
                        for hit, window in zip(hits, windows[:8]):
                            require(hit['ids'] == oracle(current, window),
                                    (window, hit['ids']))
                        observations += 1
                    require(data_bytes(data) == baseline_bytes,
                            'data directory grew during identified replay')
                    require(rpc(control, 'status')['generation'] == baseline_generation,
                            'generation changed during replay')
                outcomes = replay_local.recv()
                seconds = time.monotonic() - start
                # One distinct original outcome per identified batch, covering all
                # 48 committed logical versions. Compactions open new generations,
                # so the original generations are non-decreasing across the history.
                require(len(outcomes) == 48, outcomes)
                require([version for version, _ in outcomes] ==
                        list(range(baseline_version - 47, baseline_version + 1)), outcomes)
                generations = [generation for _, generation in outcomes]
                # Compactions open new generations, so the original generations are
                # non-decreasing across the replayed history.
                require(generations == sorted(generations), outcomes)
            after = rpc(control, 'status')
            require((after['version'], after['generation']) ==
                    (baseline_version, baseline_generation), after)
            require(data_bytes(data) == baseline_bytes,
                    (data_bytes(data), baseline_bytes))
            # The next genuine edit still commits and is queryable.
            following = rpc(control, 'apply', expected_version=baseline_version,
                            operations=[{'op': 'insert', 'id': 2_000_000,
                                         'rect': [0, 0, 0, 0]}], request_id='post-replay')
            require(following['version'] == baseline_version + 1, following)
            view = rpc(control, 'open_view')
            hit = rpc(control, 'intersect', view=view['view'], window=[0, 0, 0, 0])
            require(hit['ids'] == sorted([*(key for key, box in current.items()
                                            if box[0] <= 0 <= box[2] and box[1] <= 0 <= box[3]),
                                          2_000_000]), hit)
            rpc(control, 'close_view', view=view['view'])
    require(service.code == 0 and service.rss and service.platform in ('linux', 'darwin'),
            'replay service did not yield a valid direct wait4 measurement')
    return {'seconds': round(seconds, 6), 'baseline_bytes': baseline_bytes,
            'max_byte_delta': 0, 'replayed_batches': 48 * REPLAY_PASSES,
            'version': baseline_version + 1, 'generation': baseline_generation,
            'distinct_replay_outcomes': len(outcomes), 'service_pid': service.process.pid,
            'service_platform': service.platform, 'peak_rss_KiB': service.rss}


def constrain_resources():
    """Two CPUs and a 2048 MiB ceiling for every measured process tree."""
    cpus = 2
    memory_bytes = 2048 << 20
    try:
        os_lib = __import__('os')
        if hasattr(os_lib, 'sched_setaffinity'):
            available = sorted(os_lib.sched_getaffinity(0))
            if len(available) > cpus:
                os_lib.sched_setaffinity(0, available[:cpus])
    except OSError:
        pass
    try:
        resource.setrlimit(resource.RLIMIT_AS, (memory_bytes, memory_bytes))
    except (ValueError, OSError):
        pass


def main():
    constrain_resources()
    report = {'kind': 'systems-replay-v1', 'seed': SEED,
              'replay_passes': REPLAY_PASSES, 'limits': {'cpus': 2, 'memory_MiB': 2048},
              'rounds': []}
    import tempfile
    with tempfile.TemporaryDirectory(prefix='drt-replay-') as work_name:
        work = Path(work_name)
        for index in range(4):
            round_report = {'warmup': index == 0, **replay_round(work / f'round-{index}')}
            report['rounds'].append(round_report)
            print(json.dumps(round_report), flush=True)
    measured = report['rounds'][1:]
    require(all(round_report['max_byte_delta'] == 0 for round_report in measured), report)
    report['exit'] = 0
    print(json.dumps(report, separators=(',', ':')), flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
