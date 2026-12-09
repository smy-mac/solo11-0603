"""Fixed seed-43127 workload with the yielding-compaction protocol.

This is the executable form of the task's staged scenario. It reuses
``tools._workload.plan`` (1024 preloaded rectangles, 12 stages of four edit
batches, four windows per stage) and the repository's loopback service and
file-barrier instrumentation.

Topology
--------
* one edit client process: the stage's four batches are sent one RPC at a
  time and every successful version is recorded;
* two snapshot client processes: an ``old`` client pins one view after
  preload (logical version 32, generation 1) and repeats the first window
  after all stages; a ``new`` client opens a fresh view per stage;
* the three compactions (stages 4/8/12) are independent requests sent on the
  driver's own connection. The instrumented service pauses inside the
  compaction's real full-tree read (hook ``compact_read``). Only after the
  pause is observed does the driver send the stage's four batches; all four
  must answer with strictly increasing versions before the barrier is
  released. The compaction then catches up and publishes a new generation at
  the stage's final version, and a view opened immediately afterwards must
  see all four batches.

A sampler records the peak sum of regular-file logical lengths inside the
data directory, from preload through the old view's release and reclamation.
"""
import json
import multiprocessing
import os
import threading
import time
import traceback
from pathlib import Path

from tools._harness import ALL, Service, connect, oracle, receive, require, rpc, send
from tools._workload import plan

SEED = 43127
HOOK = 'compact_read'
SPACE_LIMIT_BYTES = 5 * 1024 * 1024
POST_RELEASE_ID = 900001
RECOVERY_ID = 900002

# Stage numbers (1-based) at which the plan schedules a compaction.
COMPACT_STAGES = (4, 8, 12)
STAGE_START_VERSION = 32  # 1024 rectangles in 32 batches of 32


def update_current(current, stage):
    for batch in stage['batches']:
        for op in batch:
            if op['op'] == 'delete':
                del current[op['id']]
            else:
                current[op['id']] = op['rect']


class SpaceSampler:
    """Poll the data directory and track the peak logical file length sum."""

    def __init__(self, directory, interval=0.002):
        self.directory = Path(directory)
        self.interval = interval
        self._stop = threading.Event()
        self._thread = None
        self.peak_bytes = 0
        self.peak_parts = {}
        self.samples = 0

    def _measure(self):
        total = 0
        parts = {}
        try:
            with os.scandir(self.directory) as entries:
                for entry in entries:
                    try:
                        if entry.is_file(follow_symlinks=False):
                            size = entry.stat(follow_symlinks=False).st_size
                            total += size
                            parts[entry.name] = size
                    except FileNotFoundError:
                        continue
        except FileNotFoundError:
            pass
        return total, parts

    def _run(self):
        while not self._stop.is_set():
            total, parts = self._measure()
            self.samples += 1
            if total > self.peak_bytes:
                self.peak_bytes = total
                self.peak_parts = parts
            self._stop.wait(self.interval)

    def start(self):
        self._thread = threading.Thread(target=self._run, name='space-sampler', daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(5)
        total, parts = self._measure()
        if total > self.peak_bytes:
            self.peak_bytes = total
            self.peak_parts = parts
        return self.peak_bytes, dict(self.peak_parts)


def arm_barrier(service):
    control = service.run
    for name in ('arrived', 'release'):
        try:
            (control / name).unlink()
        except FileNotFoundError:
            pass
    (control / 'armed').touch()


def wait_arrived(service, timeout=20):
    deadline = time.monotonic() + timeout
    while not (service.run / 'arrived').exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(f'compaction read barrier did not arrive in {timeout}s')
        time.sleep(0.002)


def release_barrier(service):
    (service.run / 'release').touch()


def yield_worker(pipe, endpoint):
    """Client process: serial command loop over one framed connection."""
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
                    pipe.send(result)
                elif command == 'query':
                    result = []
                    for window in payload:
                        started = time.monotonic_ns()
                        hit = rpc(sock, 'intersect', view=token, window=window)
                        result.append((hit, time.monotonic_ns() - started))
                    pipe.send(result)
                elif command == 'fresh':
                    opened = rpc(sock, 'open_view')
                    token = opened['view']
                    result = []
                    for window in payload:
                        started = time.monotonic_ns()
                        hit = rpc(sock, 'intersect', view=token, window=window)
                        result.append((hit, time.monotonic_ns() - started))
                    rpc(sock, 'close_view', view=token)
                    token = None
                    pipe.send(result)
                elif command == 'apply':
                    expected, batch = payload
                    pipe.send(rpc(sock, 'apply', expected_version=expected, operations=batch))
                elif command == 'release':
                    result = rpc(sock, 'close_view', view=token)
                    token = None
                    pipe.send(result)
                else:
                    raise AssertionError(command)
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
        process.join(5)
        if process.is_alive():
            process.kill()
            process.join(5)
        require(process.exitcode == 0, f'yield worker {process.pid} exit {process.exitcode}')
    finally:
        pipe.close()
        print(json.dumps({'yield_worker_pid': process.pid, 'exit': process.exitcode}), flush=True)


def _checked_query(actual, expected, version, window):
    require(actual['version'] == version, (actual['version'], version, window))
    require(actual['ids'] == oracle(expected, window),
            (version, window, actual['ids'], oracle(expected, window)))


def yield_round_run(run, data):
    """One complete warmup/formal round from an empty directory."""
    run.mkdir(parents=True, exist_ok=True)
    timeline = []

    def mark(event, **extra):
        record = {'t_ns': time.monotonic_ns(), 'event': event}
        record.update(extra)
        timeline.append(record)

    sampler = SpaceSampler(run / 'db')
    sampler.start()
    result = None
    try:
        with Service(run / 'svc', run / 'db', HOOK) as service:
            endpoint = service.ready()
            compact_sock = None
            cleanup = []
            try:
                with connect(endpoint) as control:
                    for offset in range(0, len(data['initial']), 32):
                        rpc(control, 'apply', expected_version=offset // 32,
                            operations=data['initial'][offset:offset + 32])
                    before = rpc(control, 'status')
                require(before['objects'] == 1024 and before['height'] >= 3, before)
                version = before['version']
                generation = before['generation']
                require(version == STAGE_START_VERSION and generation == 1, (version, generation))

                ctx = multiprocessing.get_context('fork')
                workers = {}
                for name in ('writer', 'old', 'new'):
                    local, peer = ctx.Pipe()
                    process = ctx.Process(target=yield_worker, args=(peer, endpoint),
                                          name=f'yield-{name}')
                    process.start()
                    peer.close()
                    cleanup.append((process, local))
                    workers[name] = (process, local)

                def worker_send(name, command, payload=None):
                    workers[name][1].send((command, payload))

                def worker_recv(name, timeout=30):
                    _, pipe = workers[name]
                    if not pipe.poll(timeout):
                        raise TimeoutError(f'{name} client phase watchdog ({timeout}s)')
                    return pipe.recv()

                worker_send('old', 'pin')
                pinned = worker_recv('old', 10)
                require(pinned['version'] == version, pinned)
                mark('old_view_pinned', version=version, generation=generation)

                # Independent connection used only for the three compactions.
                compact_sock = connect(endpoint)

                original = {op['id']: op['rect'] for op in data['initial']}
                current = dict(original)
                samples = []
                successful_batches = 0
                pause_checks = []
                wall_start = time.monotonic()

                for stage_index, stage in enumerate(data['stages']):
                    stage_no = stage_index + 1
                    start_version = version
                    compact_stage = stage['compact']
                    require(compact_stage == (stage_no in COMPACT_STAGES),
                            (stage_no, compact_stage))

                    # The long-lived snapshot client queries this stage's
                    # windows concurrently with the writer/compaction flow.
                    worker_send('old', 'query', stage['windows'])

                    if compact_stage:
                        expected_generation = generation + 1
                        arm_barrier(service)
                        mark('compact_request_sent', stage=stage_no,
                             version=start_version, generation=generation)
                        # Send the compact frame now; its response is read only
                        # after the barrier is released (the frame deadline is
                        # measured per receive call).
                        send(compact_sock, {'cmd': 'compact'})
                        wait_arrived(service)
                        pause_t = time.monotonic_ns()
                        mark('compact_read_paused', stage=stage_no,
                             version=start_version, generation=generation,
                             peak_bytes=sampler.peak_bytes)

                        batch_versions = []
                        for batch_index, batch in enumerate(stage['batches']):
                            worker_send('writer', 'apply', (version, batch))
                            batch_result = worker_recv('writer', 30)
                            require(batch_result.get('ok') is True, batch_result)
                            version = batch_result['version']
                            batch_versions.append(version)
                            successful_batches += 1
                            mark('batch_confirmed', stage=stage_no,
                                 batch=batch_index + 1, version=version,
                                 elapsed_ns=time.monotonic_ns() - pause_t)
                        expected_versions = [start_version + i for i in range(1, 5)]
                        require(batch_versions == expected_versions, batch_versions)
                        batches_done_t = time.monotonic_ns()
                        mark('all_four_batches_confirmed', stage=stage_no,
                             versions=batch_versions,
                             pause_to_batches_ns=batches_done_t - pause_t)

                        release_barrier(service)
                        mark('compact_barrier_released', stage=stage_no)
                        compact_result = receive(compact_sock)
                        require(compact_result.get('ok') is True, compact_result)
                        require((compact_result['version'], compact_result['generation'])
                                == (start_version + 4, expected_generation), compact_result)
                        version = start_version + 4
                        generation = expected_generation
                        mark('compact_published', stage=stage_no,
                             version=compact_result['version'],
                             generation=compact_result['generation'])

                        # A view opened immediately after publication must
                        # already answer with the new exact version and the
                        # four batches' effects. Update the oracle first.
                        update_current(current, stage)
                        with connect(endpoint) as probe:
                            opened = rpc(probe, 'open_view')
                            probe_window = stage['windows'][1]
                            probe_hit = rpc(probe, 'intersect', view=opened['view'],
                                             window=probe_window)
                            rpc(probe, 'close_view', view=opened['view'])
                        require(probe_hit['version'] == version, probe_hit)
                        require(probe_hit['ids'] == oracle(current, probe_window),
                                (stage_no, probe_hit, oracle(current, probe_window)))
                        mark('fresh_view_after_compact', stage=stage_no,
                             version=probe_hit['version'], hits=len(probe_hit['ids']))

                        pause_checks.append({
                            'stage': stage_no,
                            'batch_versions': batch_versions,
                            'compact_version': compact_result['version'],
                            'compact_generation': compact_result['generation'],
                            'all_batches_before_release': True,
                            'fresh_view_version': probe_hit['version'],
                            'fresh_view_matches_oracle': True,
                        })
                    else:
                        for batch in stage['batches']:
                            worker_send('writer', 'apply', (version, batch))
                            batch_result = worker_recv('writer', 30)
                            require(batch_result.get('ok') is True, batch_result)
                            version = batch_result['version']
                            successful_batches += 1
                            mark('batch_confirmed', stage=stage_no, version=version)
                        update_current(current, stage)

                    old_results = worker_recv('old', 30)
                    worker_send('new', 'fresh', stage['windows'])
                    new_results = worker_recv('new', 30)
                    require(len(old_results) == 4 and len(new_results) == 4,
                            (len(old_results), len(new_results)))

                    for window, (old_hit, old_ns), (new_hit, new_ns) in zip(
                            stage['windows'], old_results, new_results, strict=True):
                        _checked_query(old_hit, original, before['version'], window)
                        _checked_query(new_hit, current, version, window)
                        samples.append({'reader': 'old', 'stage': stage_no,
                                        'version': old_hit['version'],
                                        'round_trip_ns': old_ns,
                                        'page_reads': old_hit['page_reads'],
                                        'pruned': old_hit['pruned']})
                        samples.append({'reader': 'new', 'stage': stage_no,
                                        'version': new_hit['version'],
                                        'round_trip_ns': new_ns,
                                        'page_reads': new_hit['page_reads'],
                                        'pruned': new_hit['pruned']})

                seconds = time.monotonic() - wall_start

                # The pre-load old view repeats its first window and must
                # keep returning the original snapshot.
                first_window = data['stages'][0]['windows'][0]
                worker_send('old', 'query', [first_window])
                repeated = worker_recv('old', 10)[0][0]
                _checked_query(repeated, original, before['version'], first_window)
                mark('old_snapshot_repeated', version=repeated['version'])

                with connect(endpoint) as control:
                    pinned_status = rpc(control, 'status')
                    require(pinned_status['pending_reclaim_bytes'] > 0
                            and (run / 'db' / 'pages.1').exists(), pinned_status)
                    mark('old_view_still_pinned',
                         pending_reclaim=pinned_status['pending_reclaim_bytes'],
                         peak_bytes=sampler.peak_bytes)

                # Release the last old view; its retired generation must be
                # reclaimed immediately.
                worker_send('old', 'release')
                worker_recv('old', 10)
                with connect(endpoint) as control:
                    status = rpc(control, 'status')
                    require(status['pending_reclaim_bytes'] == 0, status)
                    require(not (run / 'db' / 'pages.1').exists(), status)
                    require(not (run / 'db' / 'wal.1').exists(), status)
                    mark('old_view_released_and_reclaimed',
                         reclaimed_bytes=status['reclaimed_bytes'],
                         peak_bytes=sampler.peak_bytes)

                    # After reclamation the directory must still accept the
                    # next modification and another compaction.
                    next_apply = rpc(control, 'apply', expected_version=version,
                                     operations=[{'op': 'insert', 'id': POST_RELEASE_ID,
                                                  'rect': [0, 0, 1, 1]}])
                    require(next_apply['version'] == version + 1, next_apply)
                    post = rpc(control, 'open_view')
                    post_hit = rpc(control, 'intersect', view=post['view'], window=ALL)
                    rpc(control, 'close_view', view=post['view'])
                    require(post_hit['version'] == version + 1
                            and POST_RELEASE_ID in post_hit['ids'], post_hit)
                    post_compact = rpc(control, 'compact')
                    require(post_compact['ok'] is True
                            and post_compact['version'] == version + 1
                            and post_compact['generation'] == generation + 1, post_compact)
                    final_status = rpc(control, 'status')
                    mark('post_release_apply_and_compact_ok',
                         apply_version=next_apply['version'],
                         compact_generation=post_compact['generation'])

                require(successful_batches == 48, successful_batches)
                require(len(samples) == 96, len(samples))
                require(version - before['version'] == 48, (version, before['version']))
                require(final_status['compactions'] == 4, final_status)  # 3 staged + 1 post-release
                require(final_status['compaction_catchups'] == 3, final_status)
                require(all(check['all_batches_before_release']
                            and check['fresh_view_matches_oracle'] for check in pause_checks),
                        pause_checks)
                peak_bytes, peak_parts = sampler.stop()
                space_ok = peak_bytes <= SPACE_LIMIT_BYTES
                require(space_ok, {'peak_bytes': peak_bytes, 'limit': SPACE_LIMIT_BYTES,
                                  'peak_parts': peak_parts})

                # Event-order evidence for the three pause cycles.
                order_checks = []
                by_stage = {}
                for record in timeline:
                    by_stage.setdefault(record.get('stage'), []).append(record['event'])
                for stage_no in COMPACT_STAGES:
                    events = by_stage[stage_no]
                    order_checks.append({
                        'stage': stage_no,
                        'paused_before_batches': events.index('compact_read_paused')
                            < events.index('batch_confirmed'),
                        'all_batches_before_release': max(
                            [i for i, e in enumerate(events) if e == 'batch_confirmed'] or [-1])
                            < events.index('compact_barrier_released'),
                        'published_after_release': events.index('compact_barrier_released')
                            < events.index('compact_published'),
                        'fresh_view_after_publish': events.index('compact_published')
                            < events.index('fresh_view_after_compact'),
                    })
                require(all(all(v for k, v in check.items() if k != 'stage')
                            for check in order_checks), order_checks)

                result = {
                    'seconds': seconds,
                    'batches_per_second': successful_batches / seconds,
                    'successful_batches': successful_batches,
                    'query_samples': len(samples),
                    'peak_logical_bytes': peak_bytes,
                    'peak_parts': peak_parts,
                    'space_limit_bytes': SPACE_LIMIT_BYTES,
                    'space_within_limit': space_ok,
                    'pause_checks': pause_checks,
                    'order_checks': order_checks,
                    'timeline': timeline,
                    'status_at_old_release': {k: status[k] for k in ('version', 'generation', 'compactions',
                                                                     'compaction_catchups', 'reclaimed_bytes',
                                                                     'occupied_bytes', 'objects')},
                    'status_final': {k: final_status[k] for k in ('version', 'generation', 'compactions',
                                                                  'compaction_catchups', 'reclaimed_bytes',
                                                                  'occupied_bytes', 'objects')},
                    'splits': final_status['splits'] - before['splits'],
                    'condensed': final_status['condensed'] - before['condensed'],
                    'query_timing_samples': samples,
                }
            finally:
                if compact_sock is not None:
                    try:
                        compact_sock.close()
                    except OSError:
                        pass
                for process, pipe in cleanup:
                    stop_worker(process, pipe)
        # Service context has exited: wait4 populated code/rss.
        require(service.code in (0, -9), f'service exit code {service.code}')
        result['pid'] = service.process.pid
        result['service_platform'] = service.platform
        result['raw_ru_maxrss'] = service.rss
        result['peak_rss_KiB'] = service.rss / 1024 if service.platform == 'darwin' else service.rss
        return result
    finally:
        sampler.stop()


# ---------------------------------------------------------------------------
# Independent-copy SIGKILL / restart boundaries
# ---------------------------------------------------------------------------

def _load_prefix_to_stage4(control, data):
    """Preload 1024 rectangles and replay stages 1..3 (versions 0 -> 44)."""
    for offset in range(0, len(data['initial']), 32):
        rpc(control, 'apply', expected_version=offset // 32,
            operations=data['initial'][offset:offset + 32])
    version = 32
    for stage in data['stages'][:3]:
        for batch in stage['batches']:
            result = rpc(control, 'apply', expected_version=version, operations=batch)
            version = result['version']
    require(version == 44, version)
    return version


def _oracle_stage4(data):
    current = {op['id']: op['rect'] for op in data['initial']}
    for stage in data['stages'][:4]:
        update_current(current, stage)
    return current


def _scan_on(sock, window=ALL):
    opened = rpc(sock, 'open_view')
    try:
        return rpc(sock, 'intersect', view=opened['view'], window=window)
    finally:
        rpc(sock, 'close_view', view=opened['view'])


def recovery_boundary_run(work, data, boundary):
    """Kill -9 at one of three boundaries on an independent data copy.

    ``edits_confirmed``: the stage-4 four batches are confirmed while the
    compaction is paused in its full-tree read (nothing published).
    ``before_effective``: checkpoint products are written but ROOT is not
    yet replaced (barrier compact_before_root).
    ``after_effective``: the concurrent choreography completed and the new
    generation is authoritative.
    """
    require(boundary in ('edits_confirmed', 'before_effective', 'after_effective'), boundary)
    run = work / f'recovery-{boundary}'
    db = run / 'db'
    run.mkdir(parents=True, exist_ok=True)
    expected = _oracle_stage4(data)
    expected_version = 48
    expected_generation_after_recovery = 1 if boundary in ('edits_confirmed', 'before_effective') else 2
    hook = HOOK if boundary in ('edits_confirmed', 'after_effective') else 'compact_before_root'
    detail = {'boundary': boundary}

    with Service(run / 'svc', db, hook) as service:
        endpoint = service.ready()
        with connect(endpoint) as control:
            _load_prefix_to_stage4(control, data)

        compact_sock = None
        writer = None
        try:
            if boundary == 'edits_confirmed':
                arm_barrier(service)
                compact_sock = connect(endpoint)
                send(compact_sock, {'cmd': 'compact'})
                wait_arrived(service)
                writer = connect(endpoint)
                version = 44
                for batch in data['stages'][3]['batches']:
                    result = rpc(writer, 'apply', expected_version=version, operations=batch)
                    version = result['version']
                require(version == 48, version)
                detail['batches_confirmed'] = [45, 46, 47, 48]
                # Leave the read barrier unreleased and hard-kill.
                service.kill()
            elif boundary == 'before_effective':
                writer = connect(endpoint)
                version = 44
                for batch in data['stages'][3]['batches']:
                    result = rpc(writer, 'apply', expected_version=version, operations=batch)
                    version = result['version']
                require(version == 48, version)
                writer.close()
                writer = None
                arm_barrier(service)
                compact_sock = connect(endpoint)
                send(compact_sock, {'cmd': 'compact'})
                service.barrier()
                require((db / 'pages.2').exists() and (db / 'wal.2').exists(),
                        'checkpoint products should exist before publication')
                detail['products_present_before_root'] = True
                service.kill()
            else:  # after_effective
                arm_barrier(service)
                compact_sock = connect(endpoint)
                send(compact_sock, {'cmd': 'compact'})
                wait_arrived(service)
                writer = connect(endpoint)
                version = 44
                for batch in data['stages'][3]['batches']:
                    result = rpc(writer, 'apply', expected_version=version, operations=batch)
                    version = result['version']
                require(version == 48, version)
                writer.close()
                writer = None
                release_barrier(service)
                compact_result = receive(compact_sock)
                require(compact_result.get('ok') is True
                        and (compact_result['version'], compact_result['generation']) == (48, 2),
                        compact_result)
                detail['compact_published'] = compact_result
                service.kill()
        finally:
            if compact_sock is not None:
                try:
                    compact_sock.close()
                except OSError:
                    pass
            if writer is not None:
                try:
                    writer.close()
                except OSError:
                    pass

    # Reopen the same data directory with the production service.
    with Service(run / 'restart', db) as restart:
        endpoint2 = restart.ready()
        with connect(endpoint2) as sock:
            status = rpc(sock, 'status')
            require((status['version'], status['generation'])
                    == (expected_version, expected_generation_after_recovery), status)
            for window in (ALL, data['stages'][3]['windows'][0], data['stages'][3]['windows'][1],
                           data['stages'][3]['windows'][2]):
                hit = _scan_on(sock, window)
                require(hit['version'] == expected_version, hit)
                require(hit['ids'] == oracle(expected, window),
                        (boundary, window, hit['ids'], oracle(expected, window)))
            detail['recovered_status'] = {'version': status['version'],
                                          'generation': status['generation'],
                                          'objects': status['objects']}
            # The directory must keep accepting edits and compactions.
            apply_result = rpc(sock, 'apply', expected_version=expected_version,
                               operations=[{'op': 'insert', 'id': RECOVERY_ID,
                                            'rect': [0, 0, 0, 0]}])
            require(apply_result['version'] == expected_version + 1, apply_result)
            after_apply = _scan_on(sock, [0, 0, 0, 0])
            require(RECOVERY_ID in after_apply['ids'], after_apply)
            compact_result = rpc(sock, 'compact')
            require(compact_result['ok'] is True
                    and compact_result['version'] == expected_version + 1
                    and compact_result['generation'] == expected_generation_after_recovery + 1,
                    compact_result)
            final_scan = _scan_on(sock, ALL)
            require(final_scan['version'] == expected_version + 1
                    and RECOVERY_ID in final_scan['ids'], final_scan)
            detail['continued'] = {'apply': apply_result, 'compact': compact_result}

    detail['passed'] = True
    print(json.dumps({'recovery_boundary': boundary, 'passed': True}, sort_keys=True), flush=True)
    return detail


def main():
    import tempfile
    data = plan()
    with tempfile.TemporaryDirectory(prefix='yield-workload-', dir='/tmp') as directory:
        report = yield_round_run(Path(directory) / 'round', data)
    print(json.dumps({'kind': 'yield-round-smoke', **report}, sort_keys=True), flush=True)
    return 0 if report['space_within_limit'] and report['successful_batches'] == 48 else 1


if __name__ == '__main__':
    raise SystemExit(main())
