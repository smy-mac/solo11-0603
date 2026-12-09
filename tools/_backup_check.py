"""Deterministic online-backup acceptance scenarios for the seed-43127 workload.

The scenario driver reproduces the specification's exact event ordering:

* preload 1024 rectangles (version 32) and pin a query view at version 32;
* submit the first 16 fixed edit batches (version 48) and start one backup;
* pause the backup after its data is staged but before the finished directory
  is published (private file barrier in the instrumented service);
* while paused, the editor submits the next batch and receives version 49,
  then runs a compaction that actually switches generation (1 -> 2);
* a fresh view sees version 49 while the version-32 view keeps its results;
* close the old view, release the backup, and collect the v48 success response;
* the source retired generation is reclaimed and the source accepts the next
  batch (version 50);
* the restored backup is checked against the v48 oracle over every fixed query
  window plus the whole-layer window, then commits its own batch to v49 and
  reopens independently; the source state is unaffected.

Two independent-copy SIGKILL boundaries and an in-process I/O fault retry are
covered as well. A sampling meter records the peak logical file length under
the per-round backup area (destination plus staging/temp files).
"""
import os
from pathlib import Path
import queue
import shutil
import sys
import threading
import time
import traceback
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from durable_rectangle_tree import Index, IndexErrorBase  # noqa: E402
from durable_rectangle_tree._backup import STAGING_PREFIX  # noqa: E402
from durable_rectangle_tree._disk import Disk  # noqa: E402
from durable_rectangle_tree.__main__ import HEADER, parse, send  # noqa: E402
from tools._harness import ALL, Service, connect, oracle, require, rpc  # noqa: E402

SEED = 43127
PRELOAD_OBJECTS = 1024
VERSION_AFTER_PRELOAD = 32
BATCHES_BEFORE_BACKUP = 16
VERSION_AT_BACKUP = 48
VERSION_AFTER_NEXT_BATCH = 49
VERSION_AFTER_FOLLOWUP = 50
PEAK_LIMIT_BYTES = 3 * 1024 * 1024
WARMUP_ROUNDS = 1
MEASURED_ROUNDS = 3

# Canonical online-progress order; every marker must appear in this sequence.
EVENT_ORDER = [
    'preload_v32',
    'old_view_v32_pinned',
    'first_16_batches_v48',
    'pulse_v48_pinned',
    'backup_requested',
    'backup_data_paused',
    'editor_v49_committed',
    'compaction_generation_2',
    'new_view_v49_checked',
    'old_view_v32_checked',
    'old_view_closed',
    'backup_release_sent',
    'backup_response_v48',
    'pulse_stopped',
    'reclaim_complete',
    'source_next_v50',
]


# ---------------------------------------------------------------------------
# Workload state and oracle helpers
# ---------------------------------------------------------------------------

def flatten_batches(data):
    for stage in data['stages']:
        yield from stage['batches']


def replay_state(data, batch_count):
    """Apply the initial payload and the first ``batch_count`` batches."""
    state = {op['id']: tuple(op['rect']) for op in data['initial']}
    for index, batch in enumerate(flatten_batches(data)):
        if index >= batch_count:
            break
        for op in batch:
            if op['op'] == 'delete':
                del state[op['id']]
            else:
                state[op['id']] = tuple(op['rect'])
    return state


def fixed_windows(data):
    return [window for stage in data['stages'] for window in stage['windows']] + [list(ALL)]


def apply_batch_to_state(state, batch):
    updated = dict(state)
    for op in batch:
        if op['op'] == 'delete':
            del updated[op['id']]
        else:
            updated[op['id']] = tuple(op['rect'])
    return updated


def embedded_scan(index, window):
    token = index.open_view()['view']
    try:
        return index.intersect(token, window)
    finally:
        index.close_view(token)


def check_windows(scan, data, state, version, label):
    """Check every fixed window plus ALL; return the number of windows."""
    windows = fixed_windows(data)
    for number, window in enumerate(windows):
        result = scan(window)
        expected = oracle(state, window)
        ids = result['ids']
        require(result['version'] == version,
                f'{label}: window {number} {window} version {result["version"]} != {version}')
        require(ids == expected,
                f'{label}: window {number} {window} ids mismatch: '
                f'got {ids[:8]} expected {expected[:8]}')
        require(ids == sorted(set(ids)),
                f'{label}: window {number} {window} ids not ascending/deduped')
    return len(windows)


# ---------------------------------------------------------------------------
# Transport helpers with generous deadlines for the paused backup call
# ---------------------------------------------------------------------------

def recv_frame(sock, timeout=60):
    sock.settimeout(timeout)

    def need(count):
        buffer = bytearray()
        while len(buffer) < count:
            part = sock.recv(count - len(buffer))
            if not part:
                raise EOFError('connection closed before frame completed')
            buffer.extend(part)
        return bytes(buffer)

    size, = HEADER.unpack(need(HEADER.size))
    if not 0 < size <= 256 * 1024:
        raise IndexErrorBase('invalid frame size', 'input')
    return parse(need(size))


def rpc_long(sock, request, timeout=60):
    send(sock, request)
    return recv_frame(sock, timeout)


def scan_endpoint(endpoint, window):
    with connect(endpoint) as sock:
        token = rpc(sock, 'open_view')['view']
        try:
            return rpc(sock, 'intersect', view=token, window=window)
        finally:
            rpc(sock, 'close_view', view=token)


def seed_preload(control, data):
    for offset in range(0, len(data['initial']), 32):
        result = rpc(control, 'apply', expected_version=offset // 32,
                     operations=data['initial'][offset:offset + 32])
        require(result['version'] == offset // 32 + 1, result)
    status = rpc(control, 'status')
    require(status['version'] == VERSION_AFTER_PRELOAD and status['objects'] == PRELOAD_OBJECTS,
            status)
    return status


def submit_first_batches(sock, data, count, start_version=VERSION_AFTER_PRELOAD):
    version = start_version
    for index, batch in enumerate(flatten_batches(data)):
        if index >= count:
            break
        result = rpc(sock, 'apply', expected_version=version, operations=batch)
        require(result['version'] == version + 1, (index, version, result))
        version += 1
    require(version == VERSION_AFTER_PRELOAD + count, version)
    return version


# ---------------------------------------------------------------------------
# Concurrent actors
# ---------------------------------------------------------------------------

class BackupCall(threading.Thread):
    """One backup RPC on its own connection; the service may block in a barrier."""

    def __init__(self, endpoint, destination):
        super().__init__(name='backup-call', daemon=True)
        self.endpoint = endpoint
        self.destination = str(destination)
        self.queue = queue.Queue()
        self.done = threading.Event()

    def run(self):
        sock = None
        try:
            sock = connect(self.endpoint)
            response = rpc_long(sock, {'cmd': 'backup', 'dir': self.destination})
            self.queue.put(('response', response))
        except BaseException as exc:  # noqa: BLE001 - reported to orchestrator
            self.queue.put(('error', f'{type(exc).__name__}: {exc}'))
        finally:
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
            self.done.set()

    def result(self, timeout=60):
        return self.queue.get(timeout=timeout)


class PulseReader(threading.Thread):
    """A query side holding a version-48 view and querying ALL continuously."""

    def __init__(self, endpoint, state48):
        super().__init__(name='pulse-reader', daemon=True)
        self.endpoint = endpoint
        self.expected = oracle(state48, ALL)
        self.stop_event = threading.Event()
        self.pinned = threading.Event()
        self.token = None
        self.queries = 0
        self.errors = []

    def run(self):
        sock = None
        try:
            sock = connect(self.endpoint)
            self.token = rpc(sock, 'open_view')['view']
            self.pinned.set()
            while not self.stop_event.is_set():
                result = rpc(sock, 'intersect', view=self.token, window=ALL)
                self.queries += 1
                if result['version'] != VERSION_AT_BACKUP or result['ids'] != self.expected:
                    self.errors.append(f'unexpected pulse result: version={result["version"]}')
                self.stop_event.wait(0.001)
            rpc(sock, 'close_view', view=self.token)
        except BaseException as exc:  # noqa: BLE001
            self.errors.append(f'{type(exc).__name__}: {exc}')
            traceback.print_exc()
        finally:
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
            self.pinned.set()

    def stop(self):
        self.stop_event.set()
        self.join(15)
        require(not self.is_alive(), 'pulse reader did not stop')
        require(not self.errors, self.errors)
        require(self.queries >= 1, 'pulse reader never queried')


class PeakMeter(threading.Thread):
    """Sample the sum of logical sizes of every regular file under root."""

    def __init__(self, root, interval=0.002):
        super().__init__(name='peak-meter', daemon=True)
        self.root = Path(root)
        self.interval = interval
        self.stop_event = threading.Event()
        self.peak_bytes = 0
        self.samples = 0

    @staticmethod
    def total(root):
        total_bytes = 0
        for dirpath, _dirnames, filenames in os.walk(root):
            for name in filenames:
                try:
                    total_bytes += os.lstat(os.path.join(dirpath, name)).st_size
                except FileNotFoundError:
                    pass
        return total_bytes

    def run(self):
        while not self.stop_event.is_set():
            try:
                total_bytes = self.total(self.root)
            except OSError:
                total_bytes = 0
            self.samples += 1
            if total_bytes > self.peak_bytes:
                self.peak_bytes = total_bytes
            self.stop_event.wait(self.interval)

    def stop(self):
        self.stop_event.set()
        self.join(5)


# ---------------------------------------------------------------------------
# Backup restoration verification (the finished directory must open with the existing API)
# ---------------------------------------------------------------------------

def check_backup_readonly(path, data, batch_count, expected_version):
    state = replay_state(data, batch_count)
    with Index(path) as restored:
        status = restored.status()
        require(status['version'] == expected_version,
                f'{path}: version {status["version"]} != {expected_version}')
        windows_checked = check_windows(
            lambda window: embedded_scan(restored, window), data, state,
            expected_version, f'backup {path}')
    return {'windows_checked': windows_checked, 'objects': len(state)}


def verify_restored(path, data, batch_count, expected_version, reedit=True):
    """Check a backup directory against the oracle; optionally commit its next batch."""
    path = Path(path)
    state = replay_state(data, batch_count)
    with Index(path) as restored:
        status = restored.status()
        require(status['version'] == expected_version,
                f'restored {path}: version {status["version"]} != {expected_version}')
        windows_checked = check_windows(
            lambda window: embedded_scan(restored, window), data, state,
            expected_version, f'restored {path}')
        next_info = None
        next_state = None
        reopened_windows = 0
        if reedit:
            next_batch = list(flatten_batches(data))[batch_count]
            commit = restored.apply(expected_version, next_batch)
            require(commit['version'] == expected_version + 1, commit)
            next_state = apply_batch_to_state(state, next_batch)
            next_info = {'batch_index': batch_count, 'commit': commit}
    if reedit:
        # Reopen exactly as the other machine would after receiving the copy.
        with Index(path) as reopened:
            status = reopened.status()
            require(status['version'] == expected_version + 1, status)
            reopened_windows = check_windows(
                lambda window: embedded_scan(reopened, window), data, next_state,
                expected_version + 1, f'reopened {path}')
    return {'path': str(path), 'windows_checked': windows_checked,
            'reopened_windows': reopened_windows, 'objects': len(state),
            'next': next_info}


def backup_contains_source_path(backup_path, source_path):
    """A self-contained backup must not embed absolute source paths."""
    needle = str(source_path).encode()
    for path in Path(backup_path).rglob('*'):
        if path.is_file():
            try:
                if needle in path.read_bytes():
                    return False
            except OSError:
                pass
    return True


# ---------------------------------------------------------------------------
# One full online-progress round (warmup or measured)
# ---------------------------------------------------------------------------

def run_round(work, data, round_index, warmup):
    run = Path(work) / f'round-{round_index}'
    run.mkdir(parents=True, exist_ok=True)
    service_run = run / 'svc'
    source = run / 'db'
    area = run / 'backups'
    area.mkdir(exist_ok=True)
    destination = area / 'map-v48'

    started = time.monotonic()
    events = []

    def mark(event):
        events.append({'event': event,
                       'offset_ms': round((time.monotonic() - started) * 1000, 2)})

    meter = PeakMeter(area)
    meter.start()
    result = {'round': round_index, 'warmup': warmup, 'events': events}
    edit_sock = old_sock = None
    service = None
    pulse = None
    try:
        with Service(service_run, source, 'backup_data') as svc:
            service = svc
            endpoint = svc.ready()

            with connect(endpoint) as control:
                seed_preload(control, data)
            mark('preload_v32')

            # The version-32 query view is pinned before any of the 16 batches.
            old_sock = connect(endpoint)
            old_token = rpc(old_sock, 'open_view')['view']
            old_check = rpc(old_sock, 'intersect', view=old_token, window=ALL)
            require(old_check['version'] == VERSION_AFTER_PRELOAD, old_check)
            mark('old_view_v32_pinned')

            edit_sock = connect(endpoint)
            submit_first_batches(edit_sock, data, BATCHES_BEFORE_BACKUP)
            state48 = replay_state(data, BATCHES_BEFORE_BACKUP)
            mark('first_16_batches_v48')

            # A continuous query side holds its own version-48 view.
            pulse = PulseReader(endpoint, state48)
            pulse.start()
            require(pulse.pinned.wait(10), 'pulse reader failed to pin')
            require(pulse.token is not None, 'pulse reader has no token')
            mark('pulse_v48_pinned')

            # Start the single backup and park it at the data-staged barrier.
            (service_run / 'armed').touch()
            backup = BackupCall(endpoint, destination)
            backup.start()
            mark('backup_requested')
            svc.barrier()
            mark('backup_data_paused')

            # At the pause point: staging data exists, the finished path absent.
            require(not os.path.lexists(destination),
                    'finished destination must not be visible while paused')
            staging_dirs = [p for p in area.iterdir()
                            if p.name.startswith(STAGING_PREFIX) and p.is_dir()]
            require(len(staging_dirs) == 1, f'expected one staging dir, got {staging_dirs}')
            staged_pages = staging_dirs[0] / 'pages.1'
            require(staged_pages.is_file() and staged_pages.stat().st_size > 0,
                    'backup data must already be written to staging')
            result['paused_bytes'] = PeakMeter.total(area)

            # While the backup is paused the editor commits the next batch -> 49.
            next_batch = list(flatten_batches(data))[BATCHES_BEFORE_BACKUP]
            commit49 = rpc(edit_sock, 'apply', expected_version=VERSION_AT_BACKUP,
                           operations=next_batch)
            require(commit49['version'] == VERSION_AFTER_NEXT_BATCH, commit49)
            mark('editor_v49_committed')

            # The deferred first compaction now runs and really switches generation.
            compact = rpc(edit_sock, 'compact')
            require((compact['version'], compact['generation']) == (49, 2), compact)
            status49 = rpc(edit_sock, 'status')
            require((status49['version'], status49['generation']) == (49, 2), status49)
            require((source / 'pages.2').is_file() and (source / 'wal.2').is_file(),
                    'compaction must create generation 2 files')
            mark('compaction_generation_2')

            # A freshly opened view sees version 49 and the post-batch state.
            state49 = replay_state(data, BATCHES_BEFORE_BACKUP + 1)
            with connect(endpoint) as new_sock:
                new_token = rpc(new_sock, 'open_view')['view']
                try:
                    check_windows(
                        lambda window: rpc(new_sock, 'intersect', view=new_token, window=window),
                        data, state49, VERSION_AFTER_NEXT_BATCH, 'new-v49-view')
                finally:
                    rpc(new_sock, 'close_view', view=new_token)
            mark('new_view_v49_checked')

            # The version-32 old view still returns the original preload results.
            original = {op['id']: tuple(op['rect']) for op in data['initial']}
            old_windows = [ALL, data['stages'][0]['windows'][0],
                            data['stages'][0]['windows'][1],
                            data['stages'][3]['windows'][1],
                            data['stages'][2]['windows'][2]]
            for window in old_windows:
                old_result = rpc(old_sock, 'intersect', view=old_token, window=window)
                require(old_result['version'] == VERSION_AFTER_PRELOAD, old_result)
                require(old_result['ids'] == oracle(original, window),
                        f'old v32 view changed for window {window}')
            mark('old_view_v32_checked')

            # Close the old view; the backup's own pin still keeps gen1 alive.
            rpc(old_sock, 'close_view', view=old_token)
            old_sock.close()
            old_sock = None
            mark('old_view_closed')

            # Release the paused backup and await its success response.
            (service_run / 'release').touch()
            mark('backup_release_sent')
            kind, payload = backup.result(60)
            require(kind == 'response', f'backup call failed: {payload}')
            require(payload.get('ok') is True, payload)
            require(payload['version'] == VERSION_AT_BACKUP, payload)
            require(payload['dir'] == str(destination), payload)
            require(destination.is_dir() and (destination / 'ROOT').is_file(),
                    'backup destination must be a complete directory')
            backup.join(10)
            mark('backup_response_v48')
            result['backup_response'] = {k: payload[k] for k in
                                         ('version', 'generation', 'objects', 'pages', 'backup_bytes')}

            # The continuous query side stops; releasing its version-48 pin.
            pulse.stop()
            result['pulse_queries'] = pulse.queries
            pulse = None
            mark('pulse_stopped')

            # The backup released its pin too; retired gen1 must be reclaimable.
            deadline = time.monotonic() + 10
            status = None
            while True:
                status = rpc(edit_sock, 'status')
                if (status['pending_reclaim_bytes'] == 0 and
                        not (source / 'pages.1').exists() and
                        not (source / 'wal.1').exists()):
                    break
                require(time.monotonic() < deadline,
                        f'retired generation was not reclaimed: {status}')
                time.sleep(0.02)
            require(status['reclaimed_bytes'] > 0, status)
            mark('reclaim_complete')

            # The source continues with the next payload batch (index 17) -> version 50.
            followup = list(flatten_batches(data))[BATCHES_BEFORE_BACKUP + 1]
            commit50 = rpc(edit_sock, 'apply', expected_version=VERSION_AFTER_NEXT_BATCH,
                           operations=followup)
            require(commit50['version'] == VERSION_AFTER_FOLLOWUP, commit50)
            state50 = replay_state(data, BATCHES_BEFORE_BACKUP + 2)
            source_scan = scan_endpoint(endpoint, ALL)
            require(source_scan['version'] == VERSION_AFTER_FOLLOWUP and
                    source_scan['ids'] == oracle(state50, ALL), source_scan)
            mark('source_next_v50')

            edit_sock.close()
            edit_sock = None

            meter.stop()
            result['peak_backup_bytes'] = meter.peak_bytes
            result['meter_samples'] = meter.samples
            require(meter.peak_bytes <= PEAK_LIMIT_BYTES,
                    f'backup peak {meter.peak_bytes} exceeds {PEAK_LIMIT_BYTES}')

            # Runtime isolation: a copy of the finished backup is restored and commits its
            # own v49 while the source service is still running at version 50.
            isolated = run / 'isolated'
            isolated.mkdir(exist_ok=True)
            restore = isolated / 'restore-v48'
            shutil.copytree(destination, restore)
            require(backup_contains_source_path(restore, source),
                    'backup references the source directory path')
            recovery = verify_restored(restore, data, BATCHES_BEFORE_BACKUP,
                                       VERSION_AT_BACKUP, reedit=True)
            result['recovery'] = recovery
            with connect(endpoint) as verify_sock:
                source_status = rpc(verify_sock, 'status')
                require(source_status['version'] == VERSION_AFTER_FOLLOWUP, source_status)
                source_now = scan_endpoint(endpoint, ALL)
                require(source_now['ids'] == oracle(state50, ALL),
                        'source map changed by the restored library edit')

        # Source service exited gracefully via the context manager; collect RSS.
        result['service_pid'] = service.process.pid
        result['service_exit'] = service.code
        result['peak_rss_KiB'] = service.rss or 0

        # Simulate another machine: move the source away, then serve the copy
        # through the existing loopback entry point with no source present.
        hidden_source = run / 'db-source-unavailable'
        os.rename(source, hidden_source)
        restore = run / 'isolated' / 'restore-v48'
        restore_service_run = run / 'restore-svc'
        with Service(restore_service_run, restore) as restore_service:
            restore_endpoint = restore_service.ready()
            restored_scan = scan_endpoint(restore_endpoint, ALL)
            state49 = replay_state(data, BATCHES_BEFORE_BACKUP + 1)
            require(restored_scan['version'] == VERSION_AFTER_NEXT_BATCH, restored_scan)
            require(restored_scan['ids'] == oracle(state49, ALL), restored_scan)
            result['restore_service_pid'] = restore_service.process.pid
        result['restore_service_exit'] = restore_service.code

        # Verify the mandated event ordering.
        positions = {event['event']: index for index, event in enumerate(events)}
        ordered_positions = [positions[name] for name in EVENT_ORDER]
        require(ordered_positions == sorted(ordered_positions) and
                len(set(ordered_positions)) == len(EVENT_ORDER),
                f'event ordering violation: {[(e["event"], e["offset_ms"]) for e in events]}')
        result['event_order_ok'] = True
        result['passed'] = True
        return result
    except BaseException:
        result['passed'] = False
        result['traceback'] = traceback.format_exc()
        raise
    finally:
        if pulse is not None:
            try:
                pulse.stop()
            except Exception:  # noqa: BLE001
                pass
        for sock in (edit_sock, old_sock):
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
        if meter.is_alive():
            meter.stop()
        result.setdefault('peak_backup_bytes', meter.peak_bytes)


# ---------------------------------------------------------------------------
# SIGKILL boundaries on independent data copies
# ---------------------------------------------------------------------------

def run_kill_boundary(work, data, boundary):
    """Kill at 'data' (staged bytes, no finished directory) or 'published' (directory visible)."""
    require(boundary in ('data', 'published'), boundary)
    case = Path(work) / f'kill-{boundary}'
    case.mkdir(parents=True, exist_ok=True)
    source = case / 'db'
    service_run = case / 'svc'
    area = case / 'backups'
    area.mkdir(exist_ok=True)
    destination = area / 'backup-v48'
    hook = f'backup_{boundary}'
    result = {'boundary': boundary, 'events': []}
    started = time.monotonic()
    backup_call = None

    def mark(event):
        result['events'].append({'event': event,
                                 'offset_ms': round((time.monotonic() - started) * 1000, 2)})

    try:
        with Service(service_run, source, hook) as service:
            endpoint = service.ready()
            with connect(endpoint) as control:
                seed_preload(control, data)
                submit_first_batches(control, data, BATCHES_BEFORE_BACKUP)
            mark('source_v48')

            (service_run / 'armed').touch()
            backup_call = BackupCall(endpoint, destination)
            backup_call.start()
            service.barrier()
            mark('backup_boundary_reached')

            if boundary == 'data':
                require(not os.path.lexists(destination), 'dest appeared too early')
                staging = [p for p in area.iterdir()
                           if p.name.startswith(STAGING_PREFIX) and p.is_dir()]
                require(len(staging) == 1 and (staging[0] / 'pages.1').is_file(),
                        'expected staged data at the data boundary')
            else:
                require(destination.is_dir() and (destination / 'ROOT').is_file(),
                        'product must be fully published at the published boundary')
                require(not backup_call.done.wait(0.5),
                        'backup response must not be sent before the barrier releases')
            result['boundary_destination_exists'] = destination.exists()

            # Confirmed version 49 plus a real generation switch before kill.
            with connect(endpoint) as editor:
                commit49 = rpc(editor, 'apply', expected_version=VERSION_AT_BACKUP,
                               operations=list(flatten_batches(data))[BATCHES_BEFORE_BACKUP])
                require(commit49['version'] == 49, commit49)
                compact = rpc(editor, 'compact')
                require((compact['version'], compact['generation']) == (49, 2), compact)
            mark('source_v49_compacted')

            service.kill()
            mark('service_sigkill')
            backup_call.join(15)
            kind, payload = backup_call.result(10)
            require(kind == 'error', f'killed backup call should fail, got {kind}: {payload}')
            result['killed_backup_call'] = payload
            backup_call = None

        # Restart the authoritative source through the production service entry.
        restart_run = case / 'restart-svc'
        with Service(restart_run, source) as restarted:
            restart_endpoint = restarted.ready()
            state49 = replay_state(data, BATCHES_BEFORE_BACKUP + 1)
            with connect(restart_endpoint) as sock:
                status = rpc(sock, 'status')
                require((status['version'], status['generation']) == (49, 2), status)
                token = rpc(sock, 'open_view')['view']
                try:
                    for window in fixed_windows(data):
                        hit = rpc(sock, 'intersect', view=token, window=window)
                        require(hit['version'] == 49 and hit['ids'] == oracle(state49, window),
                                ('post-kill source', window, hit['version']))
                finally:
                    rpc(sock, 'close_view', view=token)
            mark('source_restarted_retains_v49')

            isolated = case / 'isolated'
            isolated.mkdir(exist_ok=True)
            if boundary == 'data':
                # The caller-named path never appeared and stays usable: a fresh
                # backup against the restarted source (now at the retained v49)
                # publishes to the very same destination path, despite the
                # leftover staging directory from the killed attempt.
                with connect(restart_endpoint) as backup_sock:
                    response = rpc(backup_sock, 'backup', dir=str(destination))
                    require(response.get('ok') is True, response)
                    rebackup_version = response['version']
                require(destination.is_dir() and (destination / 'ROOT').is_file(),
                        're-backup after the data-boundary kill did not publish')
                result['rebackup_version'] = rebackup_version
                require(rebackup_version == VERSION_AFTER_NEXT_BATCH, response)
                readonly = check_backup_readonly(destination, data,
                                                 BATCHES_BEFORE_BACKUP + 1, rebackup_version)
                result['readonly_recovery'] = readonly
                restore = isolated / 'restore'
                shutil.copytree(destination, restore)
                recovery = verify_restored(restore, data, BATCHES_BEFORE_BACKUP + 1,
                                           rebackup_version, reedit=True)
                result['recovery'] = recovery
                with connect(restart_endpoint) as sock:
                    require(rpc(sock, 'status')['version'] == VERSION_AFTER_NEXT_BATCH,
                            'source version changed while restoring the re-backup')
                mark('rebackup_v49_and_isolation_checked')
            else:
                # The product published just before the kill is exactly the v48
                # backup: verify it in place over every fixed window, then
                # exercise its own v49 commit on an isolated copy.
                readonly = check_backup_readonly(destination, data, BATCHES_BEFORE_BACKUP,
                                                 VERSION_AT_BACKUP)
                result['readonly_recovery'] = readonly
                restore = isolated / 'restore'
                shutil.copytree(destination, restore)
                recovery = verify_restored(restore, data, BATCHES_BEFORE_BACKUP,
                                           VERSION_AT_BACKUP, reedit=True)
                result['recovery'] = recovery
                mark('published_v48_product_recovered')

            # Both cases: the reopened source accepts the following batch -> v50.
            state50 = replay_state(data, BATCHES_BEFORE_BACKUP + 2)
            with connect(restart_endpoint) as sock:
                commit50 = rpc(sock, 'apply', expected_version=49,
                               operations=list(flatten_batches(data))[BATCHES_BEFORE_BACKUP + 1])
                require(commit50['version'] == 50, commit50)
                token = rpc(sock, 'open_view')['view']
                try:
                    hit = rpc(sock, 'intersect', view=token, window=ALL)
                    require(hit['version'] == 50 and hit['ids'] == oracle(state50, ALL), hit)
                finally:
                    rpc(sock, 'close_view', view=token)
            mark('source_accepts_next_batch_v50')

        result['passed'] = True
        return result
    except BaseException:
        result['passed'] = False
        result['traceback'] = traceback.format_exc()
        if backup_call is not None:
            backup_call.join(5)
        raise


# ---------------------------------------------------------------------------
# In-process embedded checks, including the I/O fault and retry contract
# ---------------------------------------------------------------------------

def run_embedded_checks(work, data):
    base = Path(work) / 'embedded'
    db = base / 'db'
    area = base / 'backups'
    area.mkdir(parents=True, exist_ok=True)
    checks = []

    def record(name, passed, detail=None):
        checks.append({'name': name, 'passed': bool(passed), 'detail': detail})
        require(passed, f'{name}: {detail}')

    with Index(db) as index:
        for offset in range(0, len(data['initial']), 32):
            index.apply(offset // 32, data['initial'][offset:offset + 32])
        version = VERSION_AFTER_PRELOAD
        for batch in list(flatten_batches(data))[:BATCHES_BEFORE_BACKUP]:
            index.apply(version, batch)
            version += 1
        require(version == VERSION_AT_BACKUP, version)
        state48 = replay_state(data, BATCHES_BEFORE_BACKUP)
        window_count = len(fixed_windows(data))

        destination = area / 'seed-v48'
        response = index.backup(destination)
        record('embedded backup success response states logical version 48',
               response['version'] == 48 and response['dir'] == str(destination), response)
        readonly = check_backup_readonly(destination, data, BATCHES_BEFORE_BACKUP, 48)
        record('embedded backup matches the v48 oracle over all fixed windows',
               readonly['windows_checked'] == window_count, readonly)

        # An already-existing destination is rejected and left untouched.
        existing = area / 'existing-dir'
        existing.mkdir()
        sentinel = existing / 'keep.txt'
        sentinel.write_text('preserve-me')
        try:
            index.backup(existing)
            record('existing destination is rejected', False, 'no error')
        except IndexErrorBase as exc:
            record('existing destination raises input error', exc.code == 'input', str(exc))
        record('existing directory and contents are preserved',
               sentinel.read_text() == 'preserve-me' and sentinel.is_file())

        # An I/O failure while writing backup data must preserve the source and
        # the same destination path must work after the fault is removed.
        fault_dest = area / 'io-fault-v48'
        original_prepare = Disk.prepare
        fault_armed = {'yes': True}

        def flaky_prepare(disk, *args):
            if fault_armed['yes']:
                fault_armed['yes'] = False
                original_prepare(disk, *args)
                raise OSError('simulated I/O error while writing backup')
            return original_prepare(disk, *args)

        with patch.object(Disk, 'prepare', flaky_prepare):
            try:
                index.backup(fault_dest)
                record('backup I/O error propagates to caller', False, 'no error')
            except OSError as exc:
                record('backup I/O error propagates to caller',
                      'simulated I/O' in str(exc), str(exc))

        status = index.status()
        record('source keeps confirmed version 48 after a backup I/O error',
               status['version'] == 48, status)
        source_scan = embedded_scan(index, ALL)
        record('source query results intact after a backup I/O error',
               source_scan['version'] == 48 and source_scan['ids'] == oracle(state48, ALL),
               (source_scan['version'], len(source_scan['ids'])))
        record('failed backup never publishes the destination path', not fault_dest.exists())

        retry = index.backup(fault_dest)
        record('retry after the destination problem is fixed succeeds at v48',
               retry['version'] == 48 and fault_dest.is_dir() and (fault_dest / 'ROOT').is_file(),
               retry)
        retried = check_backup_readonly(fault_dest, data, BATCHES_BEFORE_BACKUP, 48)
        record('retried backup restores exactly to version 48',
               retried['windows_checked'] == window_count, retried)

    return {'checks': checks, 'all_passed': all(check['passed'] for check in checks)}
