"""End-to-end change-stream scenario on the seed-43127 workload.

Three roles share one data directory through the loopback service: one edit
client, one cache consumer (the single subscriber) and one query client.
The script exercises the version-48 publication pause, offline restart and
catch-up, the 16-version backlog capacity window, cache-window refresh
against an independent oracle, post-compaction catch-up to version 80, and
the on-disk space high-water mark of every managed file.
"""
import json
import os
from pathlib import Path
import threading

from tools._harness import Service, ALL, connect, oracle, require, rpc
from tools._workload import plan

SPACE_LIMIT = 6 << 20
BACKLOG_LIMIT = 16


def apply_change(objects, change):
    key = change['id']
    if change['after'] is None:
        objects.pop(key, None)
    else:
        objects[key] = tuple(change['after'])


def window_is_affected(window, record):
    for change in record['changes']:
        for side in (change['before'], change['after']):
            if side is not None and oracle({'x': side}, window) == ['x']:
                return True
    return False


def total_file_bytes(data):
    """Sum of logical lengths of every regular file, including temp files."""
    total = 0
    for root, _dirs, names in os.walk(Path(data)):
        for name in names:
            try:
                total += (Path(root) / name).stat().st_size
            except FileNotFoundError:
                pass
    return total


class SpaceSampler:
    """Tracks the sum of logical lengths of every regular file in the dir."""

    def __init__(self, data, interval=0.01):
        self.data = Path(data)
        self.interval = interval
        self.peak = 0
        self.samples = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def measure(self):
        total = total_file_bytes(self.data)
        if total > self.peak:
            self.peak = total
        self.samples += 1
        return total

    def _loop(self):
        while not self._stop.wait(self.interval):
            self.measure()

    def __enter__(self):
        self.measure()
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join()
        self.measure()


def drain(consumer, start, end, objects_at=None):
    """Read every change version start..end in commit order and apply them."""
    records = []
    for version in range(start, end + 1):
        result = rpc(consumer, 'read_changes', start=version)
        require(result['version'] == version, result)
        require([c['id'] for c in result['changes']] ==
                sorted(c['id'] for c in result['changes']), 'unsorted change ids')
        ids = [c['id'] for c in result['changes']]
        require(len(ids) == len(set(ids)), 'duplicate change id')
        records.append(result)
        if objects_at is not None:
            for change in result['changes']:
                apply_change(objects_at, change)
    return records


def fresh_query(endpoint, window):
    with connect(endpoint) as query:
        token = rpc(query, 'open_view')['view']
        try:
            return rpc(query, 'intersect', view=token, window=window)
        finally:
            rpc(query, 'close_view', view=token)


def subscription_run(run, data):
    run.mkdir()
    workload = plan()
    all_windows = [window for stage in workload['stages'] for window in stage['windows']]
    require(len(all_windows) == 48 and len(workload['stages']) == 12, workload)
    peak_space = 0

    with SpaceSampler(data) as sampler:
        with Service(run / 'svc-1', data, 'apply_before_root') as service:
            endpoint = service.ready()
            with connect(endpoint) as writer, connect(endpoint) as consumer:
                # ---- preload 1024 rectangles in 32 batches: versions 0..32
                version = 0
                for offset in range(0, len(workload['initial']), 32):
                    rpc(writer, 'apply', expected_version=version,
                        operations=workload['initial'][offset:offset + 32])
                    version += 1
                require(version == 32, version)
                rpc(consumer, 'enable_subscription')
                preload_state = {op['id']: tuple(op['rect']) for op in workload['initial']}

                # ---- first 15 edit batches: versions 33..47
                state47 = dict(preload_state)
                batches = [batch for stage in workload['stages'] for batch in stage['batches']]
                require(len(batches) == 48, batches)
                for index in range(15):
                    rpc(writer, 'apply', expected_version=version, operations=batches[index])
                    for op in batches[index]:
                        if op['op'] == 'delete':
                            state47.pop(op['id'])
                        else:
                            state47[op['id']] = tuple(op['rect'])
                    version += 1
                require(version == 47, version)

                # ---- version 48 begins writing and is paused before ROOT
                (service.run / 'armed').touch()
                from durable_rectangle_tree.__main__ import send, receive
                send(writer, {'cmd': 'apply', 'expected_version': 47, 'operations': batches[15]})
                service.barrier()

                # While paused: consumer drains 33..47 and a separate client
                # opens a fresh view and completes a version-47 query.
                observed = drain(consumer, 33, 47)
                independent47 = dict(preload_state)
                for record in observed:
                    for change in record['changes']:
                        apply_change(independent47, change)
                require(independent47 == state47, 'change stream disagrees with oracle at v47')
                paused_query = fresh_query(endpoint, ALL)
                require(paused_query['version'] == 47, paused_query)
                require(paused_query['ids'] == sorted(state47), paused_query)
                probe_window = workload['stages'][3]['windows'][0]
                probe = fresh_query(endpoint, probe_window)
                require(probe['version'] == 47 and probe['ids'] == oracle(state47, probe_window), probe)

                # Release the paused commit; version 48 publishes.
                (service.run / 'release').touch()
                published = receive(writer)
                require(published.get('ok') and published['version'] == 48, published)
                version = 48
                state48 = dict(state47)
                for op in batches[15]:
                    if op['op'] == 'delete':
                        state48.pop(op['id'])
                    else:
                        state48[op['id']] = tuple(op['rect'])

                # Consumer stays offline for the first compaction and restart.
                rpc(writer, 'compact')
                compactions = 1
                backlog_at_48 = rpc(consumer, 'status')['subscription']['backlog']
                require(backlog_at_48 == 16, backlog_at_48)
                # Deterministic checkpoint with the full backlog retained.
                require(total_file_bytes(data) <= SPACE_LIMIT, 'space cap exceeded at v48 backlog')
            sampler.measure()
            peak_space = max(peak_space, sampler.peak)

        # ---- service restart; consumer reconnects and catches up 33..48
        with SpaceSampler(data) as sampler2:
            with Service(run / 'svc-2', data) as service:
                endpoint = service.ready()
                with connect(endpoint) as writer, connect(endpoint) as consumer:
                    status = rpc(consumer, 'status')
                    require(status['version'] == 48 and
                            status['subscription']['acknowledged'] == 32 and
                            status['subscription']['backlog'] == 16, status)
                    # Catch-up starts from the independent v32 preload snapshot.
                    caught_up = dict(preload_state)
                    records48 = drain(consumer, 33, 48, caught_up)
                    require(caught_up == state48, 'catch-up state disagrees with oracle at v48')

                    # With the full 16-version window unacknowledged, v49 is refused.
                    blocked = batches[16]
                    send(writer, {'cmd': 'apply', 'expected_version': 48, 'operations': blocked})
                    response = receive(writer)
                    require(response.get('ok') is False and response['error'] == 'capacity', response)
                    require(rpc(writer, 'status')['version'] == 48, 'capacity rejection moved version')

                    # Refresh every cache window touched by either side of each edit.
                    refreshed = set()
                    # Independent v48 rectangle set: a full-window query must
                    # return exactly the IDs held by the independently rebuilt map.
                    full48 = fresh_query(endpoint, ALL)
                    require(full48['version'] == 48 and full48['ids'] == sorted(state48),
                            ('v48 independent set mismatch', full48['version']))
                    for record in records48:
                        for window in all_windows:
                            if window_is_affected(window, record):
                                hit = fresh_query(endpoint, window)
                                require(hit['version'] == 48, hit)
                                require(hit['ids'] == oracle(state48, window),
                                        (record['version'], window, hit['ids']))
                                refreshed.add(tuple(window))
                    require(refreshed, 'no cache window was affected')

                    # Explicit acknowledgment advances progress and frees a slot.
                    ack = rpc(consumer, 'acknowledge', version=48)
                    require(ack['acknowledged'] == 48 and ack['backlog'] == 0, ack)
                    require(total_file_bytes(data) <= SPACE_LIMIT, 'space cap exceeded after v48 ack')
                    result = rpc(writer, 'apply', expected_version=48, operations=blocked)
                    require(result['version'] == 49, result)
                    version = 49
                    state = dict(state48)
                    for op in blocked:
                        if op['op'] == 'delete':
                            state.pop(op['id'])
                        else:
                            state[op['id']] = tuple(op['rect'])

                    # ---- remaining batches 17..47 drive versions 50..80
                    pending_ack = 49
                    for index in range(17, 48):
                        result = rpc(writer, 'apply', expected_version=version,
                                     operations=batches[index])
                        version += 1
                        for op in batches[index]:
                            if op['op'] == 'delete':
                                state.pop(op['id'])
                            else:
                                state[op['id']] = tuple(op['rect'])
                        stage_index = index // 4
                        # The consumer drains after each stage's four batches,
                        # before the stage compaction, then acknowledges the prefix.
                        if index % 4 == 3:
                            stage = workload['stages'][stage_index]
                            drained = drain(consumer, pending_ack + 1, version)
                            # Re-applying drained changes to the already-mutated
                            # model must converge: delete then re-insert the same
                            # value leaves it identical, and inserts overwrite.
                            for record in drained:
                                for change in record['changes']:
                                    apply_change(state, change)
                            ack = rpc(consumer, 'acknowledge', version=version)
                            require(ack['acknowledged'] == version, ack)
                            pending_ack = version
                            if stage['compact']:
                                rpc(writer, 'compact')
                                compactions += 1
                            # Each stage, including post-compaction stages, leaves
                            # the backlog drained and fully acknowledged.
                            sub = rpc(consumer, 'status')['subscription']
                            require(sub['acknowledged'] == version and sub['backlog'] == 0, sub)
                    require(version == 80, version)

                    # Final independent oracle check over every workload window.
                    for window in all_windows:
                        hit = fresh_query(endpoint, window)
                        require(hit['version'] == 80 and hit['ids'] == oracle(state, window),
                                (window, hit))
                    final = rpc(writer, 'status')
                    require(final['subscription']['acknowledged'] == 80 and
                            final['subscription']['backlog'] == 0, final)
            peak_space = max(peak_space, sampler2.peak)

    require(peak_space <= SPACE_LIMIT, f'space peak {peak_space} exceeds {SPACE_LIMIT}')
    return {'peak_space_bytes': peak_space, 'space_limit_bytes': SPACE_LIMIT,
            'refreshed_windows': len(refreshed), 'final_version': version,
            'compactions': compactions}


def main():
    import tempfile
    with tempfile.TemporaryDirectory(prefix='drt-sub-') as directory:
        run = Path(directory)
        report = subscription_run(run / 'run', run / 'db')
    print(json.dumps(report, sort_keys=True))


if __name__ == '__main__':
    main()
