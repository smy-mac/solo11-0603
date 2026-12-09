"""Draft scenarios for the local verification entry.

Three scenario groups, all on the fixed seed-43127 workload (1024 rectangles
preloaded as versions 1..32, the workload's first edit batch held as the one
pending draft, ID 1 moved to the point rectangle [-3,-3,-3,-3] as version 33):

* preview_and_conflict - draft preview across an unrelated commit, one
  compaction and a restart; a conflicting normal batch commits in full and
  durably invalidates the draft on an independent data copy.
* online_progress - a view query paused inside actual page reads while a
  second client previews and publishes the draft and a third client reads
  the new version; the frozen control runs the same shape with a normal
  durable commit. Both sides: 2 CPUs, 2048 MiB, empty directory per round,
  one warmup plus three measured rounds.
* recovery - SIGKILL during save and during publish, once before the change
  is durable and once after, each on an independent data copy.
"""
from contextlib import ExitStack
import time

from tools._harness import ALL, Service, connect, delete, insert, oracle, require, rpc
from durable_rectangle_tree.__main__ import receive, send

MEMORY_MIB = 2048
CPUS = 2
NEW_POSITION = [-3, -3, -3, -3]


def move_id1():
    return [delete(1), insert(1, NEW_POSITION)]


def replay(objects, operations):
    for op in operations:
        if op['op'] == 'delete':
            del objects[op['id']]
        else:
            objects[op['id']] = op['rect']
    return objects


def preload(sock, data):
    for offset in range(0, len(data['initial']), 32):
        rpc(sock, 'apply', expected_version=offset // 32,
            operations=data['initial'][offset:offset + 32])


def expect_error(sock, code, cmd, **fields):
    send(sock, dict(cmd=cmd, **fields))
    result = receive(sock)
    require(result.get('ok') is False and result.get('error') == code, result)
    return result


def net_scan(sock, window=ALL):
    view = rpc(sock, 'open_view')['view']
    try:
        return rpc(sock, 'intersect', view=view, window=window)
    finally:
        rpc(sock, 'close_view', view=view)


def checked(actual, expected, version, window):
    require(actual['version'] == version, (actual, version))
    require(actual['ids'] == oracle(expected, window), (version, window, actual['ids']))


def preview_and_conflict(run, data):
    run.mkdir(parents=True, exist_ok=True)
    first = data['stages'][0]['batches'][0]
    windows = data['stages'][0]['windows'] + [NEW_POSITION]
    original = {op['id']: op['rect'] for op in data['initial']}
    report = {}

    # Copy one: moving ID 1 does not intersect the draft, so the draft stays
    # publishable and its preview reflects the committed move after a
    # compaction and a restart.
    committed = replay(dict(original), move_id1())
    previewed = replay(dict(committed), first)
    with Service(run / 'preview-first', run / 'preview-db') as service:
        endpoint = service.ready()
        with connect(endpoint) as editor:
            preload(editor, data)
            saved = rpc(editor, 'save_draft', expected_version=32, operations=first)
            require(saved['base_version'] == 32, saved)
        # The editor closed its connection; another client commits the move.
        with connect(endpoint) as other:
            moved = rpc(other, 'apply', expected_version=32, operations=move_id1())
            require(moved['version'] == 33, moved)
            rpc(other, 'compact')
    with Service(run / 'preview-restarted', run / 'preview-db') as service:
        endpoint = service.ready()
        with connect(endpoint) as sock:
            status = rpc(sock, 'status')
            require(status['version'] == 33 and status['draft']['state'] == 'valid', status)
            require(status['draft']['base_version'] == 32, status)
            view = rpc(sock, 'open_view')['view']
            try:
                for window in windows:
                    checked(rpc(sock, 'intersect', view=view, window=window), committed, 33, window)
                    preview = rpc(sock, 'preview_draft', window=window)
                    require(preview['base_version'] == 32, preview)
                    checked(preview, previewed, 33, window)
            finally:
                rpc(sock, 'close_view', view=view)
            # Only the preview contains the first batch: the new IDs are
            # invisible to committed queries but present in the preview.
            require(1024 not in net_scan(sock)['ids'], 'committed view sees draft inserts')
            require(1024 in rpc(sock, 'preview_draft', window=ALL)['ids'], 'preview lost draft')
    report['preview'] = {'windows': len(windows), 'draft_publishable': True}

    # Copy two: the batch moving ID 126 and deleting ID 0 intersects the
    # draft (ID 126), commits in full and durably invalidates the draft.
    conflict_batch = [delete(126), insert(126, [2, 0, 2, 0]), delete(0)]
    conflicted = replay(dict(original), conflict_batch)
    restored = replay(dict(conflicted), [delete(126), insert(126, original[126])])
    with Service(run / 'conflict-first', run / 'conflict-db') as service:
        endpoint = service.ready()
        with connect(endpoint) as editor:
            preload(editor, data)
            rpc(editor, 'save_draft', expected_version=32, operations=first)
            committed_batch = rpc(editor, 'apply', expected_version=32, operations=conflict_batch)
            require(committed_batch['version'] == 33, committed_batch)
            status = rpc(editor, 'status')
            require(status['version'] == 33 and status['draft']['state'] == 'invalid', status)
            checked(net_scan(editor), conflicted, 33, ALL)
            expect_error(editor, 'conflict', 'preview_draft', window=ALL)
            expect_error(editor, 'conflict', 'publish_draft', expected_version=33)
            # Even with ID 126 back at its original rectangle, plus one
            # compaction and a restart, the invalidated draft stays
            # unpublishable and can only be discarded.
            moved_back = rpc(editor, 'apply', expected_version=33,
                             operations=[delete(126), insert(126, original[126])])
            require(moved_back['version'] == 34, moved_back)
            rpc(editor, 'compact')
    with Service(run / 'conflict-restarted', run / 'conflict-db') as service:
        endpoint = service.ready()
        with connect(endpoint) as sock:
            status = rpc(sock, 'status')
            require(status['version'] == 34 and status['draft']['state'] == 'invalid', status)
            expect_error(sock, 'conflict', 'publish_draft', expected_version=34)
            expect_error(sock, 'conflict', 'preview_draft', window=ALL)
            rpc(sock, 'discard_draft')
            require(rpc(sock, 'status')['draft'] is None, 'draft survived discard')
            checked(net_scan(sock), restored, 34, ALL)
    report['conflict'] = {'batch_committed': True, 'draft_publishable': False,
                          'id0_deleted': 0 not in restored,
                          'id126_restored': restored[126] == original[126]}
    return report


def online_round(run, data, use_draft):
    run.mkdir()
    first = data['stages'][0]['batches'][0]
    original = {op['id']: op['rect'] for op in data['initial']}
    committed33 = replay(dict(original), move_id1())
    committed34 = replay(dict(committed33), first)
    with Service(run / 'svc', run / 'db', 'read_root', memory_mib=MEMORY_MIB) as service:
        endpoint = service.ready()
        with connect(endpoint) as setup:
            preload(setup, data)
            if use_draft:
                rpc(setup, 'save_draft', expected_version=32, operations=first)
            moved = rpc(setup, 'apply', expected_version=32, operations=move_id1())
            require(moved['version'] == 33, moved)
        with ExitStack() as clients:
            reader = clients.enter_context(connect(endpoint))
            publisher = clients.enter_context(connect(endpoint))
            fresh = clients.enter_context(connect(endpoint))
            view = rpc(reader, 'open_view')['view']
            (service.run / 'armed').touch()
            send(reader, {'cmd': 'intersect', 'view': view, 'window': ALL})
            service.barrier()  # the reader is paused inside actual page reads
            start = time.monotonic()
            if use_draft:
                preview = rpc(publisher, 'preview_draft', window=ALL)
                checked(preview, committed34, 33, ALL)
                published = rpc(publisher, 'publish_draft', expected_version=33)
            else:
                published = rpc(publisher, 'apply', expected_version=33, operations=first)
            require(published['version'] == 34, published)
            fresh_view = rpc(fresh, 'open_view')['view']
            checked(rpc(fresh, 'intersect', view=fresh_view, window=ALL), committed34, 34, ALL)
            rpc(fresh, 'close_view', view=fresh_view)
            paused_seconds = time.monotonic() - start
            # Everything above finished before the pause was released.
            (service.run / 'release').touch()
            result = receive(reader)
            require(result.get('ok') is True, result)
            checked(result, committed33, 33, ALL)
            rpc(reader, 'close_view', view=view)
    return {'paused_phase_seconds': paused_seconds, 'pre_release_operations': 4}


def online_progress(run, data):
    run.mkdir(parents=True, exist_ok=True)
    rounds = []
    for i in range(4):
        for side, use_draft in (('draft', True), ('frozen-control', False)):
            outcome = online_round(run / f'round-{i}-{side}', data, use_draft)
            rounds.append({'round': i, 'warmup': i == 0, 'side': side, **outcome})
    measured = [r for r in rounds if not r['warmup']]
    require(len(measured) == 6 and all(r['pre_release_operations'] == 4 for r in measured), rounds)
    return {'rounds': rounds, 'cpu': CPUS, 'memory_mib': MEMORY_MIB,
            'judgement': 'operations completed and results returned before the pause was released'}


def recovery(run, data):
    run.mkdir(parents=True, exist_ok=True)
    first = data['stages'][0]['batches'][0]
    second = data['stages'][0]['batches'][1]
    original = {op['id']: op['rect'] for op in data['initial']}
    committed33 = replay(dict(original), move_id1())
    committed34 = replay(dict(committed33), first)
    committed35 = replay(dict(committed34), second)
    outcomes = {}
    for hook in ('save_partial', 'save_after_durable', 'publish_before_root', 'publish_after_root'):
        data_dir = run / hook
        saving = hook.startswith('save')
        durable = hook.endswith(('after_durable', 'after_root'))
        with Service(run / (hook + '-crash'), data_dir, hook, memory_mib=MEMORY_MIB) as service:
            with connect(service.ready()) as sock:
                preload(sock, data)
                if not saving:
                    rpc(sock, 'save_draft', expected_version=32, operations=first)
                    moved = rpc(sock, 'apply', expected_version=32, operations=move_id1())
                    require(moved['version'] == 33, moved)
                (service.run / 'armed').touch()
                if saving:
                    send(sock, {'cmd': 'save_draft', 'expected_version': 32, 'operations': first})
                else:
                    send(sock, {'cmd': 'publish_draft', 'expected_version': 33})
                service.barrier()
                service.kill()
                try:
                    receive(sock)
                    raise AssertionError('killed service answered')
                except (EOFError, ConnectionResetError):
                    pass
        with Service(run / (hook + '-restarted'), data_dir, memory_mib=MEMORY_MIB) as service:
            with connect(service.ready()) as sock:
                status = rpc(sock, 'status')
                if saving:
                    require(status['version'] == 32, status)
                    checked(net_scan(sock), original, 32, ALL)
                    if durable:
                        draft = status['draft']
                        require(draft['state'] == 'valid' and draft['base_version'] == 32, status)
                        checked(rpc(sock, 'preview_draft', window=ALL),
                                replay(dict(original), first), 32, ALL)
                    else:
                        require(status['draft'] is None and not (data_dir / 'DRAFT').exists()
                                and not (data_dir / 'DRAFT.pending').exists(), status)
                elif durable:
                    require(status['version'] == 34 and status['draft'] is None, status)
                    checked(net_scan(sock), committed34, 34, ALL)
                    # Recovered to version 34: the workload's second batch
                    # commits as version 35 and survives another restart.
                    continued = rpc(sock, 'apply', expected_version=34, operations=second)
                    require(continued['version'] == 35, continued)
                else:
                    require(status['version'] == 33, status)
                    require(status['draft']['state'] == 'valid', status)
                    checked(net_scan(sock), committed33, 33, ALL)
                    published = rpc(sock, 'publish_draft', expected_version=33)
                    require(published['version'] == 34, published)
                    checked(net_scan(sock), committed34, 34, ALL)
        if hook == 'publish_after_root':
            with Service(run / (hook + '-again'), data_dir, memory_mib=MEMORY_MIB) as service:
                with connect(service.ready()) as sock:
                    status = rpc(sock, 'status')
                    require(status['version'] == 35 and status['draft'] is None, status)
                    checked(net_scan(sock), committed35, 35, ALL)
        outcomes[hook] = 'durable' if durable else 'clean'
    return outcomes


def draft_scenarios(run, data):
    run.mkdir()
    return {'preview_and_conflict': preview_and_conflict(run / 'preview-conflict', data),
            'online_progress': online_progress(run / 'online', data),
            'recovery': recovery(run / 'recovery', data),
            'limits': {'cpu': CPUS, 'memory_mib': MEMORY_MIB},
            'environment_note': 'services inherit the two-CPU process affinity and a 2048 MiB '
                                'RLIMIT_AS; each round starts from an empty directory'}
