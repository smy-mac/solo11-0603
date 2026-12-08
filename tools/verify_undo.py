#!/usr/bin/env python3
"""Executable batch-undo regression for the durable rectangle tree.

Covers, with the fixed seed-43127 payload:

1. The full staged workload (1024 rectangles, 48 edit batches, 96 window
   queries, 3 compactions), directory reopen -> version 80; undo of version
   64 rejected (outside the 16-version window), undo of 66 rejected (later
   edit touched id 1158 at version 74), undo of 65 succeeds -> version 81;
   independent oracle checks over ALL and the 48 fixed windows; targeted
   reappear/move-back/later-edit-visible assertions; a post-undo edit that
   survives another reopen.
2. Online three-client choreography (writer, paused version-80 old reader,
   new version-81 reader): 1 warmup + 3 formal rounds from empty directories,
   every round enforcing event order and exact query results.
3. Crash recovery on independent copies at the two undo durability
   boundaries (before ROOT publication -> version 80 and target still
   undoable; after ROOT publication but before the reply -> version 81,
   undone and the same target refuses again), with window preservation and
   continued normal edits.

Exit code 0 only when every recorded check passes.  The final stdout line is
the JSON report; harness diagnostics may precede it.
"""
import json
import shutil
import signal
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from durable_rectangle_tree.__main__ import receive, send  # noqa: E402
from tools._harness import ALL, Service, connect, insert, oracle, require, rpc  # noqa: E402
from tools._undo import (BATCH65_IDS, CRASH_EDIT_ID, CRASH_EDIT_RECT,
                          DATA, EXPECTED_V81, EXPECTED_V82, FIXED_WINDOWS,
                          NEW_EDIT_ID, NEW_EDIT_RECT, OPS_AT, STATES, call,
                          check, build_v80, contact_windows, environment_report,
                          now_ns, query_all_windows)

ALL_IDS_V80 = oracle(STATES[80], ALL)
ALL_IDS_V81 = oracle(EXPECTED_V81, ALL)


def batch_id_table():
    return {version: sorted({op['id'] for op in ops}) for version, ops in OPS_AT.items()}


BATCH_IDS = batch_id_table()
TOUCH_VERSIONS = {}
for version, ids in BATCH_IDS.items():
    for key in ids:
        TOUCH_VERSIONS.setdefault(key, []).append(version)


def expected_window(current, undo_records=None):
    """Independent eligibility table matching Index.undo_window's shape."""
    undo_records = undo_records or {}
    touches = {key: list(versions) for key, versions in TOUCH_VERSIONS.items()}
    for version, (_, ids) in undo_records.items():
        for key in ids:
            touches.setdefault(key, []).append(version)
    lowest = max(1, current - 16 + 1)
    entries = []
    for version in range(lowest, current + 1):
        if version in undo_records:
            target, ids = undo_records[version]
            entries.append({'version': version, 'kind': 'undo', 'target_version': target,
                           'undoable': False, 'reason': 'undo_batch', 'blocked_by': []})
            continue
        ids = BATCH_IDS.get(version)
        if ids is None:
            entries.append({'version': version, 'kind': 'unknown', 'target_version': None,
                            'undoable': False, 'reason': 'no_record', 'blocked_by': []})
            continue
        blocked = {}
        for key in ids:
            later = [v for v in touches.get(key, []) if version < v <= current]
            if later:
                blocked[key] = sorted(set(later))
        if blocked:
            entries.append({'version': version, 'kind': 'edit', 'target_version': None,
                            'undoable': False, 'reason': 'id_touched',
                            'blocked_by': sorted({v for vs in blocked.values() for v in vs})})
        else:
            entries.append({'version': version, 'kind': 'edit', 'target_version': None,
                            'undoable': True, 'reason': None, 'blocked_by': []})
    return {'version': current, 'lower': lowest, 'entries': entries}


def compare_window(checks, actual, expected, prefix):
    require(actual['version'] == expected['version'], (actual, expected))
    require(actual['lower'] == expected['lower'], (actual, expected))
    a_entries = {e['version']: e for e in actual['entries']}
    check(checks, f'{prefix}: window covers exactly versions {expected["lower"]}..{expected["version"]}',
          [e['version'] for e in actual['entries']] == list(range(expected['lower'], expected['version'] + 1)),
          [e['version'] for e in actual['entries']])
    for want in expected['entries']:
        got = a_entries.get(want['version'])
        ok = (got is not None and got['kind'] == want['kind']
              and got['undoable'] == want['undoable'] and got['reason'] == want['reason']
              and got['blocked_by'] == want['blocked_by']
              and got.get('target_version') == want['target_version'])
        check(checks, f'{prefix}: window entry v{want["version"]} '
                      f'{want["kind"]}/{want["reason"]}/blocked={want["blocked_by"]}', ok,
              {'want': want, 'got': got})


def run_seed_phase(work):
    checks = []
    seed = work / 'seed'
    seed.mkdir(parents=True, exist_ok=True)
    db = seed / 'db'

    with Service(seed / 'build', db) as service:
        endpoint = service.ready()
        built = build_v80(endpoint, queries=True)
        check(checks, 'seed build reaches version 80 with exactly 96 window queries',
              built['version'] == 80 and built['queries'] == 96, built)
        check(checks, 'seed build performed three compactions (generation 4)',
              built['generation'] == 4, built)
    check(checks, 'build service exited cleanly', service.code == 0, service.code)

    with Service(seed / 'reopen', db) as service:
        endpoint = service.ready()
        with connect(endpoint) as ctrl:
            status = rpc(ctrl, 'status')
            check(checks, 'reopened directory reports logical version 80',
                  status['version'] == 80 and status['generation'] == 4, status)
            check(checks, 'reopened directory keeps 1024 live objects',
                  status['objects'] == 1024, status)
            check(checks, 'status advertises the 16-version undo window and 80 records',
                  status['undo_window_size'] == 16 and status['undo_records'] == 80, status)

            token = rpc(ctrl, 'open_view')['view']
            try:
                v80_all = rpc(ctrl, 'intersect', view=token, window=ALL)
                check(checks, 'pre-undo v80 ALL result equals independent set',
                      v80_all['version'] == 80 and v80_all['ids'] == ALL_IDS_V80,
                      {'got': len(v80_all['ids']), 'expected': len(ALL_IDS_V80)})
            finally:
                rpc(ctrl, 'close_view', view=token)

            r64 = call(ctrl, 'undo_batch', expected_version=80, target_version=64)
            check(checks, 'undo v64 rejected: outside the 16-version window',
                  r64.get('ok') is False and r64.get('reason') == 'out_of_window', r64)
            r66 = call(ctrl, 'undo_batch', expected_version=80, target_version=66)
            check(checks, 'undo v66 rejected: later edit touched id 1158 at v74',
                  r66.get('ok') is False and r66.get('reason') == 'id_touched'
                  and 74 in r66.get('blocked_by', []), r66)
            rstale = call(ctrl, 'undo_batch', expected_version=79, target_version=65)
            check(checks, 'undo with stale expected version rejected',
                  rstale.get('ok') is False and rstale.get('reason') == 'stale_expected', rstale)

            status = rpc(ctrl, 'status')
            token = rpc(ctrl, 'open_view')['view']
            try:
                unchanged = rpc(ctrl, 'intersect', view=token, window=ALL)
            finally:
                rpc(ctrl, 'close_view', view=token)
            check(checks, 'all rejections leave version 80 and the v80 map unchanged',
                  status['version'] == 80 and unchanged['version'] == 80
                  and unchanged['ids'] == ALL_IDS_V80,
                  {'status_version': status['version'], 'ids': unchanged['ids'][:5]})

            uw80 = rpc(ctrl, 'undo_window')
            compare_window(checks, uw80, expected_window(80), 'seed v80 window')

            r65 = call(ctrl, 'undo_batch', expected_version=80, target_version=65)
            check(checks, 'undo v65 succeeds and produces version 81',
                  r65.get('ok') is True and r65.get('version') == 81
                  and r65.get('target_version') == 65
                  and r65.get('ids') == BATCH65_IDS, r65)
            status = rpc(ctrl, 'status')
            check(checks, 'status after undo reports version 81 and one undo metric',
                  status['version'] == 81 and status.get('undos') == 1, status)

            token = rpc(ctrl, 'open_view')['view']
            try:
                query_all_windows(ctrl, token, EXPECTED_V81, 81, checks, 'seed v81')
                contacts = contact_windows()
                for label in ('corner', 'edge', 'rect'):
                    hit = rpc(ctrl, 'intersect', view=token, window=contacts[label])
                    check(checks, f'v81 edge/corner contact {label} restores id 10',
                          hit['version'] == 81 and contacts['anchor_id'] in hit['ids']
                          and hit['ids'] == sorted(set(hit['ids'])),
                          {'window': contacts[label], 'ids': hit['ids']})
                outside = rpc(ctrl, 'intersect', view=token, window=contacts['outside'])
                check(checks, 'v81 window just outside restored rect excludes id 10',
                      contacts['anchor_id'] not in outside['ids'], outside['ids'])

                for key, label in ((10, 'reappeared delete'), (55, 'reappeared delete'),
                                   (83, 'reappeared delete'), (1120, 'reappeared delete')):
                    rect = STATES[64][key]
                    hit = rpc(ctrl, 'intersect', view=token, window=list(rect))
                    check(checks, f'v81 {label} id {key} back at pre-batch rect {rect}',
                          hit['version'] == 81 and key in hit['ids'], hit['ids'])
                for key in (23, 39, 64, 124):
                    old_rect = STATES[64][key]
                    moved_rect = STATES[65][key]
                    back = rpc(ctrl, 'intersect', view=token, window=list(old_rect))
                    away = rpc(ctrl, 'intersect', view=token, window=list(moved_rect))
                    check(checks, f'v81 moved id {key} returns to original {old_rect}',
                          back['version'] == 81 and key in back['ids'], back['ids'])
                    check(checks, f'v81 moved id {key} no longer at mistaken position {moved_rect}',
                          key not in away['ids'], away['ids'])
                for key in (1152, 1153, 1154, 1155):
                    hit = rpc(ctrl, 'intersect', view=token, window=list(STATES[80][key]))
                    check(checks, f'v81 batch-65 new id {key} is removed',
                          key not in hit['ids'], hit['ids'])
                later = rpc(ctrl, 'intersect', view=token, window=list(STATES[80][1158]))
                check(checks, 'v81 later unrelated edit (id 1158 at v74) remains visible',
                      1158 in later['ids'] and later['version'] == 81, later['ids'])
            finally:
                rpc(ctrl, 'close_view', view=token)

            uw81 = rpc(ctrl, 'undo_window')
            compare_window(checks, uw81,
                           expected_window(81, {81: (65, BATCH65_IDS)}), 'seed v81 window')
            r_undo_undo = call(ctrl, 'undo_batch', expected_version=81, target_version=81)
            check(checks, 'undoing an undo batch is rejected (not_edit_batch)',
                  r_undo_undo.get('ok') is False and r_undo_undo.get('reason') == 'not_edit_batch',
                  r_undo_undo)
            r65_again = call(ctrl, 'undo_batch', expected_version=81, target_version=65)
            check(checks, 'undo of v65 after the undo is refused (window slid)',
                  r65_again.get('ok') is False, r65_again)

            edit_result = rpc(ctrl, 'apply', expected_version=81,
                              operations=[insert(NEW_EDIT_ID, NEW_EDIT_RECT)])
            check(checks, 'one valid edit after v81 commits version 82',
                  edit_result['version'] == 82, edit_result)
    check(checks, 'reopen service exited cleanly', service.code == 0, service.code)

    with Service(seed / 'reopen2', db) as service:
        endpoint = service.ready()
        with connect(endpoint) as ctrl:
            status = rpc(ctrl, 'status')
            check(checks, 'final reopen reports version 82', status['version'] == 82, status)
            token = rpc(ctrl, 'open_view')['view']
            try:
                hit = rpc(ctrl, 'intersect', view=token, window=NEW_EDIT_RECT)
                check(checks, 'post-undo edit is queryable after reopen',
                      hit['version'] == 82 and NEW_EDIT_ID in hit['ids'], hit)
                all_hit = rpc(ctrl, 'intersect', view=token, window=ALL)
                check(checks, 'post-reopen ALL matches independent v82 set',
                      all_hit['version'] == 82 and all_hit['ids'] == oracle(EXPECTED_V82, ALL),
                      {'got': len(all_hit['ids']), 'expected': len(oracle(EXPECTED_V82, ALL))})
            finally:
                rpc(ctrl, 'close_view', view=token)
    check(checks, 'final reopen service exited cleanly', service.code == 0, service.code)
    return {'checks': checks, 'final_version': 82, 'ids_v80': len(ALL_IDS_V80),
            'ids_v81': len(ALL_IDS_V81)}


def online_round(work, index, warmup):
    rdir = work / f'online-{index}'
    rdir.mkdir(parents=True, exist_ok=True)
    db = rdir / 'db'
    svc_dir = rdir / 'svc'
    events = []

    def event(name):
        events.append({'name': name, 'ns': now_ns()})

    with Service(svc_dir, db, 'read_root') as service:
        endpoint = service.ready()
        built = build_v80(endpoint, queries=False)
        require(built['version'] == 80, built)
        writer = connect(endpoint)
        old = connect(endpoint)
        new = connect(endpoint)
        old_box = {}
        thread = None
        try:
            pinned = rpc(old, 'open_view')
            old_token = pinned['view']
            require(pinned['version'] == 80, pinned)

            def old_reader():
                try:
                    send(old, {'cmd': 'intersect', 'view': old_token, 'window': ALL})
                    old_box['response'] = receive(old)
                except BaseException as exc:  # reported via the box
                    old_box['error'] = repr(exc)

            (svc_dir / 'armed').touch()
            thread = threading.Thread(target=old_reader, name='old-view-reader')
            thread.start()
            barrier_deadline = time.monotonic() + 20
            while not (svc_dir / 'arrived').exists():
                if 'error' in old_box or not thread.is_alive():
                    detail = {'old_box': old_box, 'thread_alive': thread.is_alive(),
                              'stderr': (svc_dir / 'stderr').read_text()[-2000:],
                              'stdout': (svc_dir / 'stdout').read_text()[-500:],
                              'files': sorted(p.name for p in svc_dir.iterdir())}
                    raise AssertionError(f'old reader failed before the read barrier: {detail}')
                if time.monotonic() >= barrier_deadline:
                    detail = {'old_box': old_box, 'thread_alive': thread.is_alive(),
                              'stderr': (svc_dir / 'stderr').read_text()[-2000:],
                              'stdout': (svc_dir / 'stdout').read_text()[-500:],
                              'files': sorted(p.name for p in svc_dir.iterdir())}
                    raise TimeoutError(f'private service barrier deadline: {detail}')
                time.sleep(0.005)
            event('old_query_paused_at_root_read')

            undo_started = now_ns()
            undo_response = call(writer, 'undo_batch', expected_version=80, target_version=65)
            undo_ns = now_ns() - undo_started
            event('undo_returned')
            require(undo_response.get('ok') is True and undo_response.get('version') == 81,
                    undo_response)

            new_view = rpc(new, 'open_view')
            require(new_view['version'] == 81, new_view)
            new_token = new_view['view']
            new_all = rpc(new, 'intersect', view=new_token, window=ALL)
            event('new_view_all_returned')
            require(new_all['version'] == 81 and new_all['ids'] == ALL_IDS_V81,
                    {'version': new_all.get('version'), 'ids': new_all.get('ids')[:12]})
            for window in FIXED_WINDOWS:
                hit = rpc(new, 'intersect', view=new_token, window=window)
                require(hit['version'] == 81 and hit['ids'] == oracle(EXPECTED_V81, window),
                        ('new online window', window, hit))
            rpc(new, 'close_view', view=new_token)
            event('new_view_verified_v81')

            release_at = now_ns()
            (svc_dir / 'release').touch()
            event('release_sent')
            thread.join(15)
            require(thread is not None and not thread.is_alive(), 'old reader thread hung')
            require('response' in old_box, old_box)
            old_response = old_box['response']
            event('old_query_returned_v80')
            require(old_response.get('ok') is True, old_response)
            old_result = old_response
            require(old_result['version'] == 80 and old_result['ids'] == ALL_IDS_V80,
                    {'version': old_result.get('version'), 'ids': old_result.get('ids', [])[:12]})
            rpc(old, 'close_view', view=old_token)
        finally:
            if thread is not None and thread.is_alive():
                thread.join(5)
            for sock in (writer, old, new):
                try:
                    sock.close()
                except OSError:
                    pass

    by_name = {e['name']: e['ns'] for e in events}
    order_ok = (by_name['old_query_paused_at_root_read'] < by_name['undo_returned']
                < by_name['new_view_all_returned'] < by_name['new_view_verified_v81']
                < by_name['release_sent'] < by_name['old_query_returned_v80'])
    return {'round': index, 'warmup': warmup, 'events': events,
            'undo_rpc_ns': undo_ns, 'event_order_ok': order_ok,
            'old_result_version': 80, 'new_result_version': 81,
            'old_ids': len(ALL_IDS_V80), 'new_ids': len(ALL_IDS_V81)}


def run_online_phase(work, checks):
    rounds = []
    for index in range(4):
        warmup = index == 0
        label = 'warmup' if warmup else 'formal'
        result = online_round(work, index, warmup)
        checks.append({'name': f'online round {index} ({label}): '
                               'paused v80 reader -> undo v81 -> new view v81 -> resumed old v80',
                       'passed': result['event_order_ok'], 'detail': result})
        require(result['event_order_ok'], result)
        rounds.append(result)
    return {'rounds': rounds,
            'formal_undo_rpc_ms': [round(r['undo_rpc_ns'] / 1e6, 3) for r in rounds[1:]]}


def crash_case(work, base_db, case_name, hook, expected_version, after_publish):
    checks = []
    case = work / case_name
    case.mkdir(parents=True, exist_ok=True)
    db = case / 'db'
    shutil.copytree(base_db, db)
    svc_dir = case / 'svc'

    service = Service(svc_dir, db, hook)
    try:
        endpoint = service.ready()
        with connect(endpoint) as sock:
            status = rpc(sock, 'status')
            check(checks, f'{case_name}: independent copy starts at version 80',
                  status['version'] == 80, status)
            (svc_dir / 'armed').touch()
            send(sock, {'cmd': 'undo_batch', 'expected_version': 80, 'target_version': 65})
            service.barrier()
            service.kill()
            try:
                receive(sock)
                client_error = 'response received after kill'
            except Exception as exc:  # connection reset/EOF/timeout after SIGKILL
                client_error = repr(exc)
        check(checks, f'{case_name}: killed service with SIGKILL at {hook}; client lost the reply',
              service.code == -signal.SIGKILL and client_error is not None,
              {'exit': service.code, 'client_error': client_error})
    finally:
        service.__exit__(None, None, None)

    with Service(case / 'restart', db) as restarted:
        endpoint = restarted.ready()
        with connect(endpoint) as ctrl:
            status = rpc(ctrl, 'status')
            check(checks, f'{case_name}: reopen recovers version {expected_version}',
                  status['version'] == expected_version, status)
            token = rpc(ctrl, 'open_view')['view']
            try:
                all_hit = rpc(ctrl, 'intersect', view=token, window=ALL)
            finally:
                rpc(ctrl, 'close_view', view=token)
            if after_publish:
                check(checks, f'{case_name}: recovered map already has undo v81 effects',
                      all_hit['version'] == 81 and all_hit['ids'] == ALL_IDS_V81,
                      {'version': all_hit['version'], 'count': len(all_hit['ids'])})
                uw = rpc(ctrl, 'undo_window')
                compare_window(checks, uw, expected_window(81, {81: (65, BATCH65_IDS)}),
                               f'{case_name} recovered v81 window')
                again = call(ctrl, 'undo_batch', expected_version=81, target_version=65)
                check(checks, f'{case_name}: the same target cannot be undone after durable undo',
                      again.get('ok') is False, again)
                undo_undo = call(ctrl, 'undo_batch', expected_version=81, target_version=81)
                check(checks, f'{case_name}: undo record itself is not an undo target',
                      undo_undo.get('ok') is False
                      and undo_undo.get('reason') == 'not_edit_batch', undo_undo)
                edit = rpc(ctrl, 'apply', expected_version=81,
                           operations=[insert(CRASH_EDIT_ID, CRASH_EDIT_RECT)])
                check(checks, f'{case_name}: normal edit after recovery commits v82',
                      edit['version'] == 82, edit)
            else:
                check(checks, f'{case_name}: recovered map is still the v80 map',
                      all_hit['version'] == 80 and all_hit['ids'] == ALL_IDS_V80,
                      {'version': all_hit['version'], 'count': len(all_hit['ids'])})
                uw = rpc(ctrl, 'undo_window')
                compare_window(checks, uw, expected_window(80), f'{case_name} recovered v80 window')
                again = call(ctrl, 'undo_batch', expected_version=80, target_version=65)
                check(checks, f'{case_name}: target v65 is still undoable after torn commit recovery',
                      again.get('ok') is True and again.get('version') == 81
                      and again.get('ids') == BATCH65_IDS, again)
                token = rpc(ctrl, 'open_view')['view']
                try:
                    undone = rpc(ctrl, 'intersect', view=token, window=ALL)
                finally:
                    rpc(ctrl, 'close_view', view=token)
                check(checks, f'{case_name}: the recovered-then-performed undo yields v81 oracle',
                      undone['version'] == 81 and undone['ids'] == ALL_IDS_V81,
                      {'version': undone['version'], 'count': len(undone['ids'])})
                edit = rpc(ctrl, 'apply', expected_version=81,
                           operations=[insert(CRASH_EDIT_ID, CRASH_EDIT_RECT)])
                check(checks, f'{case_name}: normal edit after recovery and undo commits v82',
                      edit['version'] == 82, edit)
    check(checks, f'{case_name}: restart service exited cleanly', restarted.code == 0, restarted.code)

    with Service(case / 'reopen2', db) as reopened:
        endpoint = reopened.ready()
        with connect(endpoint) as ctrl:
            status = rpc(ctrl, 'status')
            token = rpc(ctrl, 'open_view')['view']
            try:
                hit = rpc(ctrl, 'intersect', view=token, window=CRASH_EDIT_RECT)
            finally:
                rpc(ctrl, 'close_view', view=token)
            check(checks, f'{case_name}: normal edit survives a further reopen (version 82)',
                  status['version'] == 82 and hit['version'] == 82
                  and CRASH_EDIT_ID in hit['ids'], {'status': status, 'hit': hit})
    check(checks, f'{case_name}: final reopen service exited cleanly', reopened.code == 0, reopened.code)
    return {'checks': checks, 'hook': hook, 'recovered_version': expected_version}


def run_crash_phase(work, checks):
    base = work / 'crash-base'
    base.mkdir(parents=True, exist_ok=True)
    base_db = base / 'db'
    with Service(base / 'svc', base_db) as service:
        endpoint = service.ready()
        built = build_v80(endpoint, queries=False)
        require(built['version'] == 80, built)
    require(service.code == 0, service.code)

    before = crash_case(work, base_db, 'crash-before', 'undo_before_root', 80, False)
    after = crash_case(work, base_db, 'crash-after', 'undo_after_root', 81, True)
    checks.extend(before['checks'])
    checks.extend(after['checks'])
    return {'before_root': {k: v for k, v in before.items() if k != 'checks'},
            'after_root': {k: v for k, v in after.items() if k != 'checks'},
            'check_count': len(before['checks']) + len(after['checks'])}


def alarm(_signum, _frame):
    raise TimeoutError('undo regression deadline exceeded')


def main():
    report = {'kind': 'systems-undo-regression-v1',
              'command': ['python3', '-B', 'tools/verify_undo.py'],
              'seed': 43127, 'window_size': 16, 'checks': [], 'exit': 0}
    signal.signal(signal.SIGALRM, alarm)
    signal.alarm(480)
    work_dir = tempfile.TemporaryDirectory(prefix='drt-undo-')
    work = Path(work_dir.name)
    try:
        report['environment'] = environment_report()
        seed_report = run_seed_phase(work)
        report['seed_phase'] = {k: v for k, v in seed_report.items() if k != 'checks'}
        report['checks'].extend(seed_report['checks'])
        online_checks = []
        report['online_phase'] = run_online_phase(work, online_checks)
        report['checks'].extend(online_checks)
        crash_checks = []
        report['crash_phase'] = run_crash_phase(work, crash_checks)
        report['checks'].extend(crash_checks)
        failed = [c for c in report['checks'] if not c['passed']]
        report['checks_summary'] = {'total': len(report['checks']), 'failed': len(failed)}
        require(not failed, failed[:5])
    except BaseException:
        report['exit'] = 1
        report['traceback'] = traceback.format_exc()
        print(json.dumps(report, separators=(',', ':'), allow_nan=False), flush=True)
        return 1
    finally:
        signal.alarm(0)
        work_dir.cleanup()
    print(json.dumps(report, separators=(',', ':'), allow_nan=False), flush=True)
    return 0


if __name__ == '__main__':
    sys.exit(main())
