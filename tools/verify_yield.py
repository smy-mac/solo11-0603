#!/usr/bin/env python3
"""End-to-end verifier for the yielding-compaction task.

Runs the existing baseline suite plus the new compaction-yield regression,
then executes one warmup and three formal rounds of the fixed seed-43127
staged workload (one writer + two snapshot clients, three independent
compactions paused inside their full-tree reads at stages 4/8/12). Each
formal round must satisfy the event-ordering and query contract and the
sampled data-directory logical-file peak must stay at or below 5 MiB; the
space constraint is judged by the maximum over the three formal rounds.
Finally it exercises SIGKILL/restart at the three durability boundaries on
independent data copies.

The final stdout line is a single ``systems-yield-v1`` JSON report.
"""
import json
import os
import py_compile
import re
import signal
import statistics
import subprocess
import sys
import tempfile
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tools._harness import PYTHON, require
from tools._workload import plan
from tools._yield_workload import (SPACE_LIMIT_BYTES, recovery_boundary_run,
                                   yield_round_run)
import tools.verify_baseline as baseline

YIELD_CASES = {
    'test_full_plan_yield_three_compactions_and_reclaim':
        'full seed workload: paused compaction read admits four batches, catches up to new generations, old snapshot stays stable and reclaims',
    'test_failed_checkpoint_after_raced_edits_preserves_and_retries':
        'checkpoint write failure before publication keeps confirmed edits and permits compaction retry',
    'test_fixed_workload_service_round_contract_and_space':
        'loopback service round: ordering, 96 queries, generation switches and 5 MiB peak',
    'test_three_sigkill_boundaries_on_independent_copies':
        'SIGKILL and reopen after confirmed edits / before / after compaction effect',
}


def run_yield_tests(work, report):
    command = [PYTHON, '-B', str(ROOT / 'tests' / 'test_compaction_yield.py')]
    result = {'command': command}
    stdout_path, stderr_path = work / 'yield-tests.stdout', work / 'yield-tests.stderr'
    with stdout_path.open('wb') as out, stderr_path.open('wb') as err:
        test = subprocess.Popen(command, cwd=ROOT, stdout=out, stderr=err, start_new_session=True)
        try:
            result['exit'] = test.wait(timeout=300)
        except BaseException:
            try:
                os.killpg(test.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            result['exit'] = test.wait(timeout=10)
            raise
        finally:
            result['stdout'] = stdout_path.read_text()
            result['stderr'] = stderr_path.read_text()
    for case, description in YIELD_CASES.items():
        passed = re.search(r'^' + case + r' \(.*?\) \.\.\. ok$', result['stderr'], re.M) is not None
        report['checks'].append({'name': description, 'passed': passed,
                                  'suite': 'test_compaction_yield', 'case': case})
    report['yield_tests'] = {k: v for k, v in result.items() if k not in ('stdout', 'stderr')}
    report['yield_tests']['stdout_tail'] = result['stdout'][-2000:]
    report['yield_tests']['stderr_tail'] = result['stderr'][-4000:]
    require(result['exit'] == 0 and all(
        check['passed'] for check in report['checks']
        if check.get('suite') == 'test_compaction_yield'), 'yield regression suite failed')


def alarm(*_):
    raise TimeoutError('yield verifier deadline exceeded')


def main():
    data = plan()
    report = {
        'kind': 'systems-yield-v1',
        'command': ['python3', '-B', 'tools/verify_yield.py'],
        'task': 'yielding compaction write stall with recoverable new generations and 5 MiB peak',
        'workload': {'seed': 43127, 'preloaded_rectangles': 1024, 'stages': 12,
                     'edit_batches': 48, 'window_queries': 96,
                     'compaction_stages': [4, 8, 12], 'warmup': 1, 'repetitions': 3,
                     'space_limit_bytes': SPACE_LIMIT_BYTES},
        'checks': [], 'rounds': [], 'recovery': [], 'measurements': [],
        'scope': 'peak is the max sampled sum of regular-file logical lengths '
                 'in each round data directory, from preload through old-view release; '
                 'the constraint is the maximum over the three formal rounds',
    }
    signal.signal(signal.SIGALRM, alarm)
    signal.alarm(900)
    try:
        report['environment'] = baseline.environment()
        with tempfile.TemporaryDirectory(prefix='drt-yield-') as directory:
            work = Path(directory)
            sources = sorted(path for folder in ('durable_rectangle_tree', 'tests', 'tools')
                             for path in (ROOT / folder).glob('*.py'))
            for i, path in enumerate(sources):
                py_compile.compile(str(path), cfile=str(work / f'yield-{i}.pyc'), doraise=True)
            report['build'] = {'compiler': 'stdlib py_compile',
                               'sources': [str(p.relative_to(ROOT)) for p in sources]}

            # Existing baseline suite and its nine documented cases.
            baseline.run_tests(work, report)
            # New concurrency / recovery regression suite.
            run_yield_tests(work, report)

            for i in range(4):
                round_report = yield_round_run(work / f'round-{i}', data)
                report['rounds'].append({'warmup': i == 0, **round_report})

            formal = report['rounds'][1:]
            require(len(formal) == 3, 'expected three formal rounds')
            require(all(r['successful_batches'] == 48 and r['query_samples'] == 96
                        and r['space_within_limit'] and r['pid'] > 0
                        for r in formal), 'formal round failed the contract')
            peak_max = max(r['peak_logical_bytes'] for r in formal)
            peak_warmup = report['rounds'][0]['peak_logical_bytes']
            require(peak_max <= SPACE_LIMIT_BYTES,
                    {'formal_peak_max': peak_max, 'limit': SPACE_LIMIT_BYTES})
            report['space'] = {
                'limit_bytes': SPACE_LIMIT_BYTES,
                'warmup_peak_bytes': peak_warmup,
                'formal_peak_bytes': [r['peak_logical_bytes'] for r in formal],
                'formal_peak_max_bytes': peak_max,
                'within_limit': True,
                'max_peak_parts': max((r['peak_parts'] for r in formal),
                                      key=lambda parts: sum(parts.values())),
            }

            recovery_work = work / 'recovery-copies'
            recovery_work.mkdir()
            for boundary in ('edits_confirmed', 'before_effective', 'after_effective'):
                report['recovery'].append(recovery_boundary_run(recovery_work, data, boundary))
            require(all(item.get('passed') for item in report['recovery']),
                    'recovery boundary failed')

            report['measurements'] = [
                {'name': 'throughput', 'unit': 'batches/s',
                 'value': statistics.median(r['batches_per_second'] for r in formal)},
                {'name': 'peak_rss', 'unit': 'KiB',
                 'value': max(r['peak_rss_KiB'] for r in formal)},
                {'name': 'peak_logical_space', 'unit': 'bytes', 'value': peak_max},
            ]
            report['checks'].extend([
                {'name': 'one warmup and three formal rounds satisfy event ordering, '
                         '48 successful batches and 96 queries', 'passed': True},
                {'name': f'max formal data-directory peak {peak_max} bytes <= 5 MiB',
                 'passed': True},
                {'name': 'three independent-copy SIGKILL boundaries recover all confirmed edits',
                 'passed': True},
                {'name': 'post-release reclamation allows the next edit and compaction',
                 'passed': True},
            ])
            report['exit'] = 0
    except BaseException:
        report['checks'].append({'name': 'complete yield verification', 'passed': False})
        report['traceback'] = traceback.format_exc()
        report['exit'] = 1
    finally:
        signal.alarm(0)
        print(json.dumps(report, separators=(',', ':'), allow_nan=False), flush=True)
    return report['exit']


if __name__ == '__main__':
    sys.exit(main())
