"""Run only the pinned JOB 1a and TPC-H SF0.1 Q3 comparisons in F1."""

import argparse
from collections import Counter
from dataclasses import asdict
import fcntl
import json
import os
from pathlib import Path
import platform
import shutil
import signal
from statistics import median
import subprocess
import tempfile

from benchmark_inputs import HERE, advise, cases, digest, fixture, inputs, load
from benchmark_plans import attempt, shape, variants


class BuildActive(RuntimeError):
    pass


def idle():
    status = subprocess.run(['pgrep', '-r', 'R,S,D', '-x', 'cargo|rustc|clippy-driver|cc1|cc1plus'],
                            stdout=subprocess.DEVNULL).returncode
    if status != 1:
        raise BuildActive('build detected or idle check failed')


def save(path, value):
    with tempfile.NamedTemporaryFile('w', dir=path.parent, delete=False) as stream:
        json.dump(value, stream, indent=2, allow_nan=False)
        stream.write('\n')
    os.replace(stream.name, path)


def summarize(rounds, names):
    paired = [r for r in rounds if all(r[n]['status'] == 'ok' for n in names)]
    summary = {'matched_rounds': len(paired), 'medians': {},
               'planning_time_comparable': False,
               'planning_time_note': 'Only hinted arms emit pg_hint_plan debug notices.'}
    if len(paired) >= 5:
        for name in names:
            stats = {key: median(r[name]['explain'][key] for r in paired)
                     for key in ('Planning Time', 'Execution Time')}
            summary['medians'][name] = stats
            native = summary['medians']['native']['Execution Time']
            stats['regression_over_10pct'] = stats['Execution Time'] > native * 1.1
    return summary


def compare(case, response, trials, run, checkpoint):
    if trials < 5:
        raise ValueError('at least five trials required')
    arms = variants(case, response)
    skipped = {name: 'missing hints' for name, hints in arms.items() if hints is None}
    if response['physical']['status'] != 'selected':
        skipped['fixed'] = response['physical']['status']
    names = [n for n in arms if n not in skipped]
    report = {'arms': arms, 'skipped': skipped, 'checks': {}, 'rounds': [],
              'control': case.suite == 'tpch', 'status': 'incomplete'}
    plans = {}
    counts = Counter()
    report['counts'] = counts
    for phase in ('plan', 'verify', 'warmup'):
        batch = report['checks'][phase] = {}
        for name in names:
            record = batch[name] = run(arms[name], phase, None)
            counts[record['status']] += 1
            if phase == 'plan' and record['status'] == 'ok':
                plans[name] = shape(record['explain']['Plan'])
        checkpoint(report)
        if any(r['status'] != 'ok' for r in batch.values()):
            report['status'] = 'failed_checks'
            return report
    if len(names) == 1:
        report['status'] = 'skipped'
        return report
    report['same_as_native'] = {n: plans[n] == plans['native'] for n in names[1:]}
    for i in range(trials):
        batch = {}
        report['rounds'].append(batch)
        start = i % len(names)
        for name in names[start:] + names[:start]:
            record = batch[name] = run(arms[name], 'trial', plans[name])
            counts[record['status']] += 1
            checkpoint(report)
    report.update(summarize(report['rounds'], names))
    expected = ['native', 'leading'] if report['control'] else ['native', 'leading', 'fixed']
    report['status'] = 'ok' if names == expected and report['matched_rounds'] == trials else 'partial'
    return report


def execute(args, case, files, folder):
    with fixture.cluster(args.prefix, client_timeout=60) as psql:
        snapshot = load(psql, case, files, args.duckdb)
        (folder / 'catalog.json').write_bytes(snapshot)
        response = advise(args.advisor, case, snapshot)
        save(folder / 'advice.json', response)

        def run(hints, phase, planned):
            idle()
            record = attempt(psql, args.library, case, hints, phase, planned)
            idle()
            return record

        settings, = psql('SELECT json_object_agg(name, setting) FROM pg_settings;')
        report = compare(case, response, args.trials, run, lambda r: save(folder / 'progress.json', r))
        report['settings'] = json.loads(settings)
        return report


def identity(args, workload):
    binaries = [args.library, args.advisor, args.duckdb,
                *(args.prefix / 'bin' / n for n in ('postgres', 'psql', 'initdb', 'pg_isready'))]
    sources = [*HERE.glob('benchmark*.py'), HERE / 'pg19/fixture.py', HERE / 'export.sql']
    return {'revision': fixture.run('git', '-C', fixture.REPO, 'rev-parse', 'HEAD', capture=True).strip(),
            'host': platform.node(), 'affinity': sorted(os.sched_getaffinity(0)),
            'trials': args.trials, 'python': platform.python_version(), 'postgres': '19.0',
            'workload': [asdict(c) for c in workload],
            'sha256': {str(path): digest(path) for path in binaries + sources}}


def manifest(out, current, resume):
    path = out / 'manifest.json'
    if resume:
        if json.loads(path.read_bytes()) != current:
            raise ValueError('resume identity changed; use a new output directory')
    else:
        save(path, current)
    return digest(path)


def completed(out, suite, run_id):
    path = out / f'{suite}.json'
    if not path.exists():
        return False
    entry = json.loads(path.read_bytes())
    if entry['run_id'] != run_id or entry['suite'] != suite:
        raise ValueError('wrong checkpoint identity')
    folder = out / entry['folder']
    if folder.resolve().parent != out or not folder.name.startswith(suite + '-'):
        raise ValueError('wrong attempt directory')
    for name in ('catalog.json', 'advice.json', 'report.json'):
        if digest(folder / name) != entry['sha256'][name]:
            raise ValueError(f'changed checkpoint: {name}')
    return True


def run_cases(args, workload, files, run_id):
    ok = True
    for case in workload:
        if completed(args.output, case.suite, run_id):
            continue
        folder = Path(tempfile.mkdtemp(prefix=case.suite + '-', dir=args.output))
        try:
            report = execute(args, case, files[case.suite], folder)
        except (subprocess.TimeoutExpired, TimeoutError) as error:
            report = {'status': 'timeout', 'error': str(error)}
        except (OSError, subprocess.CalledProcessError, ValueError, KeyError, BuildActive) as error:
            report = {'status': 'error', 'error': str(error)}
            if isinstance(error, BuildActive):
                save(folder / 'report.json', report)
                raise
        save(folder / 'report.json', report)
        print(case.suite, report['status'], folder, flush=True)
        if report['status'] != 'ok':
            ok = False
            continue
        hashes = {name: digest(folder / name) for name in ('catalog.json', 'advice.json', 'report.json')}
        entry = {'run_id': run_id, 'suite': case.suite, 'folder': folder.name, 'sha256': hashes}
        save(args.output / f'{case.suite}.json', entry)
    return ok


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    for name in ('prefix', 'library', 'advisor', 'cache', 'output'):
        parser.add_argument('--' + name, type=Path, required=True)
    parser.add_argument('--trials', type=int, default=6)
    parser.add_argument('--resume', action='store_true')
    parser.add_argument('--execute', action='store_true', required=True)
    args = parser.parse_args()
    if args.trials < 5:
        parser.error('at least five trials required')
    fixture.local_only()
    os.umask(0o077)
    args.prefix = args.prefix.resolve(strict=True)
    args.library = args.library.resolve(strict=True)
    args.advisor = args.advisor.resolve(strict=True)
    args.cache = args.cache.resolve(strict=True)
    duckdb = shutil.which('duckdb')
    if not duckdb:
        parser.error('DuckDB CLI required')
    args.duckdb = Path(duckdb).resolve()
    out = args.output = fixture.external_path(args.output)
    if any(out.is_relative_to(p) for p in (fixture.build_source(args.prefix), args.prefix, args.cache)):
        parser.error('keep output outside source, install and cache')
    fixture.require_version(args.prefix / 'bin')
    idle()
    workload = list(cases())
    files = {case.suite: inputs(args.cache, case) for case in workload}
    if not args.resume:
        out.mkdir(mode=0o700)
    if out.stat().st_uid != os.geteuid() or out.stat().st_mode & 0o077:
        parser.error('expected private output owned by current user')

    def terminate(signum, frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)
    with (out / '.lock').open('x' if not args.resume else 'r') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run_id = manifest(out, identity(args, workload), args.resume)
        return 0 if run_cases(args, workload, files, run_id) else 1


if __name__ == '__main__':
    raise SystemExit(main())
