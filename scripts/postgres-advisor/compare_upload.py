"""Compare native PG19 with baseline upload advice for one approved canonical query."""

import argparse
from hashlib import sha256
import os
from pathlib import Path
import signal
import subprocess

from benchmark_inputs import load
from comparison_inputs import PACKS, QUERIES, verify, verify_reload
from comparison_replay import compare
from pg19 import fixture
from web_check import advisor, save, write_bytes

ERRORS = (ValueError, KeyError, TypeError, OSError, RuntimeError, subprocess.SubprocessError)
INTERRUPTS = (KeyboardInterrupt, SystemExit)


def execute(output, verified, evidence):
    lifecycle = fixture.Lifecycle()
    try:
        with fixture.cluster(verified.prefix, lifecycle=lifecycle, client_timeout=60, data_parent=output) as psql:
            snapshot = load(psql, verified.case, verified.files, verified.tools['duckdb'], scratch_dir=output)
            write_bytes(output / 'reload-catalog.json', snapshot)
            evidence['reload_catalog_sha256'] = sha256(snapshot).hexdigest()
            evidence['reload_counts'] = verify_reload(psql, snapshot, verified)
            save(output / 'evidence.json', evidence)
            failure = None
            with advisor(verified.tools['advisor']) as address:
                try:
                    compare(psql, output, address, verified, evidence)
                except ERRORS + INTERRUPTS as error:
                    failure = error
            evidence['advisor_stopped'] = True
            if failure is not None:
                raise failure
    finally:
        evidence['postgres_stopped_and_scratch_removed'] = lifecycle.shutdown_seconds is not None


def run(args):
    fixture.local_only()
    os.umask(0o077)
    verified = verify(args.pack, args.case, args.output)
    args.output.mkdir(mode=0o700)
    save(args.output / 'workload.json', verified.record)
    if not args.execute:
        return 0

    evidence = dict(verified.record, status='incomplete', advisor_stopped=False,
                    postgres_stopped_and_scratch_removed=False)
    receipt = args.output / 'evidence.json'
    save(receipt, evidence)
    try:
        write_bytes(args.output / 'catalog.json', verified.catalog)
        write_bytes(args.output / 'original.sql', verified.case.sql.encode())
        execute(args.output, verified, evidence)
        if not (evidence['advisor_stopped'] and evidence['postgres_stopped_and_scratch_removed']):
            raise RuntimeError('service cleanup not verified')
        evidence['status'] = 'ok'
    except INTERRUPTS:
        evidence['status'] = 'interrupted'
        raise
    except ERRORS as error:
        evidence.update(status='failed', error=str(error))
        raise
    finally:
        save(receipt, evidence)
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--pack', required=True, choices=PACKS, action='append')
    parser.add_argument('--case', required=True, action='append', help='one exact canonical query ID in the pack')
    parser.add_argument('--output', required=True, type=Path, help='new absolute path in a private directory')
    parser.add_argument('--execute', action='store_true', help='run replay after verifying approved inputs')
    args = parser.parse_args(argv)
    if len(args.pack) != 1 or len(args.case) != 1:
        parser.error('--pack and --case must each appear exactly once')
    args.pack, = args.pack
    args.case, = args.case
    if args.case not in QUERIES[PACKS[args.pack][0]]:
        parser.error('case must be one of the exact canonical query IDs for this pack')

    def interrupt(signum, _frame):
        raise SystemExit(128 + signum)

    previous = signal.signal(signal.SIGTERM, interrupt)
    try:
        return run(args)
    except ERRORS as error:
        parser.exit(1, f'{error}\n')
    finally:
        signal.signal(signal.SIGTERM, previous)


if __name__ == '__main__':
    raise SystemExit(main())
