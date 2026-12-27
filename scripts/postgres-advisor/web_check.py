"""Check copied optd HTTP upload advice on a fresh, socket-only PG19 fixture."""

import argparse
from collections import Counter
from contextlib import contextmanager
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import re
import select
import signal
import subprocess
import tempfile

from benchmark_inputs import EXPORT, cases, digest, inputs, load
from benchmark_plans import inspect, used_hints, variants
from pg19 import fixture

PROBE = "SELECT e.lookup_id, e.payload FROM probe_event e JOIN probe_lookup l " \
        "ON e.lookup_id = l.id WHERE e.batch = 7;"
PROBE_ROWS = ["10|[SQL NULL]", "10|[SQL NULL]", "10|", "20|twice", "20|twice", "30|once"]
SORTED_PROBE = PROBE.removesuffix(";") + " ORDER BY e.lookup_id, e.payload;"
FALLBACK = "SELECT e.lookup_id, e.payload FROM probe_event e JOIN probe_lookup l " \
           "ON e.lookup_id < l.id WHERE e.batch = 7 AND l.id <= 11 ORDER BY e.lookup_id, e.payload;"
BINDINGS = {"e": "probe_event", "l": "probe_lookup"}
SERIAL_HINT = "Set(max_parallel_workers_per_gather 0)"
EXPLAIN = "EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF, VERBOSE, SETTINGS, FORMAT JSON) "
CONTRARY = """SET LOCAL enable_nestloop=off;
SET LOCAL enable_indexscan=off;
SET LOCAL enable_indexonlyscan=off;
SET LOCAL enable_bitmapscan=off;
"""


def require(condition, message):
    if not condition:
        raise ValueError(message)


def walk(node):
    yield node
    for child in node.get("Plans", []):
        yield from walk(child)


@contextmanager
def atomic_output(path):
    fd, name = tempfile.mkstemp(dir=path.parent)
    os.close(fd)
    staged = Path(name)
    try:
        yield staged
        staged.replace(path)
    finally:
        staged.unlink(missing_ok=True)


def write_bytes(path, value):
    with atomic_output(path) as staged:
        staged.write_bytes(value)


def save(path, value):
    write_bytes(path, (json.dumps(value, indent=2) + "\n").encode())


def literal(path):
    return "'" + str(path).replace("'", "''") + "'"


@contextmanager
def advisor(binary):
    with subprocess.Popen([binary, "--allow-catalog-upload", "--bind", "127.0.0.1:0"],
                          stderr=subprocess.PIPE) as server:
        try:
            ready, _, _ = select.select([server.stderr], [], [], 10)
            line = os.read(server.stderr.fileno(), 512) if ready else b""
            match = re.fullmatch(rb"planning-only advisor listening on (http://127\.0\.0\.1:[0-9]+)\n", line)
            require(match is not None, "upload advisor did not bind to an ephemeral loopback port")
            yield match[1].decode()
        finally:
            if server.poll() is None:
                server.send_signal(signal.SIGINT)
            try:
                require(server.wait(timeout=35) == 0, "advisor exited unsuccessfully")
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait(timeout=5)
                raise RuntimeError("advisor did not complete shutdown") from None


def post_upload(address, body, response, query, catalog, *, curl="curl"):
    write_bytes(body, b'{"sql":' + json.dumps(query).encode() + b',"catalog":' + catalog + b'}\n')
    with atomic_output(response) as staged:
        return fixture.run(curl, "--disable", "--noproxy", "*", "--max-time", "25", "--silent", "--show-error",
                           "--header", "Content-Type: application/json", "--data-binary", f"@{body}",
                           "--output", staged, "--write-out", "%{http_code}",
                           address + "/api/optimize/upload", capture=True, timeout=30)


def submit(address, folder, query, catalog):
    response = folder / "response.json"
    status = post_upload(address, folder / "request.json", response, query, catalog)
    require(status == "200", f"advisor returned HTTP {status}; see {response}")
    reply = json.loads(response.read_bytes())
    require(reply.get("catalog_version") == "upload-" + hashlib.sha256(catalog).hexdigest()
            and reply.get("original_sql") == query and reply["history"]["enabled"] is False,
            "reply does not belong to the submitted query and catalog")
    return reply


def job_case():
    job = next(cases())
    tables = set(job.bindings.values())
    schema = "\n".join(ddl + ";" for ddl in job.schema.strip().split(";")
                       if ddl.strip() and ddl.split()[2] in tables)
    return replace(job, schema=schema, keys={t: job.keys[t] for t in sorted(tables)},
                   hashes={t: job.hashes[t] for t in sorted(tables)})


def probe_catalog(psql, folder, pageinspect):
    setup = (fixture.HERE / "web_probe_setup.sql").read_text()
    (folder / "setup.sql").write_text(setup)
    psql(setup)
    raw, = psql("\\set export_schema public\n" + EXPORT)
    (folder / "catalog-raw.json").write_text(raw + "\n")
    # Use the pinned pageinspect function without installing it or changing the export script.
    (position, relation), = [(i, r) for i, r in enumerate(json.loads(raw)["relations"])
                             if r["name"] == "probe_lookup"]
    index, = relation["indexes"]
    require(index["name"] == "probe_lookup_pkey", "unexpected measured index")
    catalog, = psql(f"""
        CREATE FUNCTION pg_temp.bt_metap(IN relname text, OUT magic int4, OUT version int4,
            OUT root int8, OUT level int8, OUT fastroot int8, OUT fastlevel int8,
            OUT oldest_xact xid, OUT last_cleanup_num_tuples float8, OUT allequalimage bool)
        AS {literal(pageinspect)}, 'bt_metap' LANGUAGE C STRICT;
        SELECT jsonb_set({literal(raw)}::jsonb, '{{relations,{position},indexes,0,measured_height}}',
                         jsonb_build_object('version', 1, 'fastlevel', fastlevel))
        FROM pg_temp.bt_metap('public.probe_lookup_pkey');
    """)
    return catalog.encode()


def execute(psql, folder, label, query, library=None, *, enabled=True, settings=""):
    sql = "BEGIN READ ONLY;\nSET LOCAL jit=off;\n\\pset null '[SQL NULL]'\n" + settings
    if library is not None:
        state = "on" if enabled else "off"
        sql = (f"LOAD {literal(library)};\n" + sql
               + f"SET LOCAL pg_hint_plan.enable_hint={state};\n"
               "SET LOCAL pg_hint_plan.debug_print=on;\n"
               "SET LOCAL pg_hint_plan.message_level=notice;\n")
    with (folder / f"{label}.stderr").open("wb") as notes:
        *rows, plan = psql(sql + query + "\n" + EXPLAIN + query + "\nROLLBACK;", stderr=notes)
    report, = json.loads(plan)
    save(folder / f"{label}.json", {"rows": rows, "explain": report})
    return rows, report["Plan"], (folder / f"{label}.stderr").read_text()


def check_plan(plan, requested, bindings):
    nodes = list(walk(plan))
    aliases = [node["Alias"] for node in nodes if "Alias" in node]
    missing, workers = inspect(plan, requested, bindings)
    require(not missing and Counter(aliases) == Counter(bindings.keys()),
            f"PG19 did not match directed Leading, scans or joins: {missing}, aliases {aliases}")
    return {"gathers": workers, "parallel_aware": [n["Node Type"] for n in nodes if n["Parallel Aware"]]}


def check_probe(plan):
    require(plan["Node Type"] == "Nested Loop", "probe was not a nested loop")
    outer, inner = plan["Plans"]
    require(outer.get("Alias") == "e" and outer["Parent Relationship"] == "Outer"
            and inner.get("Alias") == "l" and inner["Parent Relationship"] == "Inner"
            and inner["Node Type"] == "Index Scan" and inner["Index Name"] == "probe_lookup_pkey"
            and inner.get("Index Cond") == "(l.id = e.lookup_id)"
            and inner["Actual Loops"] == outer["Actual Rows"] == 8
            and outer["Actual Loops"] == 1,
            "expected a direct outer-key index condition and one inner loop per outer row")


def checked_hints(case, reply):
    hints, physical = reply["hints"], reply["physical"]
    if case.sql == FALLBACK:
        arms = variants(case, reply)
        require(arms["leading"] == hints and arms["fixed"] is None
                and physical["status"] == "unsupported" and physical.get("reason")
                and not {"scope", "plan", "root_unsupported_reason"}.intersection(physical),
                "expected an explicit Leading-only fallback")
        return hints
    scope = "join_subtree" if case.sql == SORTED_PROBE else "full"
    require(physical["status"] == "selected" and physical.get("scope") == scope
            and physical.get("plan"), f"expected selected advice with scope {scope}")
    if scope == "join_subtree":
        reason = physical.get("root_unsupported_reason")
        require(isinstance(reason, str) and reason and physical["plan"]["kind"] == "join",
                "expected a retained join and an unsupported root reason")
    else:
        require("root_unsupported_reason" not in physical, "unexpected unsupported root")
    require(hints and hints[-1] == SERIAL_HINT, "selected advice must request serial execution")
    shape_hints = hints[:-1]
    if case.sql in (PROBE, SORTED_PROBE):
        require(shape_hints == ['Leading(("e" "l"))', 'SeqScan("e")',
                                'IndexScan("l" "probe_lookup_pkey")', 'NestLoop("e" "l")'],
                "unexpected repeated-key probe hints")
    else:
        arms = variants(case, dict(reply, hints=shape_hints))
        require(arms["fixed"] == shape_hints, "expected complete physical advice")
    return shape_hints


def exercise(psql, address, folder, case, catalog, library):
    folder.mkdir(mode=0o700)
    (folder / "catalog.json").write_bytes(catalog)
    (folder / "original.sql").write_bytes(case.sql.encode())
    reply = submit(address, folder, case.sql, catalog)
    shape_hints = checked_hints(case, reply)
    hints = reply["hints"]
    hinted = reply["hinted_sql"]
    require(hinted == "/*+ " + " ".join(hints) + " */\n" + case.sql,
            "returned SQL is not the trusted SELECT plus its allowlisted hint block")
    (folder / "hinted.sql").write_bytes(hinted.encode())
    baseline, _, _ = execute(psql, folder, "original", case.sql)
    actual, plan, notices = execute(psql, folder, "hinted", hinted, library)
    require(Counter(actual) == Counter(baseline) == Counter(case.expected), "result multiset differs")
    require(used_hints(notices, hints), "pg_hint_plan did not report all hints used")
    parallel = check_plan(plan, shape_hints, case.bindings)
    if case.sql != FALLBACK:
        require(not any(parallel.values()), "the serial advisor plan executed with parallelism")
    if case.sql == SORTED_PROBE:
        require(plan["Node Type"] == "Sort" and len(plan["Plans"]) == 1, "expected a sort over the probe")
        check_probe(plan["Plans"][0])
    if case.sql == PROBE:
        check_probe(plan)
        control, enabled_plan, enabled_notes = execute(psql, folder, "contrary-enabled", hinted, library,
                                                       settings=CONTRARY)
        ignored, ignored_plan, ignored_notes = execute(psql, folder, "contrary-disabled", hinted, library,
                                                       enabled=False, settings=CONTRARY)
        require(Counter(control) == Counter(ignored) == Counter(case.expected), "control results differ")
        require(not any(check_plan(enabled_plan, shape_hints, case.bindings).values()),
                "negative-control pair did not use a serial plan with hints enabled")
        check_probe(enabled_plan)
        require(used_hints(enabled_notes, hints) and not used_hints(ignored_notes, hints)
                and inspect(ignored_plan, shape_hints, case.bindings)[0],
                "negative control did not distinguish applied advice from ignored advice")
    save(folder / "verified.json", {"physical": reply["physical"]["status"], "rows": len(actual),
                                    "scope": reply["physical"].get("scope"), "parallel": parallel})
    print(f"Verified {folder.name}", flush=True)


def run(args):
    fixture.local_only()
    source = fixture.build_source(args.prefix)
    revision = fixture.run("git", "--no-optional-locks", "-C", source, "rev-parse", "HEAD",
                           "REL_19_0^{commit}", capture=True, timeout=10).splitlines()
    dirty = fixture.run("git", "--no-optional-locks", "-C", source, "status", "--porcelain",
                        capture=True, timeout=10)
    require(revision == [fixture.REVISION] * 2 and not dirty, "expected a clean pinned PG19 source")
    output = fixture.external_path(args.output)
    require(not output.is_relative_to(source) and not output.is_relative_to(args.prefix),
            "use a new output directory outside PostgreSQL source and install trees")
    output.mkdir(mode=0o700)
    save(output / "pins.json", {"postgres_revision": fixture.REVISION,
                                "sha256": {str(p): digest(p) for p in filter(None, (
                                    args.advisor, args.library, args.pageinspect, args.prefix / "bin/postgres"))}})
    job = job_case()
    files = inputs(args.cache, job) if args.case != "probe" else None
    with advisor(args.advisor) as address:
        for name in (("job", "probe") if args.case == "all" else (args.case,)):
            lifecycle = fixture.Lifecycle()
            try:
                with fixture.cluster(args.prefix, lifecycle=lifecycle, client_timeout=40) as client:
                    def psql(sql, **kwargs):
                        return client("SET statement_timeout='30s';\n" + sql, **kwargs)

                    settings, = psql("SELECT json_object_agg(name, setting ORDER BY name) "
                                     "FROM pg_settings WHERE category LIKE 'Query Tuning%' "
                                     "OR name IN ('server_version_num', 'listen_addresses', 'statement_timeout');")
                    save(output / f"{name}-settings.json", json.loads(settings))
                    if name == "job":
                        catalog = load(psql, job, files, args.duckdb)
                        exercise(psql, address, output / "job-1a", job, catalog, args.library)
                    else:
                        catalog = probe_catalog(psql, output, args.pageinspect)
                        probe = replace(job, sql=PROBE, expected=PROBE_ROWS, bindings=BINDINGS)
                        exercise(psql, address, output / "probe", probe, catalog, args.library)
                        sorted_probe = replace(probe, sql=SORTED_PROBE)
                        exercise(psql, address, output / "sorted", sorted_probe, catalog, args.library)
                        # Only lookup id 11 matches the three events with key 10.
                        fallback = replace(probe, sql=FALLBACK, expected=["10|[SQL NULL]", "10|[SQL NULL]", "10|"])
                        exercise(psql, address, output / "fallback", fallback, catalog, args.library)
            finally:
                save(output / f"{name}-cleanup.json", {"postgres_stopped_and_scratch_removed":
                                                      lifecycle.shutdown_seconds is not None})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=("job", "probe", "all"), default="all")
    for name in ("prefix", "advisor", "library", "output", "cache", "pageinspect"):
        parser.add_argument(f"--{name}", type=Path, required=name not in ("cache", "pageinspect"))
    parser.add_argument("--duckdb", default="duckdb")
    args = parser.parse_args()
    if (args.case != "probe" and args.cache is None) or (args.case != "job" and args.pageinspect is None):
        parser.error("--cache is required for JOB; --pageinspect is required for the repeated-key probe")
    for name in ("prefix", "advisor", "library", "pageinspect", "cache"):
        if getattr(args, name) is not None:
            setattr(args, name, getattr(args, name).resolve(strict=True))

    def terminate(signum, _frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)
    try:
        run(args)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
