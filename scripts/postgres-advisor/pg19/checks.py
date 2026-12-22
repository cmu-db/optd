"""Capture and check native PostgreSQL 19 plans for the synthetic fixture."""

import argparse
from contextlib import ExitStack
from dataclasses import asdict
import json
from pathlib import Path
import signal
from statistics import median
import subprocess

from fixture import HERE, REVISION, Lifecycle, build_source, cluster, external_path, local_only

CASES = ("selective_join", "grouped_sum")
MODES = {"serial": 0, "parallel": 2}
SETTINGS = """
SELECT json_object_agg(name, setting ORDER BY name)
FROM pg_settings
WHERE category LIKE 'Query Tuning%'
   OR name IN ('server_version', 'server_version_num', 'block_size', 'work_mem',
               'max_worker_processes', 'max_parallel_workers', 'max_parallel_workers_per_gather',
               'shared_preload_libraries',
               'session_preload_libraries', 'local_preload_libraries', 'listen_addresses');
"""
NO_ADVICE = """
SELECT count(*) FROM pg_settings
WHERE name LIKE 'pg_plan_advice.%' OR name LIKE 'pg_stash_advice.%';
"""


def save(output, name, value):
    (output / f"{name}.json").write_text(json.dumps(value, indent=2) + "\n")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def walk(plan):
    yield plan
    for child in plan.get("Plans", []):
        yield from walk(child)


def verify_plan(case, mode, report):
    root = report["Plan"]
    nodes = list(walk(root))
    gathers = [n for n in nodes if n["Node Type"] in ("Gather", "Gather Merge")]
    if mode == "serial":
        require(not gathers and not any(n["Parallel Aware"] for n in nodes),
                f"{case} unexpectedly used parallelism in serial mode")
    if case == "selective_join":
        require(root["Node Type"] == "Nested Loop" and not gathers,
                f"expected a selective nested loop in {mode} mode")
        outer, inner = root["Plans"]
        require(outer.get("Alias") == "c" and inner.get("Alias") == "o" and
                any(n.get("Index Name") == "customers_segment_idx"
                    and "c.segment = 1" in n.get("Index Cond", "") for n in walk(outer)) and
                any(n.get("Index Name") == "orders_customer_idx"
                    and "o.customer_id = c.id" in n.get("Index Cond", "") for n in walk(inner)),
                "expected indexed outer selection on c and bound inner probe on o")
        return

    require(root["Node Type"] == "Aggregate", f"expected grouped aggregation in {mode} mode")
    if mode == "serial":
        require(root["Partial Mode"] == "Simple" and
                any(n["Node Type"] == "Seq Scan" and n.get("Relation Name") == "orders"
                    for n in nodes), "expected serial aggregate over a sequential orders scan")
        return

    require(root["Partial Mode"] == "Finalize" and len(gathers) == 1 and
            gathers[0]["Workers Planned"] == 2, "expected final aggregation with two planned workers")
    require(0 < gathers[0]["Workers Launched"] <= 2, "expected at least one launched worker")
    partials = [n for n in walk(gathers[0])
                if n["Node Type"] == "Aggregate" and n.get("Partial Mode") == "Partial"]
    require(len(partials) == 1 and
            any(n["Node Type"] == "Seq Scan" and n.get("Relation Name") == "orders" and
                n["Parallel Aware"] for n in walk(partials[0])),
            "expected partial aggregation over a parallel-aware orders scan below the gather")


def check_advice(psql, query, output):
    generated, stashes = psql(f"""
        LOAD 'pg_plan_advice';
        LOAD 'pg_stash_advice';
        CREATE EXTENSION pg_stash_advice;
        EXPLAIN (PLAN_ADVICE, FORMAT JSON) {query}
        SELECT count(*) FROM pg_get_advice_stashes();
    """)
    report = json.loads(generated)
    require(bool(report[0].get("Generated Plan Advice")), "pg_plan_advice generated no advice")
    require(stashes == "0", "expected an empty pg_stash_advice stash registry")
    save(output, "module-smoke", report)
    require(psql(NO_ADVICE) == ["0"], "advice modules leaked into a new session")


def check(prefix, output, samples):
    local_only()
    output = external_path(output)
    if output.is_relative_to(build_source(prefix)):
        raise ValueError("fixture paths must be outside the repository and reference clone")
    output.mkdir(mode=0o700)
    setup = (HERE / "setup.sql").read_text()
    queries = {case: (HERE / f"{case}.sql").read_text() for case in CASES}
    (output / "setup.sql").write_text(setup)
    for case, query in queries.items():
        (output / f"{case}.sql").write_text(query)

    drifted = []
    lifecycle = Lifecycle()
    with ExitStack() as stack:
        stack.callback(lambda: save(output, "lifecycle", asdict(lifecycle)))
        psql = stack.enter_context(cluster(prefix, lifecycle=lifecycle))
        psql(setup)
        version, = psql("SELECT version();")
        save(output, "version", {"reference_revision": REVISION, "server": version})
        serial_results = None
        for mode, workers in MODES.items():
            settings_sql = f"SET jit = off; SET max_parallel_workers_per_gather = {workers};"
            settings_json, advice_count = psql(settings_sql + SETTINGS + NO_ADVICE)
            require(advice_count == "0", "native plan session has loaded an advice module")
            settings = json.loads(settings_json)
            require(settings.get("max_parallel_workers_per_gather") == str(workers),
                    f"expected a worker cap of {workers} for {mode}")
            save(output, f"{mode}-settings", settings)
            for case, query in queries.items():
                plan, = psql(settings_sql + "EXPLAIN (ANALYZE, TIMING OFF, VERBOSE, BUFFERS, "
                             f"SETTINGS, FORMAT JSON) {query}")
                report = json.loads(plan)
                save(output, f"{mode}-{case}", report)
                verify_plan(case, mode, report[0])
                if samples:
                    explain = f"EXPLAIN (SUMMARY ON, FORMAT JSON) {query}"
                    records = psql(settings_sql + explain * (5 + 2 * samples))
                    times = [json.loads(record)[0]["Planning Time"] for record in records]
                    require(len(times) == 5 + 2 * samples, "missing EXPLAIN planning samples")
                    first, second = times[5:5 + samples], times[5 + samples:]
                    a, b = median(first), median(second)
                    drift = abs(b - a) / a if a else None
                    save(output, f"{mode}-{case}-planning-ms", {
                        "warmup": times[:5], "baseline": first, "repeat": second,
                        "baseline_median": a, "repeat_median": b, "relative_drift": drift,
                    })
                    if drift is None or drift > 0.10:
                        drifted.append(f"{mode}-{case}")
            grouped_sum = queries["grouped_sum"].strip().removesuffix(";")
            results = psql(f"{settings_sql} SELECT region, total, pg_typeof(total) "
                           f"FROM ({grouped_sum}) AS groups ORDER BY region;")
            require(len(results) == 16 and all(row.endswith("|bigint") for row in results),
                    "grouped integer sum must return 16 bigint results")
            if mode == "serial":
                serial_results = results
            else:
                require(results == serial_results, "serial and parallel grouped sums differ")
            save(output, f"{mode}-grouped-results", results)
        check_advice(psql, queries["selective_join"], output)
    require(not drifted, f"planning time is unresolved (>10% drift or zero baseline): {', '.join(drifted)}")
    print(f"Verified PostgreSQL 19 fixture; artifacts at {output}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prefix", type=Path, required=True, help="fixture PostgreSQL install")
    parser.add_argument("--output", type=Path, required=True, help="new directory outside the repo")
    parser.add_argument("--planning-samples", type=int, default=0,
                        help="samples per batch (0 skips timing); run only on an idle host")
    args = parser.parse_args()
    if args.planning_samples != 0 and args.planning_samples < 5:
        parser.error("--planning-samples must be zero or at least five")

    def terminate(signum, _frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, terminate)
    try:
        check(args.prefix, args.output, args.planning_samples)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
