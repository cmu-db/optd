# Replay JOB on a provisioned local PostgreSQL fixture

`job_replay.py` compares native PostgreSQL with full DPhyp hints. Unlike
[benchmark.py](benchmark.md), it **requires an existing, trusted, idle fixture**.
It does not create a cluster, load data, change the server profile, run maintenance,
contact an advisor service or fetch inputs. Use a dedicated Linux host outside CI.
Run as an unprivileged OS user with no `PG*` environment variables.

## Check offline

From the repository root:

```sh
(cd scripts/postgres-advisor && python3 -B -m unittest test_benchmark test_compare_upload test_check_job_plans test_job_replay)
cargo build --locked --release -p optd-datafusion --example plan-postgres-benchmark
```

## Supply the fixture

Use PostgreSQL 19.0 with only a local Unix socket, matching `psql`, and a trusted
absolute path to the matching `pg_hint_plan` library (REL19_1_9_0, not preloaded).
The fixture role must connect without a password prompt and be allowed to `LOAD`
that library. Use the [pinned JOB data](../../docs/data_generation.md), all 21
analyzed tables in `public`, each with just its `id` primary key. Supply a private
format-2 [export.sql](export.sql) catalog from this database. The runner compares
a fresh read-only export with the file except for collection time. It verifies
metadata, not the contents of every row. Keep the database unchanged throughout.

The runner checks these settings before planning. It sets only `geqo=off` locally
for execution and checks the second row plus `geqo` in each actual plan.

| Check | Required profile |
| --- | --- |
| Server | `jit=off`, `shared_buffers=32GB`, `max_worker_processes=64`, `default_statistics_target=500`, `temp_file_limit=-1` |
| Server and EXPLAIN | `effective_cache_size=96GB`, `effective_io_concurrency=200`, `maintenance_io_concurrency=200`, `max_parallel_workers=64`, `max_parallel_workers_per_gather=16`, `random_page_cost=1.1`, `work_mem=129MB` |

## Run only on the approved fixture

Set the shell variables below to the provisioned paths, socket port, database
and role. Give executable paths, not names to search on `PATH`. The runner resolves
both executables and the library before hashing and using them. Choose a **new**
output directory outside the checkout. Keep the catalog,
plans, notices and reports private: they can include sensitive values.

```sh
umask 077
python3 -B scripts/postgres-advisor/job_replay.py \
  --binary "${CARGO_TARGET_DIR:-target}/release/examples/plan-postgres-benchmark" \
  --catalog "$catalog" --library "$library" --psql "$prefix/bin/psql" \
  --socket "$socket" --port "$port" --database "$database" --role "$role" \
  --output "$output" --query 1a --query 10b
```

By default, replay uses the historical `job-v1` schedule: all 113 public JOB IDs
in `JOB_ORDER_V1` in [job_replay.py](job_replay.py). The order is fixed, not
shuffled or sorted by filename. Repeat `--query` to run a subset in the order
specified, without duplicates. The zero-based position in **job-v1** still sets
A/B: even positions start native/full and odd positions full/native. For example,
`31c` (32) and `11c` (92) both start native, even when run alone. Skipping a case
never renumbers later cases. Each case uses one exported read-only repeatable-read
snapshot:

1. Verify AB and a disabled-hint control. Only full and disabled load the library;
   both use the same locally reconstructed comment and unchanged SLT query.
2. Warm up BA once.
3. Measure AB, BA, AB. Each attempt checks a typed single-row SELECT, then runs
   `EXPLAIN (ANALYZE, TIMING OFF, BUFFERS, VERBOSE, SETTINGS, FORMAT JSON)`
   separately. All three round-zero controls use `SUMMARY OFF`; warmup and
   measured rounds retain the summary. Both statements must import
   the snapshot and report the expected hint use. All arms must scan the expected
   public tables and aliases, use inner joins, launch all planned workers and keep
   stable shapes, including Memoize cache keys. The disabled shape must match native.
   Full must also execute the requested methods and directed edges. For a hinted
   index probe, the plan must show `alias.id = outer.column` for an equality in
   the query with a visible nested-loop outer column. The runner rejects inferred
   or differently rendered predicates rather than claiming they match.

## Interpret the local output

`identity.json` records input hashes, schedule version and case order. Each case has `advice.json`,
raw notices, actual plans and `report.json`. The measured checker preset uses
DPhyp only, a 300-second internal planning deadline, 305 CPU seconds, 4 GiB address
space and a 310-second parent deadline for the whole planner process. It sets
`RAYON_NUM_THREADS=2` and `TOKIO_WORKER_THREADS=2`; the planner uses a current-thread
Tokio runtime, not two executor workers.
`advisor_ms` is planner process wall time. PostgreSQL `planning_ms` is diagnostic,
not comparable across arms. `execution_ms` is PostgreSQL's raw Execution Time.

Only `paired` reports contain `median_ms`, from three complete matched trials.
The first failed attempt retires its arm without retry. `statement_timeout` means
PostgreSQL canceled the workload statement at 300 seconds; a 330-second client
limit is `client_timeout`. See `stage` for SELECT (`results`) versus EXPLAIN
(`plan`). Conflicting answers quarantine the case. Missing corroboration, a failed
control, drift, planner or fixture errors and incomplete runs never produce a
paired median. Any non-paired case returns a nonzero exit status.
