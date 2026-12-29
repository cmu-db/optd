# Compare PG19 plans for JOB 1a and TPC-H SF0.1 Q3

This pilot compares native PostgreSQL, directed `Leading`, and A4 fixed-order physical hints on primary keys only. Q3 is a **fallback control**. It must return `unsupported` with `Leading` only. A faster Q3 run is never a physical-planner win. No joint search or external reranking runs here. Use an advisor at `81ba0a8` for this historical pilot.
An advisor with join-subtree fallback can select Q3, so this pilot rejects its response.

To verify the actual HTTP reply instead of generating a benchmark arm, use the [baseline upload comparison](comparison.md).

For the separate JOB 11c and TPC-H Q3 historical runs, see [offline evidence export](evidence.md).
Those runs used different planners and protocols. This pilot cannot reproduce them.

## Check offline

From the repository root, run the synthetic controls. They do not start PostgreSQL or the advisor.

```sh
python3 -B -m unittest discover -v -s scripts/postgres-advisor -p test_benchmark.py
python3 -B -m unittest discover -v -s scripts/postgres-advisor/pg19
```

## Prepare a live run only after approval

Use an idle, dedicated Linux host outside CI, as an unprivileged user. Reserve the host against builds for the entire run. The `pgrep` checks before and after statements catch common compilers, not all host activity. Unset `PG*` variables. Provide Python 3.9+, procps, a trusted DuckDB CLI with `-no-agent` and built-in Parquet support, and enough `/tmp` space for one loaded suite, its primary keys and the largest table as CSV.

- Use the [F1 install](pg19/README.md) for PostgreSQL 19.0, with its recorded source checkout still present. Set `prefix` to the install path. Never supply a server or an existing data directory.
- Set `library` to the trusted absolute path of `pg_hint_plan.so` built from `REL19_1_9_0` against that install. Verify the release archive SHA-256 `dec53df4a4a1119adcacdbb324859639c7105ee93dca7b499b3b1c6669386383`. The runner loads it per session, not via a global install.
- Use the reviewed release `optd-advisor` binary at `81ba0a8`. If necessary, build it **before** reserving the host. Set a dedicated `CARGO_TARGET_DIR` and run `cargo build --offline --locked --release -p optd-datafusion --bin optd-advisor` in that checkout. Set `advisor` to the binary path. The runner speaks the `--worker` protocol over pipes. It never opens an HTTP endpoint or executes SQL from a response.
- Reuse the [pinned data cache](../../docs/data_generation.md). The runner checks all 21 JOB and eight TPC-H Parquet files against `scripts/{job,tpch}.sha256` before starting F1. It never fetches missing files.

```sh
umask 077
work=$(mktemp -d "$HOME/.cache/optd/b1.XXXXXXXX")
cache=$(git rev-parse --git-common-dir)/optd-test-data
python3 -B scripts/postgres-advisor/benchmark.py --execute \
  --prefix "$prefix" --library "$library" --advisor "$advisor" \
  --cache "$cache" --output "$work/run" --trials 6
```

Each case uses a fresh socket-only F1 cluster. DuckDB converts one table at a time. The runner adds only primary keys, disables table auto-analysis, runs `ANALYZE` once, and verifies a private format-2 export. The SHA-256 of those exact bytes is the advisor catalog version. Preserve the entire output privately outside Git. Snapshots include sampled data.

## Read and resume a run

Each attempt directory holds `catalog.json`, `advice.json`, `progress.json` and `report.json` as far as the run got. Inspect the decision, requested hints, raw notices, plans, settings and results. A hint must appear in the extension's used list and match the directed tree, join groups, aliases, methods and named indexes it requests. No variant enters trials until every available plan passes and both the result check and warmup match the pinned SLT rows in order. Q3's ten expected revenues are distinct. JOB returns one aggregate row.

The default is six rounds (minimum five), rotating the starting arm. Each trial uses `EXPLAIN (ANALYZE, TIMING OFF, BUFFERS, VERBOSE, SETTINGS, FORMAT JSON)` with a 45-second statement timeout. The runner also limits each `psql` client to 60 seconds (315 for `ANALYZE`, 1,215 for combined copy and key creation). On client timeout it kills and reaps that client, leaves the cluster context to shut down the owned server and records a failed attempt.

Inspect `workers` as planned/launched pairs and the raw nodes for conditions, loops and buffers. A missing launch count or fewer workers than that node planned sets `worker_shortfall` and excludes the entire round. Different arms may plan different worker counts. Check `counts`, `skipped`, and individual statuses for errors, timeouts, ignored hints, plan drift and result mismatches. Only complete matched rounds contribute to medians, and only with at least five pairs.

**Planning times are diagnostic, not comparable.** Only hinted arms emit `pg_hint_plan` debug notices so the runner can verify hint use on each trial. The report sets `planning_time_comparable` to false and flags only execution medians more than 10% above native. Identical plans and matched hints do not prove causation. Times exclude advisor and client latency.

A missing arm other than Q3's fixed arm, failed check or failed trial returns nonzero. Repeat the same command with `--resume` and the **same** output path. The runner verifies the manifest (revision, scripts, binaries, host allocation, workload, data hashes and trials) and the completed case's catalog, advice and report hashes. It skips only successful cases recorded after F1 shutdown. Interrupted or failed attempts remain separate. Their replacements start with fresh clusters, exports and rounds. Never combine trials from different exports. Use a new directory if identity changes or a checkpoint fails verification.
