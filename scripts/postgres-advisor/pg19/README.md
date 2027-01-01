# Run the PostgreSQL 19 planning fixture locally

Use this fixture for PostgreSQL 19.0 reference plans and bundled advice-module checks. It does not use Docker, optd, or an existing PostgreSQL server. Run it as an unprivileged user outside CI. Unset inherited `PG*` variables. Start a database only with permission to do so on the host.

## Build and verify

Use Python 3.9 or later, Git, a C toolchain, GNU Make, Bison, and Flex. Check out the clean PostgreSQL `REL_19_0` tag at `5c839a2a08b9b87a349be97371fac6c5a2873b10` under `~/.cache/optd/postgres-19.0`. Use `--source` if the pinned clone is elsewhere. Run these commands from the optd root:

```sh
fixture=scripts/postgres-advisor/pg19
work=$(mktemp -d "$HOME/.cache/optd/pg19.XXXXXXXX")
python3 -B "$fixture/fixture.py" build --work "$work/toolchain"
python3 -B -m unittest discover -v -s "$fixture"
python3 -B "$fixture/checks.py" --prefix "$work/toolchain/install" --output "$work/native"
```

The build prints the exact `configure` and `make -j8` commands. It leaves the source clone unchanged and records its canonical path in `toolchain/install/optd-fixture-source.json`. Reuse `toolchain/install` while its source checkout stays at that path. Rebuild if the source moved or the install does not have a source record. Use a fresh output path outside the optd worktree and source clone. A symlink does not bypass the path check.

The verification run loads `setup.sql` into a fresh cluster under `/tmp` and connects through its private `0700` Unix socket with TCP disabled. It never accepts an existing data directory, socket, or server address. On exit, the fixture asks the postmaster for fast shutdown and waits for its successful exit after it reaps its children. The fixture disables the separate logging collector. If the postmaster exits early, exits unsuccessfully, or fails to complete fast shutdown, the fixture fails and prints the retained scratch path. Do not remove that path until you have verified that no owned PostgreSQL processes remain.

The output contains the fixture SQL, PostgreSQL version, planner settings, native JSON plans, and typed grouped-sum results. The parallel case plans for two workers. Check `Workers Launched` to see how many started. Native sessions do not load either advice module. A separate session checks `pg_plan_advice` output and calls `pg_stash_advice` without applying advice.

`lifecycle.json` records monotonic seconds for server launch through verified readiness, and shutdown through scratch cleanup. It excludes `initdb` and the workload. An incomplete phase is `null`.

## Replay HTTP upload advice

Use the pinned PostgreSQL install above and run this check locally with trusted fixtures. The
check starts its own loopback advisor and socket-only PostgreSQL clusters. It does not accept an
existing database or execute queries supplied on the command line.

1. Build `optd-advisor` from the same checkout as `web_check.py`. This check requires scoped
   physical advice. The [historical benchmark](../benchmark.md) uses its own pinned advisor.
2. Build `pg_hint_plan` `REL19_1_9_0` against the pinned install. Verify the
   [release archive checksum](../benchmark.md#prepare-a-live-run-only-after-approval) first.
3. Build `contrib/pageinspect` from the pinned PostgreSQL checkout. Keep both shared libraries
   outside the install. The check loads them only in fixture sessions.
4. Verify the [pinned JOB Parquet files](../../../docs/data_generation.md). The check loads only
   the five tables used by JOB 1a and checks each file before starting a cluster.

```sh
umask 077
fixture=scripts/postgres-advisor/pg19
pg_source="$HOME/.cache/optd/postgres-19.0"
prefix="$work/toolchain/install"  # Created by fixture.py build above.
mkdir "$work/replay-hint" "$work/replay-pageinspect"
tar -xzf "$hint_archive" -C "$work/replay-hint" --strip-components=1
cp -R "$pg_source/contrib/pageinspect/." "$work/replay-pageinspect"
make -j4 -C "$work/replay-hint" with_llvm=no PG_CONFIG="$prefix/bin/pg_config"
make -j4 -C "$work/replay-pageinspect" USE_PGXS=1 with_llvm=no PG_CONFIG="$prefix/bin/pg_config"
CARGO_TARGET_DIR="$work/target" cargo build --locked --release -j8 -p optd-datafusion --bin optd-advisor
python3 -B "$fixture/../web_check.py" \
    --prefix "$prefix" --advisor "$work/target/release/optd-advisor" \
    --library "$work/replay-hint/pg_hint_plan.so" \
    --pageinspect "$work/replay-pageinspect/pageinspect.so" \
    --cache "$(git rev-parse --path-format=absolute --git-common-dir)/optd-test-data" \
    --output "$work/http-replay"
```

Set `hint_archive` to the verified release archive before running these commands. The replay needs
`curl` and the same DuckDB CLI as the [JOB benchmark](../benchmark.md). Choose `--case probe` to
skip DuckDB and JOB data. Use `--case job` to skip `pageinspect`.

The check posts the export and one SELECT as JSON to `/api/optimize/upload` on a fresh advisor.
It verifies the returned comment and exact SELECT bytes before executing the returned SQL
unchanged. It compares result multisets against the original and fixture expectations, including
duplicates, SQL NULLs, and an empty string. It checks the directed join tree, scan and join methods,
index names, and actual parallelism in `EXPLAIN ANALYZE` JSON. The repeated-key case checks the
outer-key `Index Cond` and the number of inner index loops. The same case runs with hints disabled
to show that PostgreSQL can choose a different plan. The unsorted probe requires `full` scope.
Adding `ORDER BY` requires `join_subtree` scope and a reason why the root is unsupported.
Both must direct the same nested loop: scan `e` sequentially and probe `l` with `probe_lookup_pkey`.
PostgreSQL chooses the sort and worker count. The check records planned and launched workers
without requiring a serial plan. A separate inequality join
(`e.lookup_id < l.id` with `l.id <= 11`) must return `unsupported` and only a `Leading` hint.
No timing comparisons run.

Keep the output directory private and outside Git. It contains the export, original SQL, complete
hinted SQL, response, and plan evidence for each case. JOB uses the raw export. The repeated-key
case adds the measured B-tree `fastlevel` from the same fixture because the exporter does not read
index metapages. The replay uses read-only query sessions with a 30-second statement deadline and
40-second `psql` deadline. JOB loading has separate bounded deadlines. The cleanup records must
report successful PostgreSQL shutdown and scratch removal.

To replay a browser copy, use the same export and SELECT. Compare the copied file to the saved
`hinted.sql`. Recreate the trusted fixture in a fresh socket-only cluster. Load the pinned
`pg_hint_plan` library in the fixture session and run the copied file unchanged.

## Repeat native planning time on an idle host

```sh
python3 -B "$fixture/checks.py" --prefix "$work/toolchain/install" \
    --output "$work/planning-time" --planning-samples 25
```

The timing run uses the server's `Planning Time` from `EXPLAIN (SUMMARY ON, FORMAT JSON)`. It does not execute the timed queries or measure client round trips. Each case and worker setting gets five warmups and two batches in the same session. A nonzero exit after artifact capture means at least one median drifted by more than 10% or lacked a nonzero baseline. Keep the raw samples and investigate before treating the times as a baseline. Do not run this check during another build.

## Reuse the fixture for later tests

Import `cluster(prefix)` from `fixture.py` with the fixture directory on Python's import path. It yields a function that accepts trusted, local SQL and returns unaligned `psql` records. Each call opens a new session. Send a `SET` or `LOAD` in the same SQL batch as the query that needs it. To reproduce the same data, load `setup.sql` once per cluster. Do not pass SQL submitted to the advisor.
