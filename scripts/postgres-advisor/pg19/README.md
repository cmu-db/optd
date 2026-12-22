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

## Repeat native planning time on an idle host

```sh
python3 -B "$fixture/checks.py" --prefix "$work/toolchain/install" \
    --output "$work/planning-time" --planning-samples 25
```

The timing run uses the server's `Planning Time` from `EXPLAIN (SUMMARY ON, FORMAT JSON)`. It does not execute the timed queries or measure client round trips. Each case and worker setting gets five warmups and two batches in the same session. A nonzero exit after artifact capture means at least one median drifted by more than 10% or lacked a nonzero baseline. Keep the raw samples and investigate before treating the times as a baseline. Do not run this check during another build.

## Reuse the fixture for later tests

Import `cluster(prefix)` from `fixture.py` with the fixture directory on Python's import path. It yields a function that accepts trusted, local SQL and returns unaligned `psql` records. Each call opens a new session. Send a `SET` or `LOAD` in the same SQL batch as the query that needs it. To reproduce the same data, load `setup.sql` once per cluster. Do not pass SQL submitted to the advisor.
