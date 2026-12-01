# Run the PostgreSQL advisor benchmark on a dedicated Linux host

Run these steps yourself on an allocated Linux host. Do not use an existing PostgreSQL instance or run in GitHub Actions. The benchmark executes **checked-in suite SQL only** on a dedicated fixture. It does not benchmark DataFusion execution. The advisor remains planning-only.

## Allocate and tune

- Confirm actual CPU and memory limits (`lscpu`, `taskset -pc $$`, `free -h`, and any scheduler/cgroup limits). Use the resources actually allocated to the benchmark, not the host's advertised capacity. Prefer an exclusive allocation. Pick an approved NVMe directory for PostgreSQL data and result artifacts. Keep any optd CPU allowance and parallel PostgreSQL settings consistent across repeated comparisons.
- Open [PGTune](https://pgtune.leopard.in.ua/) and select **PostgreSQL 17 / Linux / Data Warehouse / SSD**, the effective PostgreSQL CPU and RAM allocation, and the actual database-size category. Use a fixed connection count (e.g. 100), and save the exact inputs and output as `pgtune.conf`. This is intentionally not precomputed for the advertised machine: Docker memory limits, available CPUs and database size are inputs. Keep `track_io_timing`, JIT, GEQO, and parallel settings identical between variants. Do not disable GEQO just to get a plan that matches the hint; record differences.

## Set up the owned fixture and advisor

On the benchmark host, use a checkout with the advisor changes. Install Rust per `rust-toolchain.toml`, Docker, DuckDB CLI, Python 3.9+, and a PostgreSQL client. The existing local-only image builder pins PostgreSQL 17.9 and pg_hint_plan 1.7.0:

```sh
bash scripts/postgres-advisor/local.sh build
cargo build --release --locked -p optd-datafusion --bin optd-advisor
```

Create a **new** container from `optd-local-pg-hints:17.9-1.7.0-06dd306328c6` with an approved CPU/RAM allocation, a new data directory on NVMe, and a PostgreSQL port published only on `127.0.0.1`. Use a private password file (`POSTGRES_PASSWORD_FILE`) and a local libpq password file (`PGPASSFILE`, mode 0600), not a password on the command line. Set `POSTGRES_USER=optd`, `POSTGRES_DB=advisor`, and give the container enough `/dev/shm` for parallel queries. Apply the PGTune settings before loading and collecting statistics. Record container/image identity and the mounted data path with the experiment, without capturing environment secrets. Do not rerun the loader against a populated database you wish to preserve.

```sh
# Set CONTAINER to your new benchmark container and JOB_PARQUET to the 21-table parquet directory.
docker exec "$CONTAINER" psql -X -v ON_ERROR_STOP=1 -U optd -d advisor -c 'CREATE EXTENSION pg_hint_plan'
OPTD_JOB_INDEX_MODE=pk-only POSTGRES_CONTAINER="$CONTAINER" POSTGRES_DB=advisor POSTGRES_USER=optd \
  bash optd/connectors/datafusion/scripts/load_job_postgres.sh "$JOB_PARQUET"
# The loader finishes by running ANALYZE on all 21 tables after loading.
# Only primary-key indexes are present on the fresh fixture.
# For repeated experiments keep the table contents and index configuration fixed.
umask 077
docker exec -i "$CONTAINER" psql -X -qAt -v ON_ERROR_STOP=1 -v export_schema=public \
  -U optd -d advisor < scripts/postgres-advisor/export.sql > job-metadata.json
```

Collect the export only after the loader and its ANALYZE pass succeed. If setting up
PostgreSQL manually, run `ANALYZE;` after loading data and creating the final indexes,
before exporting metadata or measuring either variant. Do not run it again when
resuming the same experiment: optd and PostgreSQL should use the same stats snapshot.

Keep the export private; MCVs/histograms can contain real values. The runner records the export hash, not the file itself. For TPC-H use its existing `load_tpch_postgres.sh` loader against a separate fresh fixture, export that schema, and pass `--suite tpch`. Query selection is defined by the small suite registry in the runner, not the measurement code.

Start the advisor in another terminal on the same machine:

```sh
target/release/optd-advisor --bind 127.0.0.1:7432
```

## Run and resume

```sh
# Set PGPORT to the explicit loopback port you published.
export PGHOST=127.0.0.1 PGDATABASE=advisor PGUSER=optd PGPORT
python3 scripts/postgres-advisor/benchmark.py results/job-run-1 \
  --suite job --dedicated-fixture --metadata job-metadata.json \
  --advisor-bin target/release/optd-advisor --repetitions 3 --timeout 300
```

Smoke-test `--query 1a` in a **different** output directory first. Rerun the exact same command to resume. The runner uses atomic per-query/variant/repetition files, a single-writer lock, and a manifest that rejects changed inputs/settings. A completed error/timeout is evidence, not a success or an incomplete record; use a new run directory to rerun such outcomes. If the private advisor session expires during a long run, restart the command: it reimports the same bytes when it needs a new optd plan and skips finished records. Do not mutate or re-ANALYZE the fixture while a run is active or between resume attempts.

- `optd.json`: optimizer trace, estimates, recommendation, generated hinted SQL or error.
- `native-NNN.json`: PostgreSQL `EXPLAIN (ANALYZE, BUFFERS, SETTINGS, VERBOSE, FORMAT JSON)` on original SQL with hints off.
- `hinted-NNN.json`: same instrumentation for original SQL plus optd hints, and pg_hint_plan notices. Unavailable hints are explicitly recorded, never substituted. Successful execution does **not** establish that all hints were used. Inspect the notices and actual node types, join nesting, indexes and `Index Cond`.
- `manifest.json`: query, metadata, runner and supplied advisor-binary hashes, settings, host and affinity. The binary hash identifies the supplied file, not an attestation of the listening process. Archive `pgtune.conf`, dataset identity, Docker allocation, image digest, and optd source revision with the run separately.

Variant order alternates by query and repetition. Measurements are instrumented, cache state is not reset, and runs are serial. This initial harness does not check result equivalence or classify hint enforcement automatically. Do not treat it as proof of either, or publish raw artifacts from private metadata.
