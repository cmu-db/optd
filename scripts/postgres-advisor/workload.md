# Build private PostgreSQL demo workload packs

Use a separate pack for each dataset and scale. Exports include sampled values. Keep the work
directory, source data, manifests, and logs private and outside Git. Never put them in a web bundle.

## Capture and check a pack

Run as an unprivileged user outside CI, with inherited `PG*` settings unset. Reuse the
[pinned local PostgreSQL 19.0 install](pg19/README.md), the
[pinned Parquet cache](../../docs/data_generation.md), and a trusted DuckDB CLI with Parquet support.
Allocate private local storage for the database, largest table as CSV, and Cargo target. Use a short
work path for PostgreSQL's private Unix socket. The scripts do not accept a server address or start
an HTTP listener.

From the repository root, set `prefix` to the saved PostgreSQL install and `work` to a new
owner-only directory outside Git. Do not use commas in the work path. Build the advisor from the
checkout containing the SQL variants.

```sh
umask 077
cache=$(git rev-parse --path-format=absolute --git-common-dir)/optd-test-data
revision=$(git rev-parse HEAD)
tools=scripts/postgres-advisor
export CARGO_TARGET_DIR="$work/target"
cargo build --offline --locked --release -j4 -p optd-datafusion --bin optd-advisor
advisor="$CARGO_TARGET_DIR/release/optd-advisor"

for pack in job-imdb tpch-sf0.1; do
	python3 -B "$tools/workload_capture.py" "$pack" --work "$work" --cache "$cache" --prefix "$prefix" || exit
	python3 -B "$tools/workload_pack.py" assemble "$work/$pack" --advisor "$advisor" --repo-commit "$revision" || exit
	python3 -B "$tools/workload_pack.py" check "$work/$pack" --cache "$cache" || exit
done
```

Capture checks the input hashes, compares exact PostgreSQL counts to the Parquet counts, and loads
only primary keys. It runs `ANALYZE` once, exports format 2, and verifies PostgreSQL shutdown and
scratch removal. It probes PostgreSQL planning without `EXPLAIN ANALYZE`, and checks JOB 1a or
TPC-H Q3 against expected results. No timing results are collected. Unhinted query and catalog
planning do not prove that PostgreSQL honors the advisor's hints.

PostgreSQL samples during `ANALYZE`, and the export includes a collection timestamp. Preserve the
exact saved `catalog.json` for replay. A reload can reproduce the data and keys but does not replace
that export. Do not combine a query from one pack with the catalog or replay database of another.

## Add a separate TPC-H SF1 pack

Use a trusted DuckDB CLI and the matching signed `tpch` extension from the official DuckDB extension
repository. Keep the extension in a separate private `sf1-input` directory. To record the generator
pin, run the following from that directory with the extension saved as `tpch.duckdb_extension`.
The sample requires a new output directory; do not overwrite an existing set of input hashes.

```sh
duckdb --version > generator.version
sha256sum tpch.duckdb_extension > generator.sha256
duckdb -init /dev/null -no-agent -batch -bail -c "
	SET threads=2;
	SET memory_limit='1GB';
	SET autoinstall_known_extensions=false;
	LOAD './tpch.duckdb_extension';
	CALL dbgen(sf=1);
	EXPORT DATABASE 'parquet' (FORMAT PARQUET, COMPRESSION SNAPPY);"
(cd parquet && sha256sum -- *.parquet) > tables.sha256
```

Use that source directory for capture and verification. Unlike SF0.1, SF1 uses DuckDB over the exact
SF1 Parquet files for the independent Q3 result check. Never use the SF0.1 SLT result rows for SF1.

```sh
python3 -B "$tools/workload_capture.py" tpch-sf1 --work "$work" --sf1-source "$work/sf1-input" --prefix "$prefix"
python3 -B "$tools/workload_pack.py" assemble "$work/tpch-sf1" --advisor "$advisor" --repo-commit "$revision"
python3 -B "$tools/workload_pack.py" check "$work/tpch-sf1" --sf1-source "$work/sf1-input"
```

## Read a verified pack

Wait for `manifest.json`. The assembler writes it after verifying the pack, and the checker prints
its SHA-256. Use the manifest SHA-256 with `pack_id` to identify a capture. A new capture of the
same dataset keeps the same `pack_id` and gets a new manifest hash.

The manifest binds `repo_commit`, `advisor_sha256`, `dataset` revision and scale, source `inputs`
with exact row counts, `pk_indexes`, `catalog`, and the `cases` list. The `catalog.sha256` covers raw
export bytes. Pass those bytes unchanged as the `catalog` JSON object in upload requests. The
advisor returns `upload-` followed by that hash. Each `cases[].sql` binds the exact upload SQL
bytes. The capture records that hash with each native EXPLAIN outcome and each matched result.
Assembly rejects earlier captures that lack these hashes and captures whose hashes differ from the
current SQL. Recapture instead of editing the evidence. `coverage` counts canonical queries, demo
variants, and the overlapping diagnostic subset separately.

Entries with `variant=datafusion-results-slt` use the query body in the repository's SLTs,
with only outer whitespace removed. The pack includes all 113 JOB or all 22 TPC-H canonical
queries, even those the advisor does not support. TPC-H packs also include a `tpch-demo` diagnostic.
The [promo-part join count](tpch-demo/demo-promo-join-count.sql) omits Q14's date filters and
revenue aggregation. Do not present it as a Q14 benchmark. Treat case SQL and detailed rejection
reasons as private.

Use canonical `full_physical` cases for the curated picker. Show the `tpch-demo` case as a
noncanonical diagnostic only. The offline advisor's upload worker must select
a physical plan and emit scan and applicable join hints for that exact catalog and SQL.
Current upload advice leaves worker selection to PostgreSQL. Only the pinned comparison
baseline (`81ba0a8`) requires a trailing `Set(max_parallel_workers_per_gather 0)` hint.
PostgreSQL must also accept the original SQL in plain `EXPLAIN`. `logical_only` records physical fallback.
Other statuses record the unchanged eight-relation cap, rejections, deadlines, or PostgreSQL
planning errors. `partial_physical` means the advisor selected only a join subtree. The reason
records why the full query was not selected. Keep partial cases out of the full-physical picker.
The baseline advisor's selected responses omit scope and still count as full physical. JOB 1a and
TPC-H Q3 are marked `diagnostic` independently of their status.

Before a live comparison, verify the pack against its own input source. Reload those files into
an owned socket-only fixture with `workload_capture.source_inputs()` and `benchmark_inputs.load()`.
Compare exact row counts and the PK inventory on that fixture. Use the saved catalog for advice
and the fresh fixture for PostgreSQL execution. Verify that PostgreSQL honors directed hints and
that results match before collecting timing or calling any case a physical win.

Run the offline checks without PostgreSQL:

```sh
python3 -B -m unittest discover -s scripts/postgres-advisor -p 'test_*.py'
python3 -B -m unittest discover -s scripts/postgres-advisor/pg19
```
