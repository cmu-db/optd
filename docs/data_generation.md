# Set up benchmark data

Run this from the repository root before benchmark tests and after switching branches. Use Bash,
Git, curl and either `sha256sum` or `shasum`. Cargo never downloads fixtures.

```sh
./scripts/setup_test_data.sh       # both datasets (also accepts all)
./scripts/setup_test_data.sh tpch  # TPC-H SF 0.1 only
./scripts/setup_test_data.sh job   # Join Order Benchmark only
```

The connector and the DuckDB reference runner read the checkout used to build the tests.
Under `optd/connectors/datafusion/data/`, TPC-H uses `tpch/sf-0.1/` and JOB uses `job/`.
These directories are ignored by Git. The old `download_*_hf.sh` commands forward to setup,
including their optional output directory. A custom output does not redirect SLTs.

## Verification and recovery

Setup checks existing files, downloads only missing files not found in the cache, and checks
SHA-256 before publishing each file. CI runs setup even on cache hits. The pins in
`scripts/setup_test_data.sh` and the Git LFS SHA-256 values in `scripts/tpch.sha256` and
`scripts/job.sha256` come from the same Hugging Face revisions. Update the pin and its manifest
together. CI cache keys include both the script and the relevant manifest.

Git worktrees share `$(git rev-parse --git-common-dir)/optd-test-data/<dataset>/<revision>/`.
Independent clones have separate caches. Each checkout gets its own copies so local edits cannot
change another worktree's fixtures. A complete checkout can seed the cache offline.

If setup reports a mismatch, move the named file or directory to an unused backup path and rerun
setup. For a symlink, move the link, not its target. To reuse a known good dataset, **copy** its
files into the empty fixture directory and run setup to verify them. Keep the originals until the
tests pass. Do not update SQL expectations to match locally generated data.

Benchmark SLTs check the saved `.verified.sha256` manifest and file modification times. This
catches unverified directories, changed manifests and newer files without hashing every table
per query. It cannot detect edits that preserve timestamps. Run setup for a full checksum check,
including before diagnosing a result or EXPLAIN difference.

```sh
cargo nextest run --release -p optd-datafusion --test slt tpch
cargo nextest run --release -p optd-datafusion --test slt job/results/29a.slt
```

## Generate experimental data

Generated Parquet can differ from the pinned files. Keep generator output outside the fixture
and cache directories. The defaults below are relative to `optd/connectors/datafusion/data/`.

```sh
./scripts/generate_tpch.sh         # tpch-generated/sf-0.1/ (requires tpchgen-cli)
./scripts/generate_job_parquet.sh  # job-generated/ (requires DuckDB)
```

The JOB generator uses `scripts/job_schema_duckdb.sql` to convert the CedarDB/JOB CSV archive.
