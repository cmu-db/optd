# Compare baseline upload advice with native PostgreSQL

Use `compare_upload.py` to verify one canonical query from a reviewed [workload pack](workload.md). JOB 1a and 2a require full physical advice. JOB 6a is a holdout. TPC-H Q3 and Q14 at each scale require Leading-only fallback. No result from this runner measures speed or validates join-subtree advice.

## Build the baseline advisor

Use a separate checkout and an external build directory. Build the exact baseline revision, not the head of the comparison branch:

```sh
git -C "$checkout" worktree add --detach "$advisor_source" 81ba0a8234508eca9ed9895c0f251e927f2e5fbc
cargo build --manifest-path "$advisor_source/Cargo.toml" --locked --release \
  --target-dir "$build_dir" -p optd-datafusion --bin optd-advisor
```

Use `$build_dir/release/optd-advisor` with the [pinned PG19 installation](pg19/README.md) and a reviewed `pg_hint_plan` library. The pack must name this baseline revision and the exact binary digest. The runner does not build or download anything.

## Install the independent approval

Have the reviewer verify the manifest, approved paths, and executable bytes before providing the approval JSON. Install it as `${XDG_CONFIG_HOME:-$HOME/.config}/optd/upload-comparison.json`. Make both the file and its `optd` directory owner-only. Do not generate replacement digests from unreviewed files after a mismatch.

The JSON object has four fields:

- `pack_id` is `job-imdb`, `tpch-sf0.1`, or `tpch-sf1`. `manifest_sha256` is the reviewed digest of that pack's `manifest.json`.
- `roots` contains absolute paths for `pack`, `data`, `advisor_source`, `pg_source`, and `pg_prefix`. `pack` is the directory containing `manifest.json`. `data` is the cache root for JOB and SF0.1, or the generator and Parquet source directory for SF1.
- `roles` has `advisor`, `hint_library`, `duckdb`, `curl`, `postgres`, `psql`, `initdb`, and `pg_isready`. Each entry has `path` and `sha256`. The four PG19 tools must reside in `pg_prefix/bin`. The runner uses the approved `duckdb` and `curl`, not their names on `PATH`.

Use canonical absolute paths without symlinks. The runner rejects moved inputs, changed bytes, mismatched roles, and non-regular input files, including each Parquet file and the SF1 generator files. Keep the approved files and directories stable and protected from concurrent writes throughout replay. The approval does not cover system libraries, Python, or Git. Run on a trusted local host outside CI, as an unprivileged user, with inherited `PG*` variables unset.

## Verify the inputs, then replay

Choose an owner-only output parent outside the checkout, approval directory, sources, and installs. The output directory itself must not exist. Run the dry check first:

```sh
python3 -B scripts/postgres-advisor/compare_upload.py \
  --pack tpch-sf0.1 --case q3 --output "$work/dry-q3"
```

Pass `--pack` and `--case` exactly once. Inspect `workload.json`. The dry check hashes the inputs and runs read-only Git checks. It starts neither PostgreSQL nor the advisor.

After separate approval for live replay, use `--execute` and a new output path. The runner reloads the verified data into a disposable Unix-socket-only cluster. It submits the exact saved catalog and SQL to a separate loopback-only advisor. A pre-hinted upload must fail with HTTP 422. The native, advised, and disabled-hint arms must return equal column names, types, and rows. The runner preserves duplicates and NULLs, and compares Q3 in order. The executed upload plan must use the requested directed joins and scans. A requested index must use a forward condition on the approved primary key. An inner nested-loop probe must reference its outer input. An unexecuted scan or join, missing workers, or a failed control rejects the case.

The runner checks hint notices from both the SELECT and EXPLAIN sessions. The advised EXPLAIN must report the exact hints. A SELECT log may be empty, but any hint notices it contains must agree. The disabled control rejects used hints and ambiguous notices in either session. Missing logs fail the check.

Keep the output private. The raw plans and HTTP bodies can contain sampled values, queries, and predicates. `evidence.json` records result, plan, request, and diagnostic log digests, plus verified cleanup. A failed check or catchable interruption leaves a failed or interrupted receipt. Do not treat an unfinished receipt as a pass.
