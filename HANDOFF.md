# Resume the PostgreSQL advisor work

Start from `yuchen/wip-postgres-advisor`. The advisor benchmark branch at
`cb5506c` predates the DataFusion 56 upgrade in `960309e`. This checkpoint
adds the connector compatibility edits and a temporary JOB deparse probe.
The build and query outcomes are unverified. Do not reapply the stash.

Read [AGENTS.md](AGENTS.md), [the advisor design](docs/postgres_advisor.md),
and [the benchmark guide](scripts/postgres-advisor/benchmark.md).

## Check the upgrade and run the probe

From the repository root, run:

```sh
cargo check --locked -p optd-datafusion --tests
evidence=$(mktemp -d)
echo "$evidence"
OPTD_DEPARSE_EVIDENCE="$evidence" cargo test --locked -p optd-datafusion \
  --test job_deparse_probe_temporary -- --nocapture
```

The temporary test requires `OPTD_DEPARSE_EVIDENCE` even during a broader
test run. It uses the tracked JOB snapshot and 113 `explain_flat` fixtures.
It does not connect to PostgreSQL or execute the generated SQL.

Inspect `census.json` in the evidence directory even if Cargo reports success.
The probe records per-query errors instead of failing the test. Check the first
non-`ok` stage against the corresponding logical plan and generated SQL, if
present. Set `OPTD_DEPARSE_QUERY=1a` to isolate a query. Set
`OPTD_DEPARSE_MODE=datafusion` to bypass optd for comparison. Use a fresh
evidence directory for each run so the probe does not overwrite earlier results.

Keep evidence out of Git. Before opening a PR, replace the temporary probe
with focused regression coverage or remove it, and remove this handoff note.
