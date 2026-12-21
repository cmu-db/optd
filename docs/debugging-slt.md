# Debugging SQLLogicTest Failures

Use this guide for failures under `optd/connectors/datafusion/tests/slt/`. For general command and
verification selection, see the [development guide](development.md#selecting-verification).

## Reproduce Narrowly

For JOB or TPC-H, run `./scripts/setup_test_data.sh job` or `./scripts/setup_test_data.sh tpch`
first. A [fixture mismatch](data_generation.md) can change both query results and EXPLAIN output.

Run SLTs in release mode because debug execution is slow. Use a path substring to select the
narrowest file that reproduces the behavior. For example:

```sh
cargo nextest run --release -p optd-datafusion --test slt features/physical_planning.slt
```

The runner tries direct DataFusion physical planning by default. Unsupported shapes can fall back
to logical conversion. To compare with forced logical conversion, pass `--logical` directly to the
[SLT harness](../optd/connectors/datafusion/tests/slt.rs) through `cargo test`:

```sh
cargo test --release -p optd-datafusion --test slt -- --logical features/physical_planning.slt
```

Only `job/results/19d.slt` is disabled because it runs too long under physical planning.
`job/explain_flat/19d.slt` still runs. Do not re-enable the results test for unrelated verification.

## Locate the Boundary

Determine where the observed plan or result first becomes wrong:

1. DataFusion logical-plan import
2. optd optimization
3. direct physical planning or logical-plan export
4. DataFusion execution
5. expected-output comparison

For optimizer failures, check the [DataFusion pipeline](optimizer.md#datafusion-pipeline).
Use `explain_steps` for pass-by-pass state, not SQL `EXPLAIN`.

Consult these historical investigations only when the symptom matches. File names such as
`to_df.rs` and `.slt.disabled` refer to the original failures, not the current checkout.

- [IR conversion and execution fallback failures](try_via_ir_failures.md)
- [Join Order Benchmark result discrepancies](job_result_failures.md)

## Add a Regression

For SQL-visible behavior, add or update the narrowest SLT case. When practical:

1. Add the case before changing the implementation.
2. Confirm that it fails for the expected reason.
3. Confirm that it reaches the physical or logical path under investigation.
4. Implement the fix and rerun the focused case.
5. Widen to connector or workspace coverage according to impact.

Matching rows alone cannot prove that direct conversion ran. For a path-specific regression,
assert `IrExecutionPath` in a [runner test](../optd/connectors/datafusion/src/runner.rs), as in
`physical_path_executes_join`. `Physical` means direct conversion, `PhysicalUnsupported` means
fallback, and `Logical` means the runner skipped direct conversion.

## Regenerate Expected Output

Do not overwrite expected output until the difference is understood and intended. Regenerate with
optd, unmodified DataFusion, or DuckDB as appropriate. Put the filter **after** `--override`.
Without a filter, the harness updates all enabled files. Choose **one** command and replace the
example path with your test file.

```sh
cargo test --release -p optd-datafusion --test slt -- --override features/physical_planning.slt
cargo test --release -p optd-datafusion --test slt -- --override --engine datafusion features/physical_planning.slt
cargo test --release -p optd-datafusion --features duckdb --test slt -- --override --engine duckdb features/physical_planning.slt
```

Review generated changes before accepting them. A changed expected result is not itself evidence that
the implementation is correct.
