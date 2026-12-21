# Development Guide

For a new checkout, follow the [local test setup](../README.md#run-local-tests). Run `just setup`
before `just smoke-test`. To run only core tests, skip the benchmark data download.

## Workspace

The [workspace](../Cargo.toml) uses Rust 2024 with the [pinned toolchain](../rust-toolchain.toml).

- `optd/core/` is package `optd-core` (crate name `optd_core`). Its `src/lib.rs` defines and re-exports the core IR, analyses, catalog, display support, Substrait conversion, and optimizer APIs.
- `optd/core/src/optimize/` contains [optimizer passes](optimizer.md). See the [DataFusion pipeline](optimizer.md#datafusion-pipeline) for registration and execution paths.
- `optd/core/examples/basic.rs` builds and displays sample plans.
- `optd/core/examples/rename.rs` demonstrates the rename operator.
- `optd/connectors/datafusion/` is package `optd-datafusion`. It contains the DataFusion bridge, direct physical planner, runtime statistics, profiling tools, and SQLLogicTest harness.
- `optd/catalog/` is `optd-catalog`, the [persistent metadata catalog](../optd/catalog/README.md).
- `optd/sketches/` is `optd-sketches`, which implements HyperLogLog and SpaceSaving.
- `docs/` holds durable architecture, development, debugging, and investigation material.

## DataFusion Compatibility

The connector pins DataFusion 56.0.0. Core and catalog use Arrow schema 60.2.0 to
share types with DataFusion's Arrow 60 dependency. Keep these versions aligned when
upgrading; the optional DuckDB reference runner still uses its own Arrow 58 types
and converts results to SQLLogicTest strings rather than exchanging Arrow batches.
The existing Rust 1.96 toolchain satisfies DataFusion 56's Rust 1.95 minimum.
Substrait remains at 0.63 because core's protobuf conversion is independent of the
DataFusion execution bridge.

DataFusion 56 uses sqlparser 0.63. Query-history normalization version 2 separates
its serialized SQL templates from version 1's sqlparser 0.61 fingerprints. Existing
history remains readable; new observations do not merge into the old template IDs.

For connector upgrades, run Rust library/integration tests as well as SLTs. In
particular, preserve the runner's physical/logical path assertions, mutation
observation (including read-only EXPLAIN), persistent catalog callbacks, and
query-history failure isolation. A passing SLT can still use the intentional
logical fallback for unsupported physical shapes. DataFusion 56's MemTable supports
`INSERT OVERWRITE` and defers UPDATE/DELETE mutations until execution; failure-injection
tests must execute the returned plan to model a partial write. Keep the observer's
conservative EXPLAIN protection for providers that may still mutate during planning.
The DataFusion 56 SQLLogicTest formatter preserves decimal scale (for example,
`1.20` rather than `1.2`); decimal fixtures retain trailing zeroes without changing
numeric results or weakening comparisons.

Builds need `protoc` with proto3 optional-field support (3.15 or newer), including
its standard protobuf includes. Benchmark tests need the [pinned fixtures](data_generation.md).
PostgreSQL catalog tests require `OPTD_TEST_POSTGRES_URL` pointing to a disposable
local instance; without it, report those tests as unverified, not PostgreSQL coverage.

## Common Commands

Build and examples:

```sh
cargo build --workspace
cargo run -p optd-core --example basic
cargo run -p optd-core --example rename
```

For Rust edits, check formatting and run Clippy before handoff. Run `actionlint` only for
GitHub Actions changes.

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
```

For focused core tests, append a test name or module filter. Use the second command when the
code must work without serialization.

```sh
cargo test -p optd-core
cargo test -p optd-core --no-default-features
```

For full DataFusion SLTs or workspace tests, prepare both datasets first. Rerun setup to verify
existing files before investigating snapshot differences.

```sh
./scripts/setup_test_data.sh
cargo nextest run --release -p optd-datafusion --test slt
cargo nextest run --release --workspace
```

For estimator evaluation, use the per-subtree q-error harness described in
[`cardinality_regression.md`](cardinality_regression.md). It executes each optimized operator
subtree independently and reports distributions grouped by the number of joins in the subtree.

## Selecting Verification

Choose among the [common commands](#common-commands) based on what changed:

1. Start with the narrowest test that exercises the behavior. For DataFusion SQL, run a
   [focused release-mode SLT](debugging-slt.md#reproduce-narrowly). For regressions, verify the
   [execution path](debugging-slt.md#add-a-regression) before accepting a passing result. Review
   any [regenerated expectations](debugging-slt.md#regenerate-expected-output).
2. Run the package or connector suite when shared behavior changes.
3. Run the release workspace suite for broad optimizer or SQL-semantics changes, or when
   handoff requires full regression evidence.

## Pull Requests and Commits

Use a short imperative commit title and keep commits focused. A pull request should summarize the
behavioral change, important design decisions, and commands actually run. Include plan output only
when display or planning output changed materially.
