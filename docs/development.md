# Development Guide

This document contains contributor details that are useful for implementation work but too specific
to load as repository-wide agent instructions.

For a new checkout, follow the [local test setup](../README.md#run-local-tests). Run `just setup`
before `just smoke-test`. To run only core tests, skip the benchmark data download.

## Workspace

The workspace uses Rust 2024 with the pinned toolchain in `rust-toolchain.toml`.

- `optd/core/` is package `optd-core` (crate name `optd_core`). Its `src/lib.rs` defines and re-exports the core IR, analyses, catalog, display support, Substrait conversion, and optimizer APIs.
- `optd/core/src/optimize/` contains optimizer passes.
- `optd/core/examples/basic.rs` builds and displays sample plans.
- `optd/core/examples/rename.rs` demonstrates the rename operator.
- `optd/connectors/datafusion/` is package `optd-datafusion`. It contains the DataFusion bridge, direct physical planner, runtime statistics, profiling tools, and SQLLogicTest harness.
- `optd/sampling/` is package `optd-sampling` (table sample types and reservoir sampling for cardinality estimation).
- `optd/crates/` is reserved for future authored support crates.
- `docs/` holds durable architecture, development, debugging, and investigation material.
- `.agents/skills/` is reserved for specialized agent workflows that justify a discoverable skill package; ordinary project documentation belongs in `docs/`.

Inspect current source rather than copying volatile lists into new guidance. In particular,
`optd/connectors/datafusion/src/runner.rs::default_pass_manager` is the canonical optimizer pipeline.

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
its standard protobuf includes. Benchmark tests need the pinned fixtures from
`./scripts/setup_test_data.sh tpch` or, for full SLTs, `./scripts/setup_test_data.sh`.
PostgreSQL catalog tests require `OPTD_TEST_POSTGRES_URL` pointing to a disposable
local instance; without it, report those tests as unverified, not PostgreSQL coverage.

## Common Commands

Build and examples:

```sh
cargo build --workspace
cargo run -p optd-core --example basic
cargo run -p optd-core --example rename
```

Formatting and linting:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
actionlint # only when GitHub Actions files change
```

Core tests:

```sh
cargo test -p optd-core
cargo test -p optd-core --no-default-features
```

DataFusion and workspace tests. Prepare the [pinned fixtures](data_generation.md) before running
full SLTs. Rerun setup to verify existing files before investigating snapshot differences.

```sh
./scripts/setup_test_data.sh
cargo nextest run --release -p optd-datafusion --test slt
cargo nextest run --release --workspace
```

Use release mode for SLT because debug runs are slow. Prefer a test filter or the narrowest affected
SLT file while iterating, then widen coverage according to risk. See `docs/debugging-slt.md` for
execution-path comparison, expected-output regeneration, and failure triage.

For estimator evaluation, use the per-subtree q-error harness described in
[`cardinality_regression.md`](cardinality_regression.md). It executes each optimized operator
subtree independently and reports distributions grouped by the number of joins in the subtree.

## Selecting Verification

Verification should be proportional to the changed surface:

1. Run the narrow test that covers the behavior while iterating.
2. Run formatting for Rust edits.
3. Run Clippy for substantive Rust changes.
4. Run the package or connector suite when shared behavior changed.
5. Run the release workspace suite for optimizer or SQL-semantics changes with broad impact, or before a handoff that requires full regression evidence.

Do not run `actionlint` for source-only changes. For SQL-visible regressions, follow
`docs/debugging-slt.md` and verify that the test reaches the intended execution path.

## Pull Requests and Commits

Use a short imperative commit title and keep commits focused. A pull request should summarize the
behavioral change, important design decisions, and commands actually run. Include plan output only
when display or planning output changed materially.
