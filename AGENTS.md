# Repository Guidance

Keep this file short. Read only the guides relevant to your change.

## Working Agreement

- Inspect relevant code and nearby tests before editing. Make the smallest coherent change,
  verify it, and fix regressions you cause.
- Routine local builds, lint, and tests need no separate approval. Local tests use repository
  fixtures without production access.
- Preserve unrelated work. Change generated lockfile sections only as required by dependency changes.
- Stop and ask if requirements are ambiguous or an action could affect external systems,
  credentials, or user data. Otherwise proceed with the reversible local choice.
- Report changed files, checks actually run, and remaining limitations.

## Where to Look

- [Workspace and commands](docs/development.md)
- [Optimizer framework and passes](docs/optimizer.md) and [analyses](docs/analysis_framework.md)
- [Join ordering](docs/join_ordering_design.md) and [query hypergraphs](docs/query_hypergraph.md)
- [Substrait conversion](docs/substrait_integration.md)
- [Holistic unnesting](docs/holistic_unnesting.md) and [direct execution](docs/unnesting_before_direct_physical_execution.md)
- [SQLLogicTest failures](docs/debugging-slt.md). Read linked investigations only for matching symptoms.

Trust implementation over proposals and history. Update the relevant guide when behavior or
architecture changes. Reserve `.agents/skills/` for specialized, recurring workflows that need
their own instructions, references, or scripts.

## Code Conventions

- Use standard Rust formatting, four-space indentation, and `snake_case` names.
- Keep public APIs explicit and document public behavior.
- Keep optimizer rewrites [append-only](docs/optimizer.md#append-only-invariant).
  Never mutate existing IR payloads.
- Put narrow unit tests beside the code under `#[cfg(test)]`. Put DataFusion bridge and
  SQL behavior tests in `optd/connectors/datafusion/tests/`.

## Verification

Choose [checks and scope](docs/development.md#selecting-verification) by change:

- Rust: check formatting and run Clippy before handoff.
- Core: run focused tests, including `--no-default-features` for code that must work without serialization.
- DataFusion SQL: start with a focused release-mode SLT.
- Run `actionlint` only for GitHub Actions changes.

For optimizer or SQL regressions, write a narrow failing test first when practical.
Confirm the execution path, fix the bug, and report the before and after results.
