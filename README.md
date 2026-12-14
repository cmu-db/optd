# optd

`optd` is a Rust workspace for relational query plans and query optimizer experiments. The
DataFusion connector runs SQL tests against pinned TPC-H and Join Order Benchmark (JOB) data.

## Run local tests

Install [rustup](https://rustup.rs/), a native build toolchain, Git, Bash, curl, `just`, and
`protoc` 3.15 or newer with its standard includes. Setup uses `sha256sum` or `shasum`.

- **macOS** with Homebrew: install Xcode Command Line Tools, then run `brew install just protobuf`.
- **Ubuntu 24.04**: run `sudo apt install build-essential git curl protobuf-compiler libprotobuf-dev`
  and `cargo install --locked just` after installing rustup.

```sh
git clone https://github.com/cmu-db/optd.git
cd optd
rustup show active-toolchain
cargo +stable install --locked cargo-nextest
just setup
just smoke-test
```

Rustup selects the toolchain in `rust-toolchain.toml`. `just setup` checks prerequisites and
verifies both datasets. The first run downloads about 1 GiB from Hugging Face. `just smoke-test`
runs core tests, a TPC-H result query and a JOB EXPLAIN comparison in release mode. The first
build can take several minutes. Neither command requires PostgreSQL.

Run `just test` for the full release workspace suite. PostgreSQL catalog coverage requires a
[disposable database](docs/development.md#datafusion-compatibility). Run `just` to list other commands.

For TPC-H alone, run `just setup tpch` and `just test-tpch`. For JOB alone, run `just setup job`
and `just test-job`. Rerun setup in each new worktree or after switching branches. Cargo never
downloads benchmark data. If verification fails, [preserve the old files and restore the pinned
fixtures](docs/data_generation.md#verification-and-recovery) before changing test expectations.

See the [development guide](docs/development.md) for workspace structure and focused checks.
