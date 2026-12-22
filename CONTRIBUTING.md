# Contributing

Thanks for taking the time to contribute to `durable-engine`!

Contributions of all kinds are welcome—bug reports, documentation fixes, tests, storage backends, and core improvements.

## Code of Conduct

This project follows the [Rust Code of Conduct](https://www.rust-lang.org/policies/code-of-conduct). Please be respectful and constructive in issues, pull requests, and reviews.

## Opening Issues

* **Bug reports**: Please include a minimal reproduction or failing test case, your Rust version (`rustc --version`), and which `Storage` backend you used.
* **Feature requests and design changes**: Open an issue before writing a large patch so we can discuss whether the change belongs in `durable-core` or in a separate crate.

## Submitting Pull Requests

1. Fork the repository and create a branch from `main`.
2. Keep changes focused on a single topic. If you are refactoring and adding a feature, prefer separate commits or pull requests.
3. Read [ARCHITECTURE.md](ARCHITECTURE.md) before modifying replay, leasing, or storage transactions.
4. Add tests for new behavior and bug fixes in `crates/durable-core/tests/`, `crates/durable-engine/tests/integration.rs`, or `crates/durable-ui/tests/api.rs`.
5. Run the local test, feature-matrix, and lint suite before pushing:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy --workspace --no-default-features --all-targets -- -D warnings
cargo clippy --workspace --all-features --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace --all-features
cargo test --workspace
cargo test --workspace --no-default-features
cargo test --workspace --all-features
```

### Testing `durable-ui`

```bash
cargo test -p durable-ui
cargo test -p durable-ui --no-default-features
```

### Testing PostgreSQL Changes

If your changes touch `crates/durable-postgres`, run the ignored PostgreSQL integration test against a local instance:

```bash
DATABASE_URL=postgres://postgres:postgres@localhost:5432/durable \
  cargo test --workspace -- --ignored
```

## Documentation

API documentation lives in crate-level and item-level rustdoc comments, and the user guide (*The Durable Engine Book*) lives in `docs/` as an [`mdBook`](https://rust-lang.github.io/mdBook/) project.

```bash
# Build and preview Rustdoc API docs locally
cargo doc --no-deps --workspace --all-features --open

# Run all workspace doctests
cargo test --doc --workspace
cargo test --doc --workspace --no-default-features

# Live-preview the mdBook user guide (requires `cargo install mdbook`)
mdbook serve docs --open

# Verify the mdBook build cleanly
mdbook build docs
```

## Implementing a New Storage Backend

If you are building a new `Storage` implementation (either as a workspace crate or an external crate):

* Implement `durable_core::Storage` and use `crates/durable-core/src/memory.rs` and `crates/durable-postgres/src/lib.rs` as references.
* Enable `durable-core = { features = ["conformance"] }` in `[dev-dependencies]` and run `durable_core::conformance::run_all(&storage).await` in your test suite to verify queue isolation, monotonic `attempt` & expired-lease fencing, journal uniqueness, atomic validated signal consumption, terminal-workflow signal rejection, pagination/summary, anti-lost-wakeup, and concurrent claim mutual exclusion invariants.

## Licensing

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this project by you, as defined in the Apache-2.0 license, shall be dual licensed under MIT and Apache-2.0, without any additional terms or conditions.
