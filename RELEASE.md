# Release Checklist

Use this checklist before publishing the repository or the crates.io crates.

## Repository Hygiene

- `git status -sb` shows only intended changes.
- `git ls-files` contains no raw `results/` directories, `.claude` files,
  `.DS_Store`, build products, generated LaTeX sidecars, generated PDFs, or
  local logs.
- Public performance claims point to curated summaries or archived artifacts,
  not unreviewed raw host captures.
- Public documentation lives in rustdoc, `README.md`, and crate READMEs;
  private reports and integration experiments stay outside the public tree.
- `./scripts/check-oss-boundary.sh` confirms that no private availability
  implementation, feature, dependency, or package is present.
- `README.md`, `CONTRIBUTING.md`, `SECURITY.md`, and `LICENSE` are present.

## Validation

```bash
./scripts/proof-gate.sh release
```

For full release confidence, also run any Redis compatibility or performance
validation suites that support the release announcement. Keep raw artifacts
outside the public repository unless they have been intentionally curated.
For the 0.6.0 overflow feature catalog and upgrade notes, see
`docs/RELEASE_0_6.md`. The complete overflow architecture, operating contract,
known limits, security requirements, and benchmark commands are in
`docs/KV_OVERFLOW.md`.

Release validation also requires the following checks. The release script runs
some of them; run the remaining commands separately and retain their results for
the final source revision:

```bash
cargo fmt --check
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
./scripts/check-oss-boundary.sh
./scripts/check-feature-matrix.sh
./scripts/check-publish-artifacts.sh
./scripts/generate-dependency-docs.sh --check
```

Run the filesystem-backed KV/object-overflow integration tests for every
release. The RustFS/S3 smoke test remains ignored and environment-gated; run it
against the release endpoint before advertising that backend for a production
deployment. Confirm the all-feature dependency tree contains no `openssl-sys`,
`openssl`, or `native-tls` packages.

Use `./benchmarks/scripts/run-redis-command-benchmark-bundle.sh` for command
matrix performance proofs so each run carries metadata, raw CSV, Markdown,
JSON, and compatibility-manifest artifacts together.

Docker Compose is currently a local/private deployment path only. Do not add a
Docker Hub or remote registry publish step until the compatibility surface and
release policy explicitly call for it.

## Publishing

Choose an unpublished package version and require that version of the internal
dependencies that provide the release's features. Before the registry handoff,
`./scripts/check-publish-artifacts.sh` validates the archives and consumers with
temporary Cargo patches. Packaging uses the locked workspace. The external
consumers and server resolve the new versions from unpacked archives. The
[typed upgrade example](crates/shardmap/README.md#try-a-typed-upgrade-from-the-package)
exercises commit, abort and profile refusal on 64-bit Linux.

Run the check from a clean release revision. Record its commit, Rust version
and the three printed SHA-256 digests in publication order. Keep the matching
`.crate` files from `$CARGO_TARGET_DIR/package` (by default `target/package`).
The check leaves the registry unchanged. Each ordinary publish dry run below
requires its dependencies to have reached the crates.io index in this order.

```bash
cargo publish -p shardcache-client-rs --dry-run
cargo publish -p shardcache-client-rs

# Wait for the new shardcache-client-rs version to appear in the crates.io index.
cargo publish -p shardmap --dry-run
cargo publish -p shardmap

# Wait for the new shardmap version to appear in the crates.io index.
cargo publish -p shardcache --dry-run
cargo publish -p shardcache
```

`shardmap`, `shardcache-client-rs`, and `shardcache` are the crates.io crates
for this release. `shardcache-runtime`, `shardcache-py`, `shardcache-c`, and
`shardcache-formal` are workspace support packages with `publish = false`.
Only publish after the dry runs succeed and the final changelog or performance
claims have been checked against source artifacts. The order is required:
`shardmap` has an optional dependency on `shardcache-client-rs`, and
`shardcache` depends on `shardmap`.
