#!/usr/bin/env bash
# Verify that publishable crates work from their packaged crates.io archives.

set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

pkg_version() {
  cargo pkgid -p "$1" | sed 's/.*#//'
}

package_crate() {
  local package="$1"
  shift
  cargo package -p "$package" --locked --allow-dirty "$@"
}

unpack_crate() {
  local package="$1"
  local version="$2"
  local crate_file="${CARGO_TARGET_DIR:-$root/target}/package/${package}-${version}.crate"

  if [[ ! -f "$crate_file" ]]; then
    echo "missing packaged crate: $crate_file" >&2
    exit 1
  fi

  tar -xzf "$crate_file" -C "$unpacked"
}

write_consumer_main() {
  local dir="$1"
  mkdir -p "$dir/src"
  printf 'fn main() {}\n' >"$dir/src/main.rs"
}

write_patch_table() {
  cat <<EOF

[patch.crates-io]
shardmap = { path = "$unpacked/shardmap-$shardmap_version" }
shardcache-client-rs = { path = "$unpacked/shardcache-client-rs-$client_version" }
EOF
}

# Check Cargo's actual resolution. Only the named unpacked packages and the test
# application may come from local paths. Everything else must be on crates.io.
verify_sources() {
  python3 -c '
import json, pathlib, sys
local = set()
for p in json.load(sys.stdin)["packages"]:
    if p["source"] is None:
        local.add(pathlib.Path(p["manifest_path"]).resolve().parent)
    elif p["source"] != "registry+https://github.com/rust-lang/crates.io-index":
        sys.exit("unexpected source for {}: {}".format(p["name"], p["source"]))
if local != {pathlib.Path(p).resolve() for p in sys.argv[1:]}:
    sys.exit(f"unexpected local dependencies: {local}")
' "$@"
}

check_consumer() {
  local name="$1"
  local manifest="$tmp/$name/Cargo.toml"

  echo "checking packaged consumer: $name"
  cargo check --manifest-path "$manifest"
}

check_shardcache_binary() {
  local manifest="$unpacked/shardcache-$shardcache_version/Cargo.toml"

  echo "checking packaged binary: shardcache default"
  cargo check --manifest-path "$manifest" "${patches[@]}"

  echo "checking packaged binary: shardcache redis-server"
  cargo check --manifest-path "$manifest" "${patches[@]}" \
    --no-default-features \
    --features redis-server,redis-functions,redis-modules-all

  echo "checking packaged binary: shardcache SCNP TLS overflow"
  cargo check --manifest-path "$manifest" "${patches[@]}" \
    --no-default-features \
    --features redis-server,kv-overflow,scnp-tls
  cargo metadata --manifest-path "$manifest" "${patches[@]}" --locked --format-version 1 \
    --no-default-features --features redis-server,kv-overflow,scnp-tls |
    verify_sources "$unpacked/shardcache-$shardcache_version" "$unpacked/shardmap-$shardmap_version" \
      "$unpacked/shardcache-client-rs-$client_version"
}

shardmap_version="$(pkg_version shardmap)"
shardcache_version="$(pkg_version shardcache)"
client_version="$(pkg_version shardcache-client-rs)"

tmp="$(mktemp -d "${TMPDIR:-/tmp}/shard-kv-publish-artifacts.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT
unpacked="$tmp/unpacked"
mkdir -p "$unpacked"

# Cargo resolves the locked workspace while creating the archives. Supply its
# existing paths for versions that have yet to reach the index. After packaging,
# resolve every consumer against the extracted files, leaving manifests intact.
package_crate shardcache-client-rs
unpack_crate shardcache-client-rs "$client_version"
patches=(--config "patch.crates-io.shardcache-client-rs.path=\"$unpacked/shardcache-client-rs-$client_version\"")

package_crate shardmap --all-features \
  --config "patch.crates-io.shardcache-client-rs.path=\"$root/crates/shardcache-client-rs\""
unpack_crate shardmap "$shardmap_version"
patches+=(--config "patch.crates-io.shardmap.path=\"$unpacked/shardmap-$shardmap_version\"")

package_crate shardcache --no-verify \
  --config "patch.crates-io.shardcache-client-rs.path=\"$root/crates/shardcache-client-rs\"" \
  --config "patch.crates-io.shardmap.path=\"$root/crates/shardmap\""
unpack_crate shardcache "$shardcache_version"

# Run the packaged example as the entire application in a separate Cargo project.
retained="$unpacked/retained-consumer"
mkdir -p "$retained/src"
cp "$unpacked/shardmap-$shardmap_version/examples/retained_upgrade.rs" "$retained/src/main.rs"
cat >"$retained/Cargo.toml" <<EOF
[workspace]

[package]
name = "retained-consumer"
version = "0.0.0"
edition = "2024"
publish = false

[dependencies]
shardmap = { path = "../shardmap-$shardmap_version", version = "=$shardmap_version", default-features = false, features = ["codec", "succession"] }
tempfile = "3.27"
EOF
cargo run --manifest-path "$retained/Cargo.toml"
cargo metadata --locked --format-version 1 --manifest-path "$retained/Cargo.toml" |
  verify_sources "$retained" "$unpacked/shardmap-$shardmap_version"

check_shardcache_binary

# Check the untyped API in isolation as well.
cargo check --manifest-path "$unpacked/shardmap-$shardmap_version/Cargo.toml" --no-default-features --features succession \
  --config "patch.crates-io.shardcache-client-rs.path=\"$unpacked/shardcache-client-rs-$client_version\""

default_consumer="$tmp/default-consumer"
mkdir -p "$default_consumer"
write_consumer_main "$default_consumer"
cat >"$default_consumer/Cargo.toml" <<EOF
[package]
name = "shard-kv-publish-default-consumer"
version = "0.0.0"
edition = "2024"
publish = false

[dependencies]
shardmap = "=$shardmap_version"
shardcache-client-rs = "=$client_version"
EOF
write_patch_table >>"$default_consumer/Cargo.toml"

redis_consumer="$tmp/redis-consumer"
mkdir -p "$redis_consumer"
write_consumer_main "$redis_consumer"
cat >"$redis_consumer/Cargo.toml" <<EOF
[package]
name = "shard-kv-publish-redis-consumer"
version = "0.0.0"
edition = "2024"
publish = false

[dependencies]
shardmap = { version = "=$shardmap_version", default-features = false, features = ["redis-server", "redis-functions", "redis-modules-all"] }
shardcache-client-rs = "=$client_version"
EOF
write_patch_table >>"$redis_consumer/Cargo.toml"

check_consumer default-consumer
check_consumer redis-consumer

kv_overflow_consumer="$tmp/kv-overflow-consumer"
mkdir -p "$kv_overflow_consumer"
write_consumer_main "$kv_overflow_consumer"
cat >"$kv_overflow_consumer/Cargo.toml" <<EOF
[package]
name = "shard-kv-publish-kv-overflow-consumer"
version = "0.0.0"
edition = "2024"
publish = false

[dependencies]
shardmap = { version = "=$shardmap_version", features = ["kv-overflow-redis"] }
EOF
write_patch_table >>"$kv_overflow_consumer/Cargo.toml"

check_consumer kv-overflow-consumer

scnp_tls_consumer="$tmp/scnp-tls-consumer"
mkdir -p "$scnp_tls_consumer"
write_consumer_main "$scnp_tls_consumer"
cat >"$scnp_tls_consumer/Cargo.toml" <<EOF
[package]
name = "shard-kv-publish-scnp-tls-consumer"
version = "0.0.0"
edition = "2024"
publish = false

[dependencies]
shardmap = { version = "=$shardmap_version", default-features = false, features = ["scnp-tls"] }
EOF
write_patch_table >>"$scnp_tls_consumer/Cargo.toml"

check_consumer scnp-tls-consumer

# Report exactly the three verified archives, in registry publication order.
(
  cd "${CARGO_TARGET_DIR:-$root/target}/package"
  sha256sum "shardcache-client-rs-$client_version.crate" "shardmap-$shardmap_version.crate" "shardcache-$shardcache_version.crate"
)
