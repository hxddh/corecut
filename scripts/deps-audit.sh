#!/usr/bin/env bash
# Dependency rules D1-D4 (spec §2.1). Fails when a forbidden crate appears.
set -euo pipefail

fail=0
check() { # crate, forbidden regex, rule
  local crate="$1" pattern="$2" rule="$3" tree hits
  tree=$(cargo tree -p "$crate" -e normal --prefix none --no-dedupe)
  hits=$(echo "$tree" | awk '{print $1}' | sort -u | grep -E "^(${pattern})$" || true)
  if [[ -n "$hits" ]]; then
    echo "::error::${rule}: ${crate} depends on: $(echo "$hits" | tr '\n' ' ')"
    fail=1
  else
    echo "ok   ${rule} (${crate})"
  fi
}

# D1: the proto crate is prost only; no Lance crates or protobuf compilers.
check corecut-proto 'lance.*|prost-build|protoc.*|protobuf-src' D1
# D2: no UI or windowing crates in core.
check corecut-core 'nsh.*|gtk.*|gdk.*|glib.*|winit|gpui.*|wgpu.*|tao|wry' D2
# D3: no storage SDKs with write/delete operations in core.
check corecut-core 'aws-sdk-.*|object_store|opendal|azure_.*|google-cloud-.*|rusoto.*' D3

# D4: parquet is built without its default codecs (snap, brotli, lz4, flate2);
# arrow and zstd are allowed for the archive tables. Other crates may need codecs of their own
# (apache-avro uses snappy for Iceberg manifests).
features=$(cargo tree -p corecut-core -e normal,features --prefix none \
  | sed -n 's/^parquet feature "\([^"]*\)".*/\1/p' | sort -u)
bad=$(echo "$features" | grep -E '^(default|snap|brotli|lz4|flate2.*)$' || true)
if [[ -n "$bad" ]]; then
  echo "::error::D4: parquet features enabled: $(echo "$bad" | tr '\n' ' ')"
  fail=1
else
  echo "ok   D4 (parquet features: $(echo "$features" | tr '\n' ' '))"
fi

# D5: DuckDB is bundled with Arrow appender only; no network or extension bundles.
duck=$(cargo tree -p corecut-core -e normal,features --prefix none \
  | sed -n 's/^duckdb feature "\([^"]*\)".*/\1/p' | sort -u)
bad=$(echo "$duck" | grep -E '^(httpfs|extensions-full|json|parquet|icu|bundled-icu|loadable-extension|download-lib)$' || true)
if [[ -n "$bad" ]]; then
  echo "::error::D5: duckdb features enabled: $(echo "$bad" | tr '\n' ' ')"
  fail=1
else
  echo "ok   D5 (duckdb features: $(echo "$duck" | tr '\n' ' '))"
fi

# D6: the CLI has no UI dependencies either.
check corecut-cli 'nsh.*|gtk.*|gdk.*|glib.*|winit|gpui.*|wgpu.*|tao|wry' D6

exit "$fail"
