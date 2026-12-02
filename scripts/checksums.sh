#!/usr/bin/env bash
# Writes SHA256SUMS for every file in a directory (excluding itself).
set -euo pipefail
cd "$1"
rm -f SHA256SUMS
files=()
for f in *; do [[ -f "$f" && "$f" != SHA256SUMS ]] && files+=("$f"); done
if command -v sha256sum >/dev/null; then
  sha256sum "${files[@]}" > SHA256SUMS
else
  shasum -a 256 "${files[@]}" > SHA256SUMS
fi
cat SHA256SUMS
