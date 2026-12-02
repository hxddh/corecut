#!/usr/bin/env bash
# Packs target/<target>/release/<exe> with the licence and README into dist/.
set -euo pipefail
target="$1" exe="$2"
version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
name="corecut-${version}-${target}"
mkdir -p "dist/${name}"
cp "target/${target}/release/${exe}" README.md "dist/${name}/"
[[ -f LICENSE ]] && cp LICENSE "dist/${name}/"
cd dist
if [[ "$exe" == *.exe ]]; then
  7z a -tzip "${name}.zip" "${name}" >/dev/null
else
  tar czf "${name}.tar.gz" "${name}"
fi
rm -rf "${name}"
