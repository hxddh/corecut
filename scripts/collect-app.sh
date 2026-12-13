#!/usr/bin/env bash
# Moves the distributable files `nsh package` wrote into <build> to <dist>,
# named corecut-app-<version>-<target>.<ext>; wraps the macOS .app in a dmg.
set -euo pipefail
target="$1" build="$2" dist="$3"
version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
base="corecut-app-${version}-${target}"
mkdir -p "$dist"
echo "nsh package wrote:"; ls -la "$build"
shopt -s nullglob
case "$target" in
  linux)
    for f in "$build"/*.deb; do cp "$f" "$dist/${base}-amd64.deb"; done
    for f in "$build"/*.AppImage; do cp "$f" "$dist/${base}-x86_64.AppImage"; done
    for f in "$build"/*.tar.gz; do cp "$f" "$dist/${base}-x86_64.tar.gz"; done
    ;;
  macos)
    apps=("$build"/*.app)
    [[ ${#apps[@]} -eq 1 ]] || { echo "expected one .app in $build"; exit 1; }
    stage=$(mktemp -d)
    cp -R "${apps[0]}" "$stage/"
    ln -s /Applications "$stage/Applications"
    # hdiutil's own estimate of the image size from a folder can fall
    # short ("No space left on device" inside the image): size it from
    # what the folder holds, with room for the file system.
    mb=$(( $(du -sm "$stage" | cut -f1) * 12 / 10 + 64 ))
    hdiutil create -volname Corecut -srcfolder "$stage" -size "${mb}m" -fs HFS+ -format UDZO -ov "$dist/${base}-$(uname -m).dmg"
    ;;
  windows)
    for f in "$build"/*.zip; do cp "$f" "$dist/${base}-x86_64.zip"; done
    for f in "$build"/*-setup.exe; do cp "$f" "$dist/${base}-x86_64-setup.exe"; done
    ;;
esac
found=("$dist"/*)
[[ ${#found[@]} -gt 0 ]] || { echo "no packages found in $build"; exit 1; }
ls -la "$dist"
