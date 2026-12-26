#!/usr/bin/env python3
"""Wheels around the released command line binaries, for `pip install corecut`.

    build-wheels.py DIST OUT

DIST holds the archives scripts/package-cli.sh made. A wheel carries the same
binary and nothing else: no Python code, any Python 3.
"""

import base64
import hashlib
import io
import re
import sys
import tarfile
import zipfile
from pathlib import Path

# As the binaries are built: see release.yml.
TAGS = {
    "x86_64-unknown-linux-gnu": "manylinux_2_34_x86_64",
    "aarch64-unknown-linux-gnu": "manylinux_2_34_aarch64",
    "aarch64-apple-darwin": "macosx_11_0_arm64",
    "x86_64-pc-windows-msvc": "win_amd64",
}


def contents(archive):
    """The files of an archive, by name without its directory."""
    if archive.suffix == ".zip":
        with zipfile.ZipFile(archive) as z:
            return {Path(n).name: z.read(n) for n in z.namelist() if not n.endswith("/")}
    with tarfile.open(archive) as t:
        return {Path(m.name).name: t.extractfile(m).read() for m in t if m.isfile()}


def wheel(archive, version, tag, out):
    files = contents(archive)
    exe = next(n for n in files if n in ("corecut", "corecut.exe"))
    info = f"corecut-{version}.dist-info"
    metadata = f"""Metadata-Version: 2.4
Name: corecut
Version: {version}
Summary: Undelete, check and rescue Iceberg, Delta and Lance tables, and make them read less
Home-page: https://github.com/hxddh/corecut
Project-URL: Source, https://github.com/hxddh/corecut
Project-URL: Release notes, https://github.com/hxddh/corecut/releases
License-Expression: Apache-2.0
License-File: LICENSE
Requires-Python: >=3.8
Description-Content-Type: text/markdown

""".encode() + files["README.md"]
    entries = [
        (f"corecut-{version}.data/scripts/{exe}", files[exe], 0o755),
        (f"{info}/licenses/LICENSE", files["LICENSE"], 0o644),
        (f"{info}/METADATA", metadata, 0o644),
        (f"{info}/WHEEL", f"Wheel-Version: 1.0\nGenerator: corecut\nRoot-Is-Purelib: false\nTag: py3-none-{tag}\n".encode(), 0o644),
    ]
    record = io.StringIO()
    for name, data, _ in entries:
        h = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
        record.write(f"{name},sha256={h},{len(data)}\n")
    record.write(f"{info}/RECORD,,\n")
    entries.append((f"{info}/RECORD", record.getvalue().encode(), 0o644))
    path = out / f"corecut-{version}-py3-none-{tag}.whl"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        for name, data, mode in entries:
            i = zipfile.ZipInfo(name, (2020, 1, 1, 0, 0, 0))
            i.compress_type = zipfile.ZIP_DEFLATED
            i.external_attr = (0o100000 | mode) << 16
            z.writestr(i, data)
    print(path)


def main():
    dist, out = Path(sys.argv[1]), Path(sys.argv[2])
    version = re.search(r'^version = "(.*)"', Path("Cargo.toml").read_text(), re.M)[1]
    for target, tag in TAGS.items():
        found = [p for p in (dist / f"corecut-{version}-{target}{e}" for e in (".tar.gz", ".zip")) if p.exists()]
        if not found:
            sys.exit(f"no archive for {target} in {dist}")
        wheel(found[0], version, tag, out)


if __name__ == "__main__":
    main()
