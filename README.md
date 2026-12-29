# Corecut

**Which tables are broken, and how to get them back.** For Iceberg, Delta Lake
and Lance on S3, Google Cloud, Azure, Hugging Face or disk. No Spark, no
catalog, no server: one program that only reads your tables.

## Install

```sh
pip install https://github.com/hxddh/corecut/releases/download/v13.2.0/corecut-13.2.0-py3-none-manylinux_2_34_x86_64.whl
```

That is Linux x86_64. Wheels for other platforms, plain archives and the
desktop app are on the [releases page](https://github.com/hxddh/corecut/releases),
with `SHA256SUMS`. It is not on PyPI.

| Platform | CLI | Desktop app |
|---|---|---|
| Linux x86_64 | `corecut-<v>-x86_64-unknown-linux-gnu.tar.gz` | `corecut-app-<v>-linux-amd64.deb`, `…-linux-x86_64.tar.gz` |
| Linux arm64 | `corecut-<v>-aarch64-unknown-linux-gnu.tar.gz` | — |
| macOS (Apple silicon) | `corecut-<v>-aarch64-apple-darwin.tar.gz` | `corecut-app-<v>-macos-arm64.dmg` |
| Windows x86_64 | `corecut-<v>-x86_64-pc-windows-msvc.zip` | `corecut-app-<v>-windows-x86_64-setup.exe`, `….zip` |

The Linux CLI needs glibc 2.34 or later (Ubuntu 22.04+, Debian 12+, RHEL 9
and its rebuilds, Amazon Linux 2023); the Linux app needs GTK 4.14 and
glibc 2.39 (Ubuntu 24.04+, Debian 13+, Fedora 40+). The macOS app is not notarized; after copying it
to Applications, run once:

```sh
xattr -cr /Applications/Corecut.app
```

## Repair

```sh
corecut check s3://bucket/warehouse
```

Checks every table below: which miss a file, and how many rows that costs. It
exits with 6 when one is broken, for a scheduled job. Then run what it prints:

1. **`corecut undelete`** finds the deleted files the storage still keeps (S3
   versioning, Google Cloud and Azure soft delete) and writes one script that
   brings them back. Read it, run it. Tables deleted whole are listed apart,
   for you to pick.
2. **`corecut rescue`** is for files that are gone for good: it writes the
   metadata of a new table over the rows that are left, and prints how to put
   it next to the old one, check it and open it.

Each command ends with the next one, ready to paste, until `check` says all is
intact. All three take a single table too. Every row is proven by what the
table itself recorded, or reported as lost; when the answer is not certain,
Corecut says so and writes nothing.
[How it works, and its limits](https://github.com/hxddh/corecut/blob/main/docs/guide.md#check-undelete-and-rescue).

## Make a table read less

```sh
corecut scan s3://bucket/db/events -o before.corecut
corecut inspect before.corecut --query "user_id = 42"      # what it reads now
corecut sim before.corecut --order-by user_id --query "user_id = 42" --emit-sql iceberg --table db.events   # the fix, and what it will read
# … run the script with your own engine, scan again …
corecut prove before.corecut after.corecut --order-by user_id --query "user_id = 42" -o proof.html
```

For Iceberg, Delta, Lance and plain Parquet. The desktop app shows this part only;
repair is on the command line. A public table needs no setup:

```sh
corecut scan hf://datasets/lance-format/squad-v2-lance/data/train.lance
```

[What it measures](https://github.com/hxddh/corecut/blob/main/docs/guide.md#what-it-measures) ·
[all commands, queries and credentials](https://github.com/hxddh/corecut/blob/main/docs/guide.md#cli) ·
[desktop app](https://github.com/hxddh/corecut/blob/main/docs/guide.md#desktop-app)

## For agents

`corecut mcp --allow-root /data/lake` serves the same over the Model Context
Protocol, read-only and bounded. [Set-up and tools](https://github.com/hxddh/corecut/blob/main/docs/guide.md#mcp).

## More

Corecut never writes to a table and never runs a fix or a restore itself. It
works offline and sends nothing anywhere but to your storage and catalog.

[Guide](https://github.com/hxddh/corecut/blob/main/docs/guide.md) · [build and test](https://github.com/hxddh/corecut/blob/main/docs/guide.md#build) ·
[specification](https://github.com/hxddh/corecut/blob/main/docs/spec/corecut-v1.1.md)

[Apache-2.0](https://github.com/hxddh/corecut/blob/main/LICENSE)
