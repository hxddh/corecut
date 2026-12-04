# Corecut

A read-only physical inspector for columnar data and lakehouse tables:
Parquet, Apache Iceberg v1–v3 and Lance. Corecut reads footers and table
metadata with suffix `Range` requests, never writes to storage, and reduces
every format to one model of files, row groups (fragments) and column chunks.

## What it measures

- **Zone-map overlap.** Every column chunk's `[min, max]` is an interval on
  the column's value axis. The **EBSF** (expected byte scan fraction) is the
  share of the column's bytes a random equality predicate has to read after
  pruning: `1/N` for `N` disjoint chunks, `1.0` when every chunk spans the
  whole range. On partitioned tables EBSF is also measured inside each
  partition, which is what R3 judges. The **skyline** is the overlap depth
  along the axis.
- **Encoding and bytes.** Compressed bytes per column, codecs, dictionary
  pages that fell back to PLAIN, dead (dropped or tombstoned) columns,
  deleted rows, orphan and historical files.
- **Rules R1–R9.** Dictionary degradation, uncompressed columns, out-of-order
  data, small files, index gaps, accumulated deletes, dead columns, snapshot
  retention and orphans. Each finding links to the SQL that proves it.
- **Relayout simulation.** Projects a rewrite (ORDER BY, Z-order or Hilbert,
  codec, Bloom filters, target file size): stage 1 from statistics alone,
  stage 2 calibrated on sampled row groups. Emits DuckDB, Spark, Iceberg,
  Trino or Lance maintenance scripts.

- **Scopes.** Any slice of a dataset — the files a finding points at, one
  partition, one writer, recent files — re-assessed in memory. A partition
  out of order on its own counts as dirty even when clean history dilutes
  the table-wide figures (partitions are judged with partition-sized
  thresholds); the overview lists these **partition hotspots** and every
  scope says which rules make it dirty. Evidence SQL runs on the slice too.
- **Forensics.** Writer cohorts (`created_by`), the commit timeline, refs
  pinning old snapshots, and a fragment × index matrix.
- **Surgical rewrites and the pruning funnel.** Rewrite only the partitions
  worth it, ranked by return, with scripts that name them; follow a point or
  range query through partition, zone-map and Bloom/index pruning. Every
  projection lists the assumptions it rests on.

Snapshots are `.corecut` archives: deterministic, optionally redacted with
a salt, comparable with `corecut diff` or in the app.

## Install

Download from [Releases](https://github.com/hxddh/corecut/releases) and
check against `SHA256SUMS`.

| Platform | CLI | Desktop app |
|---|---|---|
| Linux x86_64 | `corecut-<v>-x86_64-unknown-linux-gnu.tar.gz` | `corecut-app-<v>-linux-amd64.deb`, `…-linux-x86_64.tar.gz` |
| Linux arm64 | `corecut-<v>-aarch64-unknown-linux-gnu.tar.gz` | — |
| macOS (Apple silicon) | `corecut-<v>-aarch64-apple-darwin.tar.gz` | `corecut-app-<v>-macos-arm64.dmg` |
| Windows x86_64 | `corecut-<v>-x86_64-pc-windows-msvc.zip` | `corecut-app-<v>-windows-x86_64-setup.exe`, `….zip` |

The Linux CLI needs glibc 2.34 or later (Ubuntu 22.04+, Debian 12+, RHEL 9
and its rebuilds, Amazon Linux 2023). The macOS app is not notarized; after copying it
to Applications, run once:

```sh
xattr -cr /Applications/Corecut.app
```

## CLI

```sh
corecut scan s3://bucket/warehouse/events -o events.corecut
corecut scan s3://bucket/t --profile analytics --max-requests 2000 --dry-run
corecut scan s3://bucket/warehouse/big_table --no-orphans   # metadata directories only
corecut inspect events.corecut --column event_time
corecut inspect events.corecut --scope dirty            # or partition=dt=2026-01-01, writer=…, recent=24h
corecut inspect events.corecut --forensics              # writer cohorts, commits, pinned refs
corecut inspect events.corecut --matrix                 # fragments, deletes, index coverage
corecut sql events.corecut "SELECT kind, reachability, sum(size_bytes) FROM files GROUP BY ALL"
corecut sql events.corecut "SELECT count(*) FROM files" --scope partition=dt=2026-01-01
corecut sim events.corecut --order-by event_time --curve zorder --codec zstd:3 \
  --sample-mb 256 --emit-sql iceberg --table prod.db.events
corecut sim events.corecut --order-by event_time --rewrite dirty --query range:5+partition \
  --emit-sql iceberg --table prod.db.events
corecut diff before.corecut after.corecut
```

`--no-orphans` skips orphan analysis: Iceberg and Lance tables are then
listed by their metadata directories only, never `data/`, which is much
faster on tables with millions of objects.

Every command accepts `--json` (a `corecut.report/v1` envelope). Exit codes:
0 ok, 1 error, 2 usage, 3 partial (budget reached), 4 cancelled, 5 SQL
rejected.

S3 credentials follow the AWS chain: environment, profile (static keys in
`~/.aws/credentials` or `~/.aws/config`; SSO, role and `credential_process`
profiles through `aws configure export-credentials`), ECS, IMDSv2.
`--profile`, `--endpoint`, `--region`, `--path-style` and `--no-sign`
override it.

## Desktop app

Recent datasets, the appearance, the language and connection settings are
kept between launches. Five views in the order of an investigation — overview, skyline (or the
fragment & index matrix), forensics, simulator, before/after — a scope bar
with a picker for every partition, an evidence drawer with read-only SQL on
the scope in view, and every scan option (File → Scan Options…). Remote
Iceberg and Lance tables show up as soon as their metadata is read; the
orphan listing completes in the background without reading any object
again. Every finding offers **Simulate fix**; **Rescan & Compare** scans
the open table again and diffs it against how it was, in memory, so a
maintenance run can be checked in one step. Drop a folder
to scan it, one `.corecut` to open it, two to compare them in drop order.
English and Simplified Chinese (View → Language; follows the system by
default).

| Action | macOS | Windows / Linux |
|---|---|---|
| Open snapshot | ⌘O | Ctrl+O |
| Scan folder | ⇧⌘O | Ctrl+Shift+O |
| Compare snapshots | ⌘D | Ctrl+D |
| Re-scan | ⌘R | Ctrl+R |
| Close snapshot | ⌘W | Ctrl+W |
| Scan options | ⌘, | Ctrl+, |
| Overview · Skyline · Forensics · Simulator · Diff | ⌘1 – ⌘5 | Ctrl+1 – Ctrl+5 |
| Open location (quick switch) | ⌘K | Ctrl+K |
| Rescan & compare | ⇧⌘R | Ctrl+Shift+R |
| Run the drawer's SQL | ⌘↩ | Ctrl+Enter |
| Evidence drawer | ⌘E | Ctrl+E |
| Cancel / close panel | Esc | Esc |

## MCP

`corecut mcp` serves the tools `scan_dataset`, `get_overview_and_findings`,
`inspect_forensics`, `inspect_column_physics`, `simulate_relayout`, `diff_snapshots` and
`run_evidence_sql` over stdio. Local paths are limited to `--allow-root`
directories; statistic values never leave the server.

```json
{
  "mcpServers": {
    "corecut": {
      "command": "corecut",
      "args": ["mcp", "--allow-root", "/data/lake"]
    }
  }
}
```

`scan_dataset` and `simulate_relayout` take `profile`, `endpoint`, `region`,
`path_style` and `anonymous` for S3; `scan_dataset` also takes
`skip_orphans`. The inspection and simulation tools and `run_evidence_sql`
take `scope`; `simulate_relayout` takes `rewrite` and `query`.

## Build

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked
./scripts/deps-audit.sh
```

The CLI and core build with Rust 1.90; the desktop app (`crates/corecut-gui`,
Native Shell 0.8) needs Rust 1.97 and is packaged with `nsh package`. The
specification is [docs/spec/corecut-v1.1.md](docs/spec/corecut-v1.1.md).

## License

[Apache-2.0](LICENSE)
