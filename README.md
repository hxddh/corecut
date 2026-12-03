# Corecut

Local-first physical inspector for columnar data and lakehouse tables
(Parquet, Apache Iceberg v1–v3, Lance). Corecut reads only footers and table
metadata with suffix `Range` requests, never writes to storage, and
normalises every format into one physical model.

The specification is [docs/spec/corecut-v1.1.md](docs/spec/corecut-v1.1.md).

## Status

| Milestone | Scope | State |
|---|---|---|
| M1 | `corecut-proto`, probing layer, Parquet / Iceberg / Lance parsers, golden corpus | done |
| M2 | model tables, metrics, rules R1–R9, `.corecut` archive, SQL sandbox, CLI, MCP | done |
| M3 | relayout simulator (both stages) and script export | done |
| M4 | Native Shell desktop app, packaging, canary | done |
| v1.1 | GUI scan options: budget, dry run, S3 connection, AWS profile, Iceberg metadata, redaction salt | done |

## Layout

```
crates/corecut-proto    Lance protobuf messages (hand-written prost, no protoc)
crates/corecut-core     probing, parsers, model, rules, archive, SQL sandbox (no UI)
crates/corecut-cli      the `corecut` binary: scan, inspect, diff, sql, mcp
crates/corecut-gui      the desktop workbench: Rust bridge (src/) + Native Shell TSX (app/)
crates/corecut-testkit  golden corpus generators and a mock S3 server (tests only)
crates/corecut-core/tests/fixtures  datasets written by pylance / pyiceberg + truth JSON
scripts/deps-audit.sh   dependency rules D1–D6
scripts/package-cli.sh, checksums.sh   release packaging
```

## Usage

```sh
corecut scan s3://bucket/warehouse/events -o events.corecut
corecut inspect events.corecut --column event_time
corecut sql events.corecut "SELECT kind, reachability, sum(size_bytes) FROM files GROUP BY ALL"
corecut sim events.corecut --order-by event_time,user_id --curve zorder --codec zstd:3 --sample-mb 256 --emit-sql iceberg --table prod.db.events
corecut diff before.corecut after.corecut
corecut scan s3://bucket/t --profile analytics --max-requests 2000 --dry-run
corecut mcp --allow-root ~/data
```

Every command accepts `--json` and prints a `corecut.report/v1` envelope.
Exit codes: 0 ok, 1 error, 2 usage, 3 partial (budget), 4 cancelled, 5 SQL rejected.

## Desktop app

`crates/corecut-gui` is a Native Shell 0.8 app (Rust 1.97+): overview, skyline,
simulator and diff views plus an evidence drawer with read-only SQL. Open
`.corecut` files by dropping them on the window (two at once compare them, in
drop order), from the File menu, or with `CORECUT_OPEN`. Its tests run
headless with plain cargo (`cargo test -p corecut-gui`); packages are built
in the release workflow with `nsh package` (`cargo install nsh-cli`).

Every scan option is in the app too (File → Scan Options…, ⌘/Ctrl+,): request
and transfer budgets (a partial snapshot when reached), Estimate (dry run),
AWS profile or unsigned requests, endpoint, region, path-style, an explicit
Iceberg metadata file, prefix rewrites, the orphan grace period and a salt
file for comparable redacted exports. Only `corecut mcp` and price profiles
need the CLI.

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
./scripts/deps-audit.sh
```

The external fixtures are regenerated with
`crates/corecut-core/tests/fixtures/generate.py` (see the script header);
CI only reads the committed output.
