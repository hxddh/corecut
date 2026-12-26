# Corecut

**A table that no longer opens, readable again.** Metadata files, manifests,
commits or data files of an Iceberg, Delta or Lance table are gone:

```sh
corecut check s3://bucket/warehouse                  # every table below: which are broken; exits with 6 for a scheduled job
corecut check s3://bucket/db/orders                  # what is missing, how many rows are lost
corecut undelete s3://bucket/db/orders -o ./restore  # the deleted files the storage still keeps, and a script that brings them back
corecut rescue s3://bucket/db/orders -o ./rescued --location s3://bucket/db/orders_rescued   # metadata for a new table over the files that are left
```

Deleted by mistake, the whole table even? Try `undelete` first: when the
bucket keeps deleted files (S3 versioning, Google Cloud and Azure soft
delete), every row can come back. `rescue` is for what is gone for good. No
Spark and no catalog needed, and Corecut itself never writes to the table.
Every row is proven by what the table itself recorded, or reported as lost.
[More below](#check-undelete-and-rescue).

**A table that reads too much, fixed and proven.** Give Corecut the queries a table serves. It shows what they read for
nothing, writes the script that fixes it, and proves afterwards whether the
fix delivered. For Lance, Apache Iceberg v1–v3, Delta Lake and Parquet.

```sh
corecut scan ./events -o before.corecut
corecut inspect before.corecut --query "user_id = 42"      # what it reads now
corecut sim before.corecut --order-by user_id --query "user_id = 42" --emit-sql duckdb   # the fix, and what it will read
# … run the script with your own engine, scan again …
corecut prove before.corecut after.corecut --order-by user_id --query "user_id = 42" -o proof.html
```

A public Lance table needs no setup at all:

```sh
corecut scan hf://datasets/lance-format/squad-v2-lance/data/train.lance   # what typical queries and training batches read
```

Corecut never writes to a table and never runs a fix itself: it reads
footers and table metadata with `Range` requests, and writes snapshots,
reports and rescued metadata to local files only. It works offline, on one model of files, row groups (fragments) and column chunks.

## What it measures

- **Query keys.** Order only matters for the columns queries filter on: a
  table can be sorted by one key, so every other high-cardinality column
  looks out of order. Corecut judges order on query keys only — declared
  (`--key`, the app's Columns page), else the table's own (an Iceberg sort
  order or identifier fields, Delta liquid clustering columns, Parquet
  `sorting_columns`, Lance scalar indices). With none known, there is no health
  score, order is not judged and no rewrite is recommended; the order the data is visibly written in is only
  named as a candidate.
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
- **Rules R1–R10.** Dictionary degradation, uncompressed columns (judged on
  the values' real size when Parquet size statistics record it), out-of-order
  data on a query key (row groups and whole files), small files, index gaps and large Lance vector columns without an index, accumulated deletes, dead columns, snapshot
  retention, orphans, and variant columns whose shredding misses the data
  (R10: bytes left in the residual `value`, `typed_value` columns that stay
  null). Each finding links to the SQL that proves it.
- **Relayout simulation.** Projects a rewrite (ORDER BY, Z-order or Hilbert,
  codec, Bloom filters, target file size): stage 1 from statistics alone,
  stage 2 calibrated on sampled row groups. Emits the
  maintenance script: DuckDB for Parquet, Spark procedures for Iceberg,
  `OPTIMIZE`/`ZORDER BY` or `CLUSTER BY`, `REORG … APPLY (PURGE)` and
  `VACUUM` for Delta, and for Lance a Python script that measures your
  queries, runs `compact_files` and `optimize_indices`, creates the index a large
    vector column lacks, and measures again.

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
  range query through partition, zone-map, page-index and Bloom/index
  pruning. Every projection lists the assumptions it rests on.

Severity weighs size: a finding about less than 1 GiB is at most Low (10 GiB
Medium, 100 GiB High), small files by how many compaction would remove. A
scan says what a lookup on the key reads — "41% → 3%" — rather than an index.

**Large tables.** An Iceberg table of more than 1,000 data files is modelled
from its manifests: per-file bounds and column sizes, with the footers of a
200-file sample for encodings and row groups (`--full-footers` reads them
all). A Delta table of more than 1,000 files is modelled from its log's file
statistics the same way, column sizes estimated from the sample. A million files of fifty columns scan in minutes within 4 GB.

Snapshots are `.corecut` archives: deterministic, optionally redacted with
a salt, comparable with `corecut diff` or in the app.

## Install

Download from [Releases](https://github.com/hxddh/corecut/releases) and
check against `SHA256SUMS`. The command line tool is there as a wheel for each
platform too, for `pip`, `pipx` or `uv` (it is not on PyPI):

```sh
pip install https://github.com/hxddh/corecut/releases/download/v12.0.0/corecut-12.0.0-py3-none-manylinux_2_34_x86_64.whl
```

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

## CLI

```sh
corecut scan s3://bucket/warehouse/events -o events.corecut
corecut scan hf://datasets/owner/name@main/data/train.lance   # a table on the Hugging Face Hub; HF_TOKEN opens private ones
corecut inspect train.corecut --query "SELECT image, label WHERE take(256)"   # what a training batch reads, and what would change it
corecut sim train.corecut --emit-sql training --query "SELECT image, label WHERE take(256)"   # a script for a shuffled copy, measured before and after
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
corecut scan s3://bucket/warehouse/events --key event_time  # the column queries filter on
corecut sim events.corecut --auto --query point:user_id,range:event_time:5   # the plan that pays back soonest
corecut inspect events.corecut --query "user_id = 42 AND event_time >= '2026-01-01'"   # what your query reads now
corecut sim events.corecut --auto --queries queries.txt --emit-sql iceberg --table prod.db.events   # the fix, and what they will read
corecut prove before.corecut after.corecut --queries queries.txt --order-by event_time -o proof.html   # did it deliver?
corecut sim vectors.corecut --emit-sql lance-maintenance --query "id = 42" --query "vector(vec, 10)"   # Lance: measure, compact and index, measure again
corecut diff before.corecut after.corecut --annotations github   # what got worse, and which writer/partition did it
corecut report events.corecut -o events.html            # or .md: the diagnosis to share
corecut scan s3://bucket/warehouse/events --fail-on high --annotations github   # a CI gate
corecut scan s3://bucket/warehouse/events --keep-history ./history   # the app's History reads it
corecut rank ./history --top 10 --sort waste --fail-on high          # rank every dataset in the folder
CORECUT_CATALOG_TOKEN=… corecut scan https://catalog.example.com/api/catalog/v1/wh/namespaces/sales/tables/orders
```

`--no-orphans` skips orphan analysis: Iceberg, Delta and Lance tables are
then listed by their metadata directories only, never `data/`, which is much
faster on tables with millions of objects.

**Delta Lake.** A directory with a `_delta_log/` is read as a Delta table:
the last checkpoint (classic, multi-part, or v2 with sidecars) and the
commits after it are replayed, so removed files no longer count, deletion
vectors count as deleted rows, and column-mapped files report logical
column names. Removed files inside `delta.deletedFileRetentionDuration`
are history, not orphans. A table that requires a reader feature Corecut
does not know is refused (`E_UNSUPPORTED`) rather than misread.
`--as-parquet` reads the directory as plain Parquet files, as before.

### Check, undelete and rescue

`corecut check <table>` looks up every file the table's current version
references: metadata, manifests, commits, data and delete files. It exits
with 0 when all are there and whole, and with 6 when not, so a scheduled job
finds a deleted file before a query does. It lists the table's directory and
reads metadata, not data.

Give it a directory with many tables, or a whole bucket, and it finds every
Iceberg, Delta and Lance table below, checks them all and lists the broken
ones, each with the command to go on with. An Iceberg REST catalog works too:
`https://host/…/v1/{prefix}/namespaces` for all its tables, or
`…/namespaces/{namespace}` for one namespace and those inside it. It exits
with 6 when a table is broken, and with 3 when none is but one could not be
read: that is never counted as intact.

`corecut undelete <table> -o DIR` looks for what is missing among the files the
storage still keeps after deletion, and writes a script that restores the ones
the table's current version needs, and no others. A table deleted as a whole is
found by its old address. **Corecut restores nothing itself**: look at
`files.tsv`, then run `restore.sh` with your own permissions; it overwrites and
deletes nothing. Then `corecut check` tells whether every file is back.

| Storage | Kept when | Steps | `restore.sh` needs |
|---|---|---|---|
| S3 | versioning is on (off by default) | one | `aws`, `s3:DeleteObjectVersion` |
| Google Cloud | soft delete (on by default for 7 days), or versioning | two | `curl`, `gcloud` or `GOOGLE_OAUTH_ACCESS_TOKEN` |
| Azure | soft delete (on by default when made in the portal), or versioning | two | `curl`, `az` or `AZURE_STORAGE_SAS_TOKEN` |

Google and Azure let no one read a soft-deleted file. So the metadata comes
back first, and a second `undelete`, whose command is printed, names the data
files. It exits with 0 when everything can come back, with 3 when a part
is gone for good (the rest can still be restored), and with 6 when it cannot
tell what the table held: then it says which option settles it. On Windows, run the script in Git Bash or WSL.

`corecut rescue <table> -o DIR` works out what the table held and writes the
metadata of a **new** table to `DIR`, which must be empty and outside the old
one. The new table reads the old one's data files where they are. With
`--location URI` the metadata is written for another place: copy `DIR` there,
then open it with the command the rescue prints. Without `-o` it only says
what it would do. It exits with 0 when no row is lost, with 3 when rows are
lost with their files (the rest is rescued, and the number is said), and with
6 when it refuses.

| Gone or cut short | What the rescue uses |
|---|---|
| Iceberg `metadata.json`, one or all | older metadata files, and the manifest lists of later commits |
| Iceberg manifest list | its parent's list and the manifests its commit wrote |
| Iceberg manifest | older manifests and the files themselves, when exactly one set of them has the files, rows and bytes the snapshot recorded |
| Delta commits, checkpoints | the version checksum files (`.crc`) Spark writes |
| Lance manifests | the transaction files |
| Data files | nothing: their rows are lost, and counted |
| Delete files, deletion vectors | nothing: it refuses, since deleted rows would come back |

**It refuses rather than guesses.** When more than one answer fits, nothing is
written; it says why and what would settle it: `--metadata` (the metadata file
the Iceberg catalog names, there or not), `--snapshot` (a version to go back
to), `--accept-loss` or `--accept-undeleted`. Every kind of loss is tried on
tables written by Spark, pyiceberg, delta-rs and Lance before each release,
and the rows read back are compared one by one (`tests/closed_loop/rescue.py`).

What to know:

- In a directory, a table is known by its metadata. One that lost its whole
  log leaves only data files, which `check` counts but cannot name; a catalog
  still names it.
- Be quick with `undelete`: storage lets go of deleted files after a time.
  Google and Azure say when; on S3 a lifecycle rule decides, which Corecut
  does not read. Without versioning or soft delete nothing is kept.
- `undelete` brings the current version back, not the files only older
  versions need: time travel to them stays broken.
- Keep the old table's files, and run no cleanup on the old table (`VACUUM`,
  `expire_snapshots`, `remove_orphan_files`): the new one reads them. To be
  free of it, copy the new table with your engine.
- Only the current version is checked, or the one `--snapshot` names; time
  travel is not rescued.
- A file is judged by its presence and size, and by its footer when the size
  differs: damage that keeps the size is not seen.
- A Delta table without `.crc` files (delta-rs writes none) whose *last*
  commit is lost looks whole; a note says that newer data files exist.
- An Iceberg table copied to another place cannot be rescued there: its
  metadata holds full paths. `check --rewrite-prefix FROM=TO` checks the copy.
- Not supported: encrypted Iceberg tables, Hudi, plain Parquet directories
  (they have no metadata to lose), and Lance datasets with stable row ids or
  a compaction as the lost version. Lance blob files kept beside the data are
  not checked.

`corecut report` writes a snapshot's diagnosis as a document to hand on:
Markdown, or one self-contained HTML page (no scripts, no external
resources; light and dark; printable).

`--fail-on <low|medium|high|critical>` (on `scan`, `inspect`, `report` and
`rank`) exits with status 6 when a finding is at least that severe, so a
pipeline or a scheduled job can stop on it; `--annotations github` also
reports each finding as a GitHub Actions annotation, on stderr. When no
finding is that severe but part of the table could not be read, the gate
exits with status 3: what was not read cannot pass.

An Iceberg REST catalog's table URL (`…/v1/{prefix}/namespaces/{ns}/tables/{table}`)
opens the table it names, in the CLI and in the app: Corecut asks the
catalog for the table's location and current metadata file, then reads the
table as usual. The only authentication is a bearer token in
`CORECUT_CATALOG_TOKEN`; it is sent to the catalog only and never stored.
Corecut asks the catalog for vended credentials: when it returns short-lived
S3 keys (and the store's endpoint and region) for the table, those read it,
unless the scan names a profile, anonymous access or its own endpoint.
A store the catalog names gets the catalog's keys or unsigned requests
(`--no-sign`), never your own AWS keys: when a catalog names a store outside
AWS without vending keys for it, the scan stops and asks for `--endpoint`.
Otherwise storage access uses the credentials below. OAuth2 flows and
SigV4-signed catalogs (Glue, S3 Tables) are not supported.

`--key <column>` (repeatable, on `scan`, `inspect`, `report` and `sim`)
names the columns queries filter on; order is judged on them only. Without
it, the table's own sort order decides; with neither, order is not judged.

**Your queries.** `--query "…"` (repeatable) and `--queries <file>` (one a
line, `#` for comments) take the conditions your queries filter on, joined
with AND: `=`, `<`, `<=`, `>`, `>=`, `BETWEEN a AND b`, `IN (…)`; text and
dates in `'…'`, unusual column names in `"…"`; on Lance also
`vector(col, k)`. `take(n)` is a training batch of `n` rows from random
places, on every format; `take(n, block)` takes them in runs of `block`
neighbours. `SELECT a, b WHERE …` reads only the columns
it names; without it every column is read. `inspect` shows what each one reads now (bytes, row
groups, and the columns that skip nothing), `sim` what it will read after
the plan, `prove` what it read before, was predicted to read and reads
after the rewrite, whoever ran it (Spark, S3 Tables, Glue, a managed
optimizer). `prove` repeats the plan's flags (`--order-by …`) to hold the
result to its prediction, checks that live rows and columns are all still
there, writes the proof as one HTML page or Markdown (`-o`), and with
`--fail-on-undelivered` exits with status 6 when a predicted gain did not
come, a query reads more than before, or rows or columns do not match.
A query that gained only part of what was predicted is reported as partly
delivered and does not fail.

**Training batches.** For `take(n)` Corecut says how the bytes read compare
with what the rows hold (Lance fetches rows; Parquet readers read whole row
groups) and, when a batch is wasteful, what would change it, each with its
number: longer runs (a loader setting, no rewrite; batches are less random),
fewer columns, or a shuffled copy read from front to back. `sim --emit-sql
training` writes a Python script for that copy, for Lance and Parquet: it
leaves the table as it is, checks the copy's rows, and measures the batches
before and after. The copy takes as much space again. `prove --shuffle`
holds the result to the prediction.

Reads are replayed on recorded min/max values: bytes, not time, and before a page index or Bloom filter skips more.
Predictions sort by the first `--order-by` column; there is none (and the
reason is given) for Z-order and for vector searches, and, unless sampled
(`sim --sample-mb`), for values that own much of the data and for an
unordered key that is over a quarter of the table's bytes. Lance keeps no
min/max: its reads are modelled from the columns a query touches and the
indexes. One matching row is counted, and what each further one adds is
said beside it; a vector search through an index is given as "at most".
`prove --measured` takes the numbers its maintenance script measured.
Every release is held to what Lance and a Parquet reader count on public tables
(`tests/real_tables/run.py`). Values in queries show
as `?` in every output unless `--show-values` is given, are never written
to a snapshot, and are never returned over MCP.

`--keep-history <dir>` keeps every scan's snapshot in a folder, named after
the dataset, the scan time (to the millisecond) and the dataset id, never
replacing a file, as the app's History page does: scheduled scans in CI
build the same timeline, and `corecut rank <dir>` ranks every dataset in
that folder by waste (reclaimable bytes plus the largest layout or encoding
finding) or by health score, without decoding Parquet tables.

`corecut sim` without `--order-by` sorts by the first query key, so a
compaction keeps the order queries filter on, and says so.

Every command accepts `--json` (a `corecut.report/v1` envelope). Exit codes:
0 ok, 1 error, 2 usage, 3 partial (budget reached, part of the table
unreadable, rows lost in a rescue, or files gone for good in an undelete), 4 cancelled, 5 SQL rejected, 6 a
finding at or above `--fail-on`, a broken table (`check`), or a rescue
or undelete refused.

Google Cloud (`gs://`): `GOOGLE_OAUTH_ACCESS_TOKEN`, the application default
credentials (`GOOGLE_APPLICATION_CREDENTIALS`: a user's login or a service
account's key), `gcloud auth print-access-token`, or the metadata server.
Azure (`abfss://container@account.dfs.core.windows.net/path`, also `abfs`,
`wasbs`, and `az://container/path` with `AZURE_STORAGE_ACCOUNT`):
`AZURE_STORAGE_SAS_TOKEN`, `AZURE_STORAGE_KEY`, `AZURE_ACCESS_TOKEN`, a client
secret or workload identity (`AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, …), `az`, or
the managed identity.

S3 credentials follow the AWS chain: environment, web identity (IRSA:
`AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN` through STS), profile (static
keys in `~/.aws/credentials` or `~/.aws/config`; SSO, role and
`credential_process` profiles through `aws configure export-credentials`),
container (ECS, EKS Pod Identity's `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`),
IMDSv2. Keys a REST catalog vends are fetched again before they expire.
`--profile`, `--endpoint`, `--region`, `--path-style` and `--no-sign`
override it.

## Desktop app

A native window in the order of an investigation. **Summary** takes your
queries, shows what each one reads for nothing, and names the first thing to
fix. The sidebar goes on with **Findings** (what is wrong, why it costs,
where it is, how to fix it), **Columns**, **Partitions**, **Zone Maps** (or
Lance's fragments and indexes) and **Writers & History**, to the **Fix Plan**
(a rewrite projected before it runs, with its maintenance script),
**Compare** (each query before and after, and the proof to export) and
**History**. The title bar holds the dataset (press it, or ⌘K, to
open another), its scope (one partition, one writer, recent files, or only
the files that need a rewrite) and the toolbar; the evidence pane shows
the read-only SQL behind every number. Remote Iceberg and Lance tables
show up as soon as their metadata is read; the orphan listing completes in
the background without reading any object again. **Rescan and Compare**
scans the open table again and diffs it against how it was, in memory, so
a maintenance run can be checked in one step. Drop a folder to scan it,
one `.corecut` to open it, two to compare them in drop order, or a link
from a browser (an `https://` object or a catalog's table URL) to scan it.

The charts answer one question each: how much of the table a query reads,
before and after; how much of a Lance table each index covers, in rows and
bytes; which part of the query key's range every row group spans; where the
bytes are, by column and by partition; commits over time. Each one steps with the arrow
keys, reads to a screen reader, and scopes or selects what it shows when
pressed. The app does no work while nothing changes; long lists draw only
what is on screen.

**Export Report** (File menu, or the Summary page) saves the diagnosis —
findings, where they are, how to fix them, and the fix plan with its
script — as a web page or Markdown, in the app's language. The Fix Plan
saves plans to compare side by side and saves its script to a file.
**History** keeps a snapshot of every scan in a folder you choose, shows
the dataset's health and size over time (comparing any two points in one
press), and switches to **All datasets** to rank every dataset in the same
folder by waste.

Settings (⌘, / Ctrl+,) open in a window of their own: appearance and
language, the scan budget, the history folder and table metadata, S3
connections, redacted exports. Help › Rule Reference explains every rule.
The window and its layout, recent datasets (File › Open Recent), saved
plans and settings are kept between launches. One app runs at a time: a
`.corecut` opened from a file manager goes to the open window. A long scan
shows on the Dock or taskbar and, when the app is in the background, ends
with a notification; quitting during a scan asks first. English and
Simplified Chinese, following the system by default.

| Action | macOS | Windows / Linux |
|---|---|---|
| Open snapshot | ⌘O | Ctrl+O |
| Open location (quick switch) | ⌘K | Ctrl+K |
| Scan folder | ⇧⌘O | Ctrl+Shift+O |
| Compare snapshots | ⌘D | Ctrl+D |
| Rescan | ⌘R | Ctrl+R |
| Rescan and compare | ⇧⌘R | Ctrl+Shift+R |
| Close dataset | ⇧⌘W | Ctrl+Shift+W |
| Close window | ⌘W | Ctrl+W |
| Settings | ⌘, | Ctrl+, |
| Pages, in sidebar order | ⌘1 – ⌘9 | Ctrl+1 – Ctrl+9 |
| Show or hide the sidebar | ⌥⌘S | Ctrl+Alt+S |
| Evidence pane | ⌘E | Ctrl+E |
| Run the evidence SQL | ⌘↩ | Ctrl+Enter |
| Cancel | Esc | Esc |

## MCP

`corecut mcp` serves the tools `scan_dataset`, `check_table`, `find_deleted_files`, `get_overview_and_findings`,
`inspect_forensics`, `inspect_column_physics`, `simulate_relayout`, `prove_rewrite`, `diff_snapshots`,
`rank_datasets` and `run_evidence_sql` over stdio. Local paths are limited
to `--allow-root` directories and archives are the only files it writes;
http(s) locations and endpoints must be public hosts, checked again after
DNS resolution (`--allow-internal-hosts` lets the person who starts the
server allow a local store such as MinIO); a scan is bounded (200,000
requests, 4 GiB) unless the call names a budget. Statistic values are never
returned, but what `queries` reads tells whether a file may hold a value, so
a client that tries many values can narrow a column's range down. Partition values do: they are part of file paths
(`dt=2026-01-01/…`) and partition labels; scan with `redact: true` to hash
both.

`run_evidence_sql` runs each query in a process of its own, without the
server's environment, two at a time. The process ends with the call, after
10 seconds of query time, or when it needs more memory than its cap (2 GiB
plus 40 times the archive's size, 8 GiB at most). The cap is enforced on
Linux (`ulimit -v`, through `/bin/sh`), watched on macOS (resident memory,
sampled, so a burst can pass it briefly) and absent on Windows, where only
DuckDB's own 512 MiB limit and the time limit apply.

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
`skip_orphans`, `keys` (the columns queries filter on), `as_parquet` and
`full_footers` (as the CLI's `--as-parquet` and `--full-footers`).
`inspect_forensics` also returns `heat`, the partition × time map of small
files (as `inspect --forensics --json`). The inspection and simulation tools and `run_evidence_sql`
take `scope`; `simulate_relayout` takes `rewrite` and `query`.

Every tool has a `title`, `annotations` (read-only, open-world) and an
`outputSchema` for its `structuredContent`. Each call runs on its own, so
`ping` is answered and `notifications/cancelled` stops a call (which then
gets no response) while a scan runs; a call whose `_meta` carries a
`progressToken` gets `notifications/progress` (requests made so far, at
most 5 a second) from `scan_dataset` and from sampling in
`simulate_relayout`. In-session archives (`mem:N`) are kept up to about
2 GiB, least recently used dropped first.

Protocol revisions 2026-07-28, 2025-11-25, 2025-06-18, 2025-03-26 and
2024-11-05 are served. A client that opens with `initialize` keeps the
negotiated revision (2025-11-25 at most: 2026-07-28 has no handshake). A
request whose `_meta` names `io.modelcontextprotocol/protocolVersion`
2026-07-28 (with `io.modelcontextprotocol/clientCapabilities`) is served
statelessly by that revision: `server/discover`, `resultType` on every
result, `ttlMs`/`cacheScope` on `tools/list`, no `ping`, and `-32022` for a
revision the server does not know.

## Build

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked
./scripts/deps-audit.sh
python tests/real_tables/run.py --bin target/debug/corecut   # needs the network and pylance
pip install -r tests/closed_loop/requirements.txt && python tests/closed_loop/run.py   # needs Java 17+
python tests/closed_loop/rescue.py --corecut target/debug/corecut   # breaks tables and rescues them; the same needs
```

`real_tables` holds what Corecut says public tables read against what Lance
counts. `run.py` builds tables with DuckDB, Spark, Iceberg, Delta and Lance,
runs the scripts Corecut emits on them, and compares every row and every
prediction.

The CLI and core build with Rust 1.90; the desktop app (`crates/corecut-gui`,
Native Shell 0.10) needs Rust 1.97 and is packaged with `nsh package`. The
specification is [docs/spec/corecut-v1.1.md](docs/spec/corecut-v1.1.md).

## License

[Apache-2.0](LICENSE)
