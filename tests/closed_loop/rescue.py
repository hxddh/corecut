#!/usr/bin/env python3
"""Break tables file by file and rescue them.

Real writers (Spark with Iceberg and Delta, pylance) make the tables; every
kind of file they leave is taken away in turn, `corecut rescue` runs, and the
engine reads the result back. The rule is the same everywhere: the rows are
exactly those the table held (less the rows of data files that were taken
away, which must be reported), or the rescue refuses. Anything else fails.

Then the same with damage nobody thought of: files taken or cut at random,
several at once (`--random` rounds for each table, from `--seed`). And a
table that is whole and written to all the while is never called broken.

    rescue.py --corecut target/debug/corecut [--only iceberg|delta|lance]
              [--random 8] [--seed 0]
"""

import argparse
import glob
import itertools
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time

FAILED = []
TALLY = {}


def fail(what):
    FAILED.append(what)
    print(f"FAIL {what}", flush=True)


def note(kind, state):
    t = TALLY.setdefault(kind, {})
    t[state] = t.get(state, 0) + 1


def corecut(cmd, table, *args):
    p = subprocess.run([ARGS.corecut, cmd, table, "--json", *args], capture_output=True, text=True)
    out = json.loads(p.stdout) if p.stdout.strip() else {}
    if not out.get("ok"):
        return p.returncode, None, (out.get("error") or {}).get("message") or p.stderr
    return p.returncode, out["data"], ""


def age(table):
    """Make what was written within the last hour an hour older: a commit that
    may still be under way is waited for, which would double the time all
    this takes."""
    for p, _, ns in tree(table):
        if time.time_ns() - ns < 3600 * 10**9:
            os.utime(p, ns=(ns - 3600 * 10**9,) * 2)


class Broken:
    """Files taken away from a table, or cut short (in half, or to the length
    given with the name), and put back after."""

    def __init__(self, table, gone=(), cut=(), added=()):
        cut = [c if isinstance(c, tuple) else (c, None) for c in cut]
        self.length = [n for _, n in cut]
        self.table, self.gone, self.cut, self.added = table, list(gone), [c for c, _ in cut], list(added)

    def __enter__(self):
        age(self.table)
        self.keep = tempfile.mkdtemp(dir=WORK)
        for i, f in enumerate(self.gone + self.cut):
            shutil.move(f, f"{self.keep}/{i}")
        for i, f in enumerate(self.cut, len(self.gone)):
            with open(f"{self.keep}/{i}", "rb") as src, open(f, "wb") as dst:
                b = src.read()
                n = self.length[i - len(self.gone)]
                dst.write(b[: len(b) // 2 if n is None else n])
            shutil.copystat(f"{self.keep}/{i}", f)
        for src, dst in self.added:
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            shutil.copyfile(src, dst)
        self.before = tree(self.table)
        return self

    def __exit__(self, *_):
        if tree(self.table) != self.before:
            fail(f"{self.table}: the rescue changed the broken table")
        for _, dst in self.added:
            os.remove(dst)
        for i, f in enumerate(self.gone + self.cut):
            if os.path.exists(f):
                os.remove(f)
            shutil.move(f"{self.keep}/{i}", f)
        shutil.rmtree(self.keep)


def tree(d):
    return sorted((p, os.stat(p).st_size, os.stat(p).st_mtime_ns)
                  for r, _, fs in os.walk(d) for p in (os.path.join(r, f) for f in fs))


def attempt(kind, label, table, broken, want, read, gone_data=(), args=(), must=None, newest=0):
    """Break, check, rescue, read back. `want` maps each row to its file."""
    with broken:
        code, seen, err = corecut("check", table, *[a for a in args if a not in ("--accept-loss",)][:2]
                                  if "--metadata" in args else [])
        if code not in (0, 6):
            return fail(f"{label}: check exits {code}: {err}")
        if code == 0 and must != "intact":
            if newest is None:
                # Every trace of the last commit is gone.
                return note(kind, "intact, as of an earlier commit")
            # Nothing a reader of the current version needs may be missing.
            got = read(None)
            if got != sorted(want) and not any("log file is lost" in n for n in seen["notes"]):
                fail(f"{label}: check calls it intact")
            else:
                note(kind, "intact")
            return None
        out = tempfile.mkdtemp(dir=WORK) + "/t"
        code, r, err = corecut("rescue", table, "-o", out, *args)
        if r is None:
            return fail(f"{label}: rescue: {err}")
        state = r["state"]
        note(kind, state)
        if must and state != must:
            fail(f"{label}: {state}, not {must}: {r['blocked']} {r['problems'][:2]}")
        if state == "undecided":
            if ARGS.verbose:
                print(f"refused {label}: {'; '.join(r['blocked'])[:400]}", flush=True)
            if os.path.exists(out):
                fail(f"{label}: refused, and wrote")
            return r
        if state == "intact":
            return r
        if newest is None or newest and r["version"] != newest:
            if newest:
                fail(f"{label}: version {r['version']} was rescued, not {newest}, without a word")
            shutil.rmtree(os.path.dirname(out))
            return note(kind, "an earlier commit")
        try:
            got = read(out)
        except Exception as e:
            fail(f"{label}: the result does not open: {str(e)[:600]}")
            return r
        kept = sorted(row for row, f in want.items() if os.path.basename(f) not in gone_data)
        if got != kept:
            fail(f"{label}: {state} with {len(got)} rows, {len(kept)} right "
                 f"({len(set(got) - set(kept))} wrong, {len(set(kept) - set(got))} missing): "
                 f"{r['problems'][:4]} {r['checks']} {r['notes']}")
        elif state == "recoverable" and len(kept) != len(want):
            fail(f"{label}: {len(want) - len(kept)} rows lost without a word")
        elif state == "rows_lost" and len(want) - len(kept) > (r["lost_rows"] or 0):
            fail(f"{label}: {len(want) - len(kept)} rows lost, {r['lost_rows']} reported")
        shutil.rmtree(os.path.dirname(out))
        return r


def ends(path):
    """Where the records of a file end: cut there, what is left still reads."""
    b = open(path, "rb").read()
    mark = b"\n" if path.endswith((".json", ".crc")) else b[-16:] if path.endswith(".avro") else None
    if not mark:
        return []
    at, out = b.find(mark), []
    while 0 <= at < len(b) - len(mark):
        out.append(at + len(mark))
        at = b.find(mark, at + 1)
    return out


def shaken(fmt, name, table, want, read, newest, traces):
    """Damage at random. `newest` is the table's version, and `traces` the
    files that say so: with all of them gone nothing can tell."""
    # Hadoop's own checksums, which no other writer leaves.
    for p, *_ in tree(table):
        if os.path.basename(p).startswith(".") and p.endswith(".crc"):
            os.remove(p)
    data = {os.path.basename(f) for f in want.values()}
    files = [p for p, *_ in tree(table)]
    meta = [p for p in files if os.path.basename(p) not in data]
    for i in range(ARGS.random):
        rng = random.Random(f"{ARGS.seed}/{fmt}/{name}/{i}")
        hit = {rng.choice(meta if rng.random() < 0.8 else files) for _ in range(rng.randint(1, 4))}
        # The newest metadata matters most.
        if rng.random() < 0.5:
            hit.add(rng.choice(sorted(meta, key=os.path.getmtime)[-6:]))
        gone, cut = [], []
        for p in sorted(hit):
            size, e = os.path.getsize(p), ends(p)
            how = rng.random()
            if how < 0.55 or size < 2:
                gone.append(p)
            elif how < 0.85 and e:
                cut.append((p, rng.choice(e)))
            else:
                cut.append((p, rng.choice([size - 1, size - 4, rng.randrange(1, size)]) if size > 8 else 1))
        what = ", ".join([f"-{os.path.relpath(p, table)}" for p in gone]
                         + [f"{os.path.relpath(p, table)}[:{n}]" for p, n in cut])
        label = f"{fmt}/{name}: random {ARGS.seed}/{i}: {what}"
        hurt = [os.path.basename(p) for p in gone + [c for c, _ in cut]]
        cut_names = [c for c, _ in cut]
        older = all(t in gone or t in cut_names and t.endswith("hint.json") for t in traces if t in files)
        try:
            attempt(f"{fmt} random", label, table, Broken(table, gone, cut), want, read,
                    gone_data=[h for h in hurt if h in data], newest=None if older else newest)
        except Exception as e:
            fail(f"{label}: called intact, and does not read: {str(e)[:300]}")


def busy(kind, table, write, looks=25):
    """Check a table over and over while `write` adds to it."""
    fill = f"{table}/data/zz"
    for n in (0, 8000):
        os.makedirs(fill, exist_ok=True)
        for i in range(n):
            open(f"{fill}/{i}.txt", "w").close()
        stop = threading.Event()

        def writer():
            while not stop.is_set():
                write()
                time.sleep(0.03)

        t = threading.Thread(target=writer)
        t.start()
        try:
            for _ in range(looks):
                code, r, err = corecut("check", table)
                note(f"{kind} being written", r["state"] if r else "error")
                if code != 0:
                    fail(f"{kind}: whole, and check exits {code} while it is written: "
                         f"{err or r['problems'][:2] + r['blocked']}")
        finally:
            stop.set()
            t.join()


# --------------------------------------------------------------------------
# Spark
# --------------------------------------------------------------------------

def spark():
    from pyspark.sql import SparkSession

    jars = os.environ.get("CLOSED_LOOP_JARS")
    b = (SparkSession.builder.master("local[2]").appName("rescue")
         .config("spark.ui.enabled", "false")
         .config("spark.driver.memory", "2g")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.default.parallelism", "2")
         .config("spark.sql.extensions",
                 "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
                 "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.catalog.c", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.c.type", "hadoop")
         .config("spark.sql.catalog.c.warehouse", f"{WORK}/ice")
         .config("spark.sql.catalog.c.cache-enabled", "false")
         .config("spark.databricks.delta.snapshotPartitions", "2"))
    b = b.config("spark.jars", ",".join(sorted(glob.glob(f"{jars}/*.jar")))) if jars else b.config(
        "spark.jars.packages", ",".join(ARGS.packages))
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("OFF")
    return s


def rows_of(df):
    return sorted(tuple("" if v is None else str(v) for v in r) for r in df.collect())


def with_files(df):
    """Each row of `df` (its last column the file) and where it is."""
    out = {}
    for r in df.collect():
        out[tuple("" if v is None else str(v) for v in r[:-1])] = r[-1]
    return out


def make(spark, name, version, partition, steps, props=""):
    spark.sql(f"CREATE TABLE {name} (id BIGINT, c STRING, n INT, d DATE) USING iceberg "
              f"{'PARTITIONED BY (' + partition + ')' if partition else ''} "
              f"TBLPROPERTIES ('format-version'='{version}'{props})")
    for s in steps:
        spark.sql(s.replace("$t", name))


def insert(lo, hi):
    return (f"INSERT INTO $t SELECT id, concat('c ', id % 3), cast(id % 7 AS INT), "
            f"date_add(DATE'2026-01-20', cast(id % 25 AS INT)) FROM range({lo}, {hi})")


def iceberg(spark):
    mor = ", 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read'"
    changes = [insert(0, 300), insert(300, 500), "DELETE FROM $t WHERE id % 10 = 3", insert(500, 700),
               "UPDATE $t SET n = n + 100 WHERE id % 50 = 0", insert(700, 760)]
    tables = {
        # name: (version, partition, steps, properties)
        "v1": (1, "", [insert(0, 300), insert(300, 500), "DELETE FROM $t WHERE id < 100", insert(500, 600)], ""),
        "cow": (2, "c, months(d)", changes, ""),
        "mor2": (2, "c", changes, mor),
        "mor3": (3, "c, days(d)", changes, mor),
        "bucket": (2, "bucket(3, id), truncate(2, c)", [insert(0, 200), insert(200, 350), insert(350, 420)], ""),
        "merged": (2, "n", [insert(i * 40, i * 40 + 40) for i in range(6)],
                   ", 'commit.manifest.min-count-to-merge'='3'"),
        "maintained": (2, "c", changes[:4] + ["CALL c.system.rewrite_data_files(table => 'db.maintained', options => map('rewrite-all','true'))",
                                              "CALL c.system.rewrite_manifests('db.maintained')", insert(800, 860)], mor),
        "evolved": (2, "c", [insert(0, 100), "ALTER TABLE $t ADD PARTITION FIELD n", insert(100, 200),
                             "ALTER TABLE $t ADD COLUMN extra STRING",
                             "INSERT INTO $t SELECT id, concat('c ', id % 3), 1, DATE'2026-02-02', 'e' FROM range(200, 260)"], ""),
    }
    if ARGS.table:
        tables = {k: v for k, v in tables.items() if k in ARGS.table}
    for name, (v, part, steps, props) in tables.items():
        make(spark, f"c.db.{name}", v, part, steps, props)

    def read(root):
        """Rows of the rescued table, or of the broken one itself."""
        if root is None:
            return rows_of(spark.read.format("iceberg").load(CURRENT))
        meta = glob.glob(f"{root}/metadata/*.metadata.json")
        return rows_of(spark.read.format("iceberg").load(meta[0]))

    for name in tables:
        table = f"{WORK}/ice/db/{name}"
        md = f"{table}/metadata"
        n = int(open(f"{md}/version-hint.text").read())
        CURRENT = f"{md}/v{n}.metadata.json"
        want = with_files(spark.sql(f"SELECT *, _file FROM c.db.{name}"))
        meta = json.load(open(CURRENT))
        snaps = {s["snapshot-id"]: s for s in meta["snapshots"]}
        head = snaps[meta["current-snapshot-id"]]
        live = [r[0].replace("file:", "") for r in spark.sql(f"SELECT path FROM c.db.{name}.manifests").collect()]
        files = [(r[0], r[1]) for r in spark.sql(f"SELECT content, file_path FROM c.db.{name}.files").collect()]
        strip = lambda p: p.replace("file:", "")
        run = lambda label, gone, **k: attempt(
            f"iceberg {k.pop('kind')}", f"iceberg/{name}: {label}", table,
            Broken(table, gone, k.pop("cut", ()), k.pop("added", ())), want, read, **k)

        run("nothing", [], kind="nothing", must="intact")
        # A catalog's table: no hint, and the catalog says which file is lost.
        hint = f"{md}/version-hint.text"
        last_is_snapshot = json.load(open(f"{md}/v{n - 1}.metadata.json")).get("current-snapshot-id") != meta["current-snapshot-id"]
        run("metadata.json (named)", [CURRENT, hint], kind="metadata.json", args=("--metadata", CURRENT),
            must="recoverable" if last_is_snapshot else None)
        run("metadata.json (hinted)", [CURRENT], kind="metadata.json", must="recoverable" if last_is_snapshot else None)
        run("metadata.json (nothing says so)", [CURRENT, hint], kind="metadata.json, unnamed", must="undecided")
        run("metadata.json cut", [hint], cut=[CURRENT], kind="metadata.json", must="recoverable" if last_is_snapshot else None)
        run("two metadata.json", [CURRENT, f"{md}/v{n - 1}.metadata.json"], kind="metadata.json")
        if name != "evolved":
            run("every metadata.json", glob.glob(f"{md}/*.metadata.json") + [hint], kind="all metadata.json",
                args=("--snapshot", str(head["snapshot-id"])), must="recoverable")
        run("manifest list", [strip(head["manifest-list"])], kind="manifest list")
        parent = snaps.get(head.get("parent-snapshot-id"))
        if parent:
            run("two manifest lists", [strip(head["manifest-list"]), strip(parent["manifest-list"])], kind="manifest list")
        run("manifest list and metadata.json", [strip(head["manifest-list"]), CURRENT], kind="metadata.json + list")
        for m in live:
            run(f"manifest {os.path.basename(m)[-8:]}", [m], kind="manifest")
        run("manifest cut", [], cut=[live[0]], kind="manifest")
        for a, b in list(itertools.combinations(live, 2))[:4]:
            run("two manifests", [a, b], kind="two manifests")
        run("every manifest", live, kind="all manifests")
        run("list and manifest", [strip(head["manifest-list"]), live[0]], kind="manifest list + manifest")
        data = [strip(p) for c, p in files if c == 0]
        deletes = sorted({strip(p) for c, p in files if c != 0})
        for f in data[:3] + data[-1:]:
            run("data file", [f], gone_data=[os.path.basename(f)], kind="data file", must="rows_lost")
        run("data file cut", [], cut=[data[0]], gone_data=[os.path.basename(data[0])], kind="data file", must="rows_lost")
        for f in deletes[:2]:
            run("delete file", [f], kind="delete file", must="undecided")
        # A data file and the manifest that lists it: refused, or left out.
        for m in live[:2]:
            run("data file and a manifest", [data[0], m], gone_data=[os.path.basename(data[0])], kind="data file + manifest")
        # Strangers: files of a write that never finished.
        stray = [(p, os.path.dirname(p) + f"/00000-9-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeee{i:02}-0-00001.parquet")
                 for i, p in enumerate(data[:2])]
        for m in live[:3]:
            run("manifest, with strangers", [m], added=stray, kind="manifest, strangers")
        run("list, with strangers", [strip(head["manifest-list"])], added=stray, kind="manifest list")
        # What is not refused as lost can be left out knowingly.
        shaken("iceberg", name, table, want, read, head["snapshot-id"], [CURRENT, hint, strip(head["manifest-list"])])
        r = run("back to a parent", [strip(head["manifest-list"]), *live[:1]], kind="chosen snapshot") if parent else None
        if r and r.get("fallback_version"):
            old = with_files(spark.sql(f"SELECT *, _file FROM c.db.{name} VERSION AS OF {r['fallback_version']}"))
            if name != "evolved":
                with Broken(table, [strip(head["manifest-list"]), *live[:1]]):
                    out = tempfile.mkdtemp(dir=WORK) + "/t"
                    _, r, err = corecut("rescue", table, "-o", out, "--snapshot", str(r["fallback_version"]))
                    if not r or r["state"] != "recoverable" or read(out) != sorted(old):
                        fail(f"iceberg/{name}: back to a parent: {err or r['state']}")

    if not tables:
        return
    # The result is a table like any other: register it, write to it.
    name = "mor2" if "mor2" in tables else next(iter(tables))
    table = f"{WORK}/ice/db/{name}"
    live = [r[0].replace("file:", "") for r in spark.sql(f"SELECT path FROM c.db.{name}.manifests").collect()]
    want = rows_of(spark.sql(f"SELECT * FROM c.db.{name}"))
    with Broken(table, live[:1]):
        out = f"{WORK}/ice/db/rescued"
        _, r, err = corecut("rescue", table, "-o", out)
        if not r or r["state"] != "recoverable":
            fail(f"iceberg: register: {err or r['blocked']}")
        else:
            other_readers(out, want)
            meta = glob.glob(f"{out}/metadata/*.metadata.json")[0]
            os.rename(meta, f"{out}/metadata/v1.metadata.json")
            with open(f"{out}/metadata/version-hint.text", "w") as f:
                f.write("1")
            t = "c.db.rescued"
            spark.sql(f"INSERT INTO {t} SELECT * FROM {t} WHERE id = 1")
            spark.sql(f"DELETE FROM {t} WHERE id = 2")
            got = rows_of(spark.sql(f"SELECT * FROM {t}"))
            right = sorted([r for r in want if r[0] != "2"] + [r for r in want if r[0] == "1"])
            if got != right:
                fail(f"iceberg: writing to the rescued table: {len(got)} rows, {len(right)} right")
            # Its cleanup would delete the old table's files.
            try:
                spark.sql(f"CALL c.system.expire_snapshots(table => 'db.rescued', older_than => TIMESTAMP '2100-01-01 00:00:00', retain_last => 1)").collect()
                fail("iceberg: snapshots of the rescued table can be expired")
            except Exception as e:
                if "gc.enabled" not in str(e) and "GC is disabled" not in str(e):
                    fail(f"iceberg: expire_snapshots: {str(e)[:300]}")
            note("iceberg write", "ran")


def other_readers(out, want):
    """pyiceberg registers the table and reads the same rows."""
    from pyiceberg.catalog.sql import SqlCatalog

    cat = SqlCatalog("k", uri=f"sqlite:///{WORK}/cat.db", warehouse=f"file://{WORK}/k")
    cat.create_namespace("db")
    t = cat.register_table("db.r", glob.glob(f"{out}/metadata/*.metadata.json")[0])
    got = sorted(tuple("" if v is None else str(v) for v in r.values()) for r in t.scan().to_arrow().to_pylist())
    if got != want:
        fail(f"iceberg: pyiceberg reads {len(got)} rows, {len(want)} right")
    note("iceberg pyiceberg", "read")


def pyiceberg_():
    """The same with a second writer, and no hint or catalog to ask."""
    import datetime

    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.table import StaticTable
    from pyiceberg.transforms import IdentityTransform

    cat = SqlCatalog("p", uri=f"sqlite:///{WORK}/p.db", warehouse=f"file://{WORK}/py")
    cat.create_namespace("db")

    def batch(lo, hi):
        return pa.table({"id": pa.array(range(lo, hi), pa.int64()), "c": [f"c {i % 3}" for i in range(lo, hi)],
                         "d": [datetime.date(2026, 1, 20) + datetime.timedelta(i % 25) for i in range(lo, hi)]})

    for name, part in (("flat", False), ("parted", True)):
        t = cat.create_table(f"db.{name}", batch(0, 1).schema)
        if part:
            with t.update_spec() as u:
                u.add_field("c", IdentityTransform(), "c")
        t.append(batch(0, 300))
        t.append(batch(300, 400))
        t.delete("id < 20")
        t.append(batch(400, 450))
        text = lambda rows: sorted(tuple(str(v) for v in r.values()) for r in rows)
        want = {}
        for task in t.scan().plan_files():
            import pyarrow.parquet as pq
            f = task.file.file_path
            for r in text(pq.read_table(f.replace("file://", ""), partitioning=None).to_pylist()):
                want[r] = f
        current = t.metadata_location.replace("file://", "")
        table = os.path.dirname(os.path.dirname(current))

        def read(root):
            meta = glob.glob(f"{root}/metadata/*.metadata.json")[0] if root else current
            return text(StaticTable.from_metadata(meta).scan().to_arrow().to_pylist())

        if read(None) != sorted(want):
            return fail(f"pyiceberg/{name}: the test's own rows are off")
        snap = t.current_snapshot()
        listed = snap.manifest_list.replace("file://", "")
        live = [m.manifest_path.replace("file://", "") for m in snap.manifests(t.io)]
        run = lambda label, gone, **k: attempt(
            f"pyiceberg {k.pop('kind')}", f"pyiceberg/{name}: {label}", table,
            Broken(table, gone, k.pop("cut", ())), want, read, **k)
        run("nothing", [], kind="nothing", must="intact")
        run("metadata.json (named)", [current], kind="metadata.json", args=("--metadata", current), must="recoverable")
        run("metadata.json", [current], kind="metadata.json, unnamed", must="undecided")
        run("manifest list", [listed], kind="manifest list")
        for m in live:
            run("manifest", [m], kind="manifest")
            run("manifest cut", [], cut=[m], kind="manifest")
        run("every manifest", live, kind="all manifests")
        for f in sorted(set(want.values()))[:3]:
            run("data file", [f.replace("file://", "")], gone_data=[os.path.basename(f)], kind="data file", must="rows_lost")


# --------------------------------------------------------------------------
# Delta
# --------------------------------------------------------------------------

def delta_rs():
    """The same with a second writer, which leaves no checksum files."""
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake

    def batch(lo, hi):
        return pa.table({"id": pa.array(range(lo, hi), pa.int64()), "c": [f"c {i % 3}" for i in range(lo, hi)]})

    for name, part in (("flat", None), ("parted", ["c"])):
        table = f"{WORK}/rs/{name}"
        for lo, hi in ((0, 300), (300, 400), (400, 450)):
            write_deltalake(table, batch(lo, hi), mode="append", partition_by=part)
        DeltaTable(table).delete("id < 20")
        DeltaTable(table).create_checkpoint()
        write_deltalake(table, batch(450, 470), mode="append")
        write_deltalake(table, batch(470, 480), mode="append")

        def rows(t):
            return sorted((str(r["id"]), r["c"]) for r in t.to_pyarrow_table(engine="datafusion").to_pylist())

        import pyarrow.dataset as ds
        want = {}
        for a in DeltaTable(table).file_uris():
            f = a.replace("file://", "")
            for r in ds.dataset([f]).to_table(columns=["id"]).to_pylist():
                want[(str(r["id"]), f"c {r['id'] % 3}")] = f
        read = lambda root: rows(DeltaTable(root or table))
        if read(None) != sorted(want):
            return fail(f"delta-rs/{name}: the test's own rows are off")
        log = f"{table}/_delta_log"
        run = lambda label, gone, **k: attempt(
            f"delta-rs {k.pop('kind')}", f"delta-rs/{name}: {label}", table,
            Broken(table, gone, k.pop("cut", ())), want, read, **k)
        run("nothing", [], kind="nothing", must="intact")
        for c in sorted(glob.glob(f"{log}/*[0-9].json")):
            run(f"commit {int(os.path.basename(c)[:20])}", [c], kind="commit")
        run("checkpoint", glob.glob(f"{log}/*.parquet"), kind="checkpoint", must="recoverable")
        for f in sorted(set(want.values()))[:3]:
            run("data file", [f], gone_data=[os.path.basename(f)], kind="data file", must="rows_lost")



def delta(spark):
    def ins(lo, hi):
        return insert(lo, hi)

    base = [ins(0, 300), ins(300, 500), "DELETE FROM $t WHERE id % 10 = 3", ins(500, 700),
            "UPDATE $t SET n = n + 100 WHERE id % 50 = 0", ins(700, 760)]
    dv = "'delta.enableDeletionVectors'='true'"
    many = "'delta.checkpointInterval'='4'"
    tables = {
        "plain": ("", "'delta.enableDeletionVectors'='false'", base),
        "part": ("c", "'delta.enableDeletionVectors'='false'", base),
        "dv": ("c", dv, base),
        "a b%c": ("c", dv, base[:4]),
        "cp": ("", f"{many}, {dv}", base + [ins(760 + i * 10, 770 + i * 10) for i in range(4)]),
        "appends": ("c", "'delta.enableDeletionVectors'='false'", [ins(i * 50, i * 50 + 50) for i in range(5)]),
        "mapped": ("c", f"{dv}, 'delta.columnMapping.mode'='name'", base[:4]),
        "tracked": ("c", f"{dv}, 'delta.enableRowTracking'='true', 'delta.enableInCommitTimestamps'='true'", base[:4]),
    }
    if ARGS.table:
        tables = {k: v for k, v in tables.items() if k in ARGS.table}
    for name, (part, props, steps) in tables.items():
        path = f"{WORK}/dl/{name}"
        spark.sql(f"CREATE TABLE delta.`{path}` (id BIGINT, c STRING, n INT, d DATE) USING delta "
                  f"{'PARTITIONED BY (' + part + ')' if part else ''} TBLPROPERTIES ({props})")
        for s in steps:
            spark.sql(s.replace("$t", f"delta.`{path}`"))

    from pyspark.sql.functions import col

    for name in tables:
        table = f"{WORK}/dl/{name}"
        log = f"{table}/_delta_log"

        def load(root):
            spark._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()
            return spark.read.format("delta").load(root or table)

        read = lambda root: rows_of(load(root))
        want = with_files(load(None).select("*", col("_metadata.file_path")))
        from urllib.parse import unquote
        want = {k: unquote(unquote(v)) for k, v in want.items()}
        commits = sorted(glob.glob(f"{glob.escape(log)}/*[0-9].json"))
        checks = sorted(glob.glob(f"{glob.escape(log)}/*.crc"))
        cps = sorted(glob.glob(f"{glob.escape(log)}/*.checkpoint*"))
        run = lambda label, gone, **k: attempt(
            f"delta {k.pop('kind')}", f"delta/{name}: {label}", table,
            Broken(table, gone, k.pop("cut", ()), k.pop("added", ())), want, read, **k)

        run("nothing", [], kind="nothing", must="intact")
        for c in commits:
            v = int(os.path.basename(c)[:20])
            run(f"commit {v}", [c], kind="commit")
            run(f"commit {v} cut", [], cut=[c], kind="commit")
            # Without the lists of files small tables' checksums carry, as in
            # a large table.
            with Thin(checks):
                run(f"commit {v}, large table", [c], kind="commit, large table")
            run(f"commit {v}, no checksums", [c, *checks], kind="commit, no checksums")
        for a, b in itertools.combinations(commits[-4:], 2):
            with Thin(checks):
                run("two commits, large table", [a, b], kind="commit, large table")
        if cps:
            run("checkpoints", cps, kind="checkpoint")
            run("checkpoint cut", [], cut=cps[-1:], kind="checkpoint")
            old = [c for c in commits if int(os.path.basename(c)[:20]) <= 4]
            run("checkpoint and the commits it stood for", cps + old, kind="checkpoint + commits")
            run("the same, no checksums", cps + old + checks, kind="checkpoint + commits, no checksums")
        run("the whole log but checksums", commits + cps, kind="every commit")
        names = {os.path.basename(f) for f in want.values()}
        data = sorted(f for f in glob.glob(f"{glob.escape(table)}/**/*.parquet", recursive=True)
                      if "_delta_log" not in f and os.path.basename(f) in names)
        for f in data[:3]:
            run("data file", [f], gone_data=[os.path.basename(f)], kind="data file", must="rows_lost")
        run("data file cut", [], cut=[data[-1]], gone_data=[os.path.basename(data[-1])], kind="data file", must="rows_lost")
        for f in glob.glob(f"{glob.escape(table)}/**/deletion_vector_*.bin", recursive=True):
            run("vector", [f], kind="deletion vector")
        last = int(os.path.basename(commits[-1])[:20])
        traces = [f for f in commits[-1:] + checks[-1:] + cps if f"{last:020}" in f]
        hint = f"{log}/_last_checkpoint"
        if os.path.exists(hint) and json.load(open(hint))["version"] == last:
            traces.append(hint)
        shaken("delta", name, table, want, read, last, traces)
        with Thin(checks):
            shaken("delta", f"{name}, large", table, want, read, last, traces)
        stray = [(data[0], os.path.dirname(data[0]) + "/part-00000-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee.c000.snappy.parquet")]
        for c in commits[-3:]:
            with Thin(checks):
                run("commit, with a stranger", [c], added=stray, kind="commit, strangers")

    if not tables:
        return
    # The result is a table like any other.
    name = next(iter(tables))
    table = f"{WORK}/dl/{name}"
    data = [f for f in glob.glob(f"{table}/**/*.parquet", recursive=True) if "_delta_log" not in f]
    commits = sorted(glob.glob(f"{table}/_delta_log/*[0-9].json"))
    with Broken(table, commits[-1:]):
        out = tempfile.mkdtemp(dir=WORK) + "/t"
        _, r, err = corecut("rescue", table, "-o", out)
        if not r or r["state"] != "recoverable":
            return fail(f"delta: writing: {err or r['blocked']}")
        before = rows_of(spark.read.format("delta").load(out))
        spark.sql(f"DELETE FROM delta.`{out}` WHERE id = 1")
        spark.sql(f"OPTIMIZE delta.`{out}`")
        got = rows_of(spark.read.format("delta").load(out))
        if got != [x for x in before if x[0] != "1"]:
            fail("delta: writing to the rescued table")
        note("delta write", "ran")
    if not all(map(os.path.exists, data)):
        fail("delta: writing to the rescued table touched the old one")


class Thin:
    """Checksum files as a table of more than 100 files has them."""

    def __init__(self, checks):
        self.checks = checks

    def __enter__(self):
        self.old = {}
        for c in self.checks:
            self.old[c] = open(c).read()
            j = json.loads(self.old[c])
            j.pop("allFiles", None)
            open(c, "w").write(json.dumps(j))

    def __exit__(self, *_):
        for c, t in self.old.items():
            open(c, "w").write(t)


# --------------------------------------------------------------------------
# Lance
# --------------------------------------------------------------------------

def lance_():
    import lance
    import pyarrow as pa

    def batch(lo, hi):
        ids = list(range(lo, hi))
        return pa.table({"id": pa.array(ids, pa.int64()), "s": [f"v{i % 9}" for i in ids],
                         "v": pa.array([[float(i), 1.0] for i in ids], pa.list_(pa.float32(), 2))})

    def upsert(ds):
        ds.merge_insert("id").when_matched_update_all().when_not_matched_insert_all().execute(
            pa.table({"id": pa.array([5, 6, 9999], pa.int64()), "s": ["new"] * 3,
                      "v": pa.array([[0.0, 0.0]] * 3, pa.list_(pa.float32(), 2))}))

    plans = {
        "appends": ({}, [("append", 100, 300), ("append", 300, 400), ("append", 400, 450)]),
        "deletes": ({}, [("append", 100, 300), ("delete", "id % 7 = 3"), ("append", 300, 400), ("delete", "id < 10")]),
        "index": ({}, [("append", 100, 300), ("index",), ("delete", "id = 50"), ("append", 300, 350)]),
        "upsert": ({}, [("append", 100, 300), ("index",), ("upsert",), ("delete", "id = 50")]),
        "last_upsert": ({}, [("append", 100, 300), ("upsert",)]),
        "overwrite": ({}, [("append", 100, 300), ("overwrite", 0, 77), ("append", 77, 99)]),
        "compacted": ({}, [("append", 100, 300), ("delete", "id < 20"), ("compact",)]),
        "stable": ({"enable_stable_row_ids": True}, [("append", 100, 300), ("delete", "id % 7 = 3"), ("append", 300, 400)]),
        "whole_fragment": ({}, [("append", 100, 300), ("append", 300, 350), ("delete", "id >= 100 AND id < 300")]),
    }
    if ARGS.table:
        plans = {k: v for k, v in plans.items() if k in ARGS.table}
    for name, (opts, steps) in plans.items():
        table = f"{WORK}/la/{name}.lance"
        lance.write_dataset(batch(0, 100), table, **opts)
        for op, *a in steps:
            ds = lance.dataset(table)
            if op == "append":
                lance.write_dataset(batch(*a), table, mode="append")
            elif op == "overwrite":
                lance.write_dataset(batch(*a), table, mode="overwrite")
            elif op == "delete":
                ds.delete(a[0])
            elif op == "index":
                ds.create_scalar_index("id", "BTREE")
            elif op == "upsert":
                upsert(ds)
            elif op == "compact":
                ds.optimize.compact_files()

        def rows(ds):
            return sorted((str(r["id"]), r["s"], str(r["v"])) for r in ds.to_table().to_pylist())

        ds = lance.dataset(table)
        want = {}
        for f in ds.get_fragments():
            for r in f.to_table().to_pylist():
                want[(str(r["id"]), r["s"], str(r["v"]))] = f.data_files()[0].path

        def read(root):
            got = lance.dataset(root or table)
            all_rows = rows(got)
            # Through the index too, where one is left.
            for i in ("50", "120", "310"):
                hit = [r for r in all_rows if r[0] == i]
                found = got.to_table(filter=f"id = {i}").num_rows
                if found != len(hit):
                    raise ValueError(f"id = {i} finds {found} rows, a scan {len(hit)}")
            return all_rows

        manifests = sorted(glob.glob(f"{table}/_versions/*.manifest"))
        hint = f"{table}/_versions/latest_version_hint.json"
        txns = sorted(glob.glob(f"{table}/_transactions/*.txn"), key=lambda p: int(os.path.basename(p).split("-")[0]))
        run = lambda label, gone, **k: attempt(
            f"lance {k.pop('kind')}", f"lance/{name}: {label}", table,
            Broken(table, gone, k.pop("cut", ()), k.pop("added", ())), want, read, **k)

        run("nothing", [], kind="nothing", must="intact")
        for n in range(1, len(manifests) + 1):
            run(f"last {n} manifests", manifests[:n], kind="manifest" if n < len(manifests) else "all manifests")
        run("manifest cut", [], cut=manifests[:1], kind="manifest")
        run("manifest, no hint", [manifests[0], hint], kind="manifest, no hint", must="undecided")
        run("manifest, no hint, version given", [manifests[0], hint], kind="manifest, version given",
            args=("--snapshot", str(len(manifests))))
        run("manifest and transaction", [manifests[0], txns[-1]], kind="manifest + transaction", must="undecided")
        for f in sorted({f for f in want.values()}):
            run("data file", [f"{table}/data/{f}"], gone_data=[f], kind="data file", must="rows_lost")
        used = [f.metadata.deletion_file for f in ds.get_fragments()]
        for i, d in enumerate(used):
            if d is not None:
                p = glob.glob(f"{table}/_deletions/{ds.get_fragments()[i].fragment_id}-{d.read_version}-{d.id}.*")
                run("deletion file", p, kind="deletion file", must="undecided")
        for f in glob.glob(f"{table}/_indices/*/*")[:2]:
            run("index file", [f], kind="index file")
        run("manifest and data file", [manifests[0], f"{table}/data/{sorted(want.values())[0]}"],
            gone_data=[sorted(want.values())[0]], kind="manifest + data file")

        shaken("lance", name, table, want, read, len(manifests), [manifests[0], hint, txns[-1]])

        # Write to the result.
        with Broken(table, manifests[:1]):
            out = tempfile.mkdtemp(dir=WORK) + "/t.lance"
            _, r, _ = corecut("rescue", table, "-o", out)
            if r and r["state"] == "recoverable":
                lance.write_dataset(batch(7000, 7010), out, mode="append")
                lance.dataset(out).delete("id = 7001")
                got = rows(lance.dataset(out))
                if len(got) != len(want) + 9:
                    fail(f"lance/{name}: writing to the rescued dataset: {len(got)} rows, {len(want) + 9} right")
                note("lance write", "ran")


def deleted_again(rounds):
    """Lost deletion files: the script a rescue writes deletes the same rows
    again, or none. Tables go through random deletes, updates, merges, new
    and rewritten columns, compactions and clean-ups first, and are left with
    a delete that never was committed."""
    import datetime
    import lance
    import pyarrow as pa

    def read(ds):
        return sorted(map(str, ds.to_table().to_pylist()))

    for n in range(rounds):
        r = random.Random(ARGS.seed * 1000 + n)
        path = tempfile.mkdtemp(dir=WORK) + "/t.lance"

        def batch(lo, k):
            return pa.table({"id": pa.array(range(lo, lo + k), pa.int64()), "g": pa.array([r.randrange(9) for _ in range(k)], pa.int64()),
                             "s": [r.choice(["a", 'b"c', "d'e", None]) for _ in range(k)]})

        lance.write_dataset(batch(0, 200), path, max_rows_per_file=r.choice([40, 100, 200]))
        log = []
        for step in range(r.randint(2, 9)):
            ds = lance.dataset(path)
            lo = r.randrange(200)
            some = r.choice([f"id >= {lo} AND id < {lo + r.randint(1, 40)}", f"g = {r.randrange(9)} AND id % 3 = 0", f"id = {lo}",
                             "s = 'd''e' AND id % 4 = 1", "s = 'b\"c' AND g < 3", f"id IN ({lo}, {lo + 1}, {lo + 5})"])
            op = r.choice(["delete"] * 5 + ["update", "merge", "append", "column", "rewrite", "compact", "clean", "again"])
            log.append((op, some))
            try:
                if op == "delete":
                    ds.delete(some)
                elif op == "update":
                    ds.update({"g": "g + 1"}, where=some)
                elif op == "merge":
                    t = ds.to_table(columns=["id", "g", "s"], limit=20)
                    ds.merge_insert("id").when_matched_update_all().when_not_matched_insert_all().execute(t)
                elif op == "append":
                    lance.write_dataset(ds.to_table(filter="id < 3").combine_chunks(), path, mode="append")
                elif op == "column":
                    ds.add_columns({f"c{step}": "id * 2"})
                elif op == "rewrite":
                    ds.alter_columns({"path": "g", "data_type": r.choice([pa.int32(), pa.int64()])})
                elif op == "compact":
                    ds.optimize.compact_files(materialize_deletions=r.random() < .3)
                elif op == "clean":
                    ds.cleanup_old_versions(older_than=datetime.timedelta(0), delete_unverified=True)
                elif op == "again":
                    lance.write_dataset(ds.to_table(filter="id > 190"), path, mode="append")
            except Exception as e:  # noqa: BLE001
                log[-1] = (op, some, str(e)[:80])
        # A delete that lost: its transaction is there, no manifest names it.
        other = path + "-other"
        shutil.copytree(path, other)
        lance.dataset(other).delete(f"id < {r.randrange(1, 200)}")
        for t in set(os.listdir(other + "/_transactions")) - set(os.listdir(path + "/_transactions")):
            shutil.copy(f"{other}/_transactions/{t}", f"{path}/_transactions/{t}")
        ds = lance.dataset(path)
        want, all_ = read(ds), sum(f.physical_rows for f in ds.get_fragments())
        gone = glob.glob(path + "/_deletions/*")
        if not gone or len(want) == all_:
            note("lance deletion files, again", "no deletion left")
            continue
        for g in gone:
            os.remove(g)
        age(path)
        out = path + "-new"
        code, _, err = corecut("rescue", path, "--accept-undeleted", "-o", out)
        if err:
            fail(f"lance/deleted again {n}: {err} after {log}")
            continue
        script = out + "/delete-again.py"
        if not os.path.exists(script):
            note("lance deletion files, again", "no condition on record")
            continue
        before = lance.dataset(out).count_rows()
        p = subprocess.run([sys.executable, script, out], capture_output=True, text=True)
        if p.returncode == 0 and read(lance.dataset(out)) == want:
            note("lance deletion files, again", "the same rows")
        elif p.returncode and "nothing was deleted" in p.stderr and lance.dataset(out).count_rows() == before:
            note("lance deletion files, again", "refused")
        else:
            fail(f"lance/deleted again {n}: exit {p.returncode}, {lance.dataset(out).count_rows()} rows, {len(want)} right: {p.stderr[-300:]} after {log}")


def rows3():
    import pyarrow as pa
    return pa.table({"a": pa.array([1, 2, 3], pa.int64())})


def busy_iceberg():
    from pyiceberg.catalog.sql import SqlCatalog
    root = f"{WORK}/busy"
    os.makedirs(root)
    cat = SqlCatalog("busy", uri=f"sqlite:///{root}/c.db", warehouse=f"file://{root}")
    cat.create_namespace("n")
    t = cat.create_table("n.t", schema=rows3().schema)
    t.append(rows3())
    busy("iceberg", t.location().replace("file://", ""), lambda: t.append(rows3()))


def busy_delta():
    from deltalake import DeltaTable, write_deltalake
    t = f"{WORK}/busy_delta"

    def write():
        write_deltalake(t, rows3(), mode="append")
        DeltaTable(t).create_checkpoint()

    write()
    busy("delta", t, write)


def busy_lance():
    import lance
    t = f"{WORK}/busy.lance"
    lance.write_dataset(rows3(), t)
    busy("lance", t, lambda: lance.write_dataset(rows3(), t, mode="append"))


def main():
    global ARGS, WORK
    p = argparse.ArgumentParser()
    p.add_argument("--corecut", required=True)
    p.add_argument("--only", choices=["iceberg", "delta", "lance"], action="append")
    p.add_argument("--table", action="append")
    p.add_argument("--random", type=int, default=8, help="rounds of random damage for each table")
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--verbose", action="store_true", help="print why a rescue refused")
    p.add_argument("--packages", nargs="*", default=[
        "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0", "io.delta:delta-spark_4.1_2.13:4.5.0"])
    ARGS = p.parse_args()
    ARGS.corecut = os.path.abspath(ARGS.corecut)
    WORK = tempfile.mkdtemp(prefix="rescue-")
    start = time.time()
    try:
        only = ARGS.only or ["iceberg", "delta", "lance"]
        s = spark() if ARGS.table != ["none"] and {"iceberg", "delta"} & set(only) else None
        if "iceberg" in only:
            iceberg(s)
            pyiceberg_()
            busy_iceberg()
        if "delta" in only:
            delta(s)
            delta_rs()
            busy_delta()
        if "lance" in only:
            lance_()
            deleted_again(8 * ARGS.random)
            busy_lance()
    finally:
        shutil.rmtree(WORK, ignore_errors=True)
    for k, v in TALLY.items():
        print(f"{k}: " + ", ".join(f"{n} {s}" for s, n in sorted(v.items())))
    print(f"{len(FAILED)} failure(s) in {time.time() - start:.0f} s")
    sys.exit(bool(FAILED))


if __name__ == "__main__":
    main()
