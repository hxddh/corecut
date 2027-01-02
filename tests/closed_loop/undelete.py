#!/usr/bin/env python3
"""Delete tables from object stores that keep what is deleted, and get them back.

Spark (Iceberg, Delta) and pylance write the tables; they are uploaded to S3
(moto), Google Cloud Storage and Azure (clouds.py). Single files, the log and
the whole table are deleted; `corecut undelete` writes its script, the script
runs, and the engine reads the table that is then in the store. Either it holds
exactly the rows it held, every file is the one it was and none that was there
is touched, or undelete says what is gone. Anything else fails.

    undelete.py --corecut target/debug/corecut [--only iceberg|delta|lance] [--cloud s3|gs|azure]
"""

import argparse
import glob
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time
import warnings
from concurrent.futures import ThreadPoolExecutor

import clouds

warnings.filterwarnings("ignore", category=DeprecationWarning)
FAILED, TALLY = [], {}
STORES = ["s3", "gs", "gs-versions", "azure", "azure-versions", "azure-directories"]


def fail(what):
    FAILED.append(what)
    print(f"FAIL {what}", flush=True)


def note(kind, what):
    t = TALLY.setdefault(kind, {})
    t[what] = t.get(what, 0) + 1


def address(store):
    return {"s3": "s3://s3bkt", "gs": "gs://gsbkt", "az": "abfss://azbkt@acct.dfs.core.windows.net"}[store[:2]]


def later(store):
    """The next thing happens in another second."""
    global AHEAD
    if store == "s3":
        time.sleep(1.05)
    else:
        AHEAD += 1.05


class Fake:
    """Google or Azure: times are ours to set."""

    def __init__(self, mode):
        self.s = clouds.Store(mode)

    def put(self, files):
        for k, (b, t) in files.items():
            self.s.put(k, b, t)

    def delete(self, keys):
        for k in keys:
            self.s.delete(k, clock())

    def all(self):
        return {k: v.data for k, v in self.s.live.items()}

    def forget(self, key):
        self.s.forget(key)


class Moto:
    def __init__(self, client):
        self.c = client

    def put(self, files):
        for k, (b, _) in files.items():
            self.c.put_object(Bucket="s3bkt", Key=k, Body=b)

    def delete(self, keys):
        for i in range(0, len(keys), 1000):
            self.c.delete_objects(Bucket="s3bkt", Delete={"Objects": [{"Key": k} for k in keys[i:i + 1000]]})

    def all(self):
        keys = [o["Key"] for p in self.c.get_paginator("list_objects_v2").paginate(Bucket="s3bkt")
                for o in p.get("Contents", [])]
        with ThreadPoolExecutor(8) as x:
            return dict(zip(keys, x.map(lambda k: self.c.get_object(Bucket="s3bkt", Key=k)["Body"].read(), keys)))

    def forget(self, key):
        for v in self.c.list_object_versions(Bucket="s3bkt", Prefix=key).get("Versions", []):
            self.c.delete_object(Bucket="s3bkt", Key=key, VersionId=v["VersionId"])


AHEAD = 0.0


def clock():
    """Now, and never the same twice."""
    global AHEAD
    AHEAD += 0.002
    return time.time() + AHEAD


def run_corecut(cmd, uri, *args):
    p = subprocess.run([ARGS.corecut, cmd, uri, "--json", *args], capture_output=True, text=True, env=ENV)
    out = json.loads(p.stdout) if p.stdout.strip() else {}
    if not out.get("ok"):
        return p.returncode, None, (out.get("error") or {}).get("message") or p.stderr
    return p.returncode, out["data"], ""


def attempt(store, label, files, gone, read, want, args=(), must="restorable", forget=(), then=None, wipe=None, tick=False):
    """Upload, delete, restore, compare."""
    name = f"{store} {label}"
    kind = store
    b = new_store(store)
    b.put(files)
    later(store)
    if wipe:
        clouds.delete_directory(b.s, wipe, clock())
    if tick:
        # The clock's second turns after the first file.
        global AHEAD
        AHEAD += 0.997 - clock() % 1 if clock() % 1 < 0.99 else 0
        b.delete(list(gone)[:1])
        AHEAD += 1 - clock() % 1
        gone = list(gone)[1:]
    b.delete(list(gone))
    for k in forget:
        b.forget(k)
    if then:
        later(store)
        then(b)
    before = b.all()
    uri = f"{address(store)}/{TABLE}"
    steps = 0
    more = list(args)
    while True:
        out = tempfile.mkdtemp(dir=WORK) + "/o"
        code, r, err = run_corecut("undelete", uri, "-o", out, *more)
        if r is None:
            return fail(f"{name}: {err}")
        if b.all() != before and steps == 0:
            fail(f"{name}: undelete changed the storage")
        got = r["outcome"]
        if got == "metadata_first" or got == "restorable" or got == "partly":
            p = subprocess.run(["bash", f"{out}/restore.sh"], capture_output=True, text=True, env=ENV)
            if p.returncode:
                return fail(f"{name}: restore.sh: {p.stdout[-300:]} {p.stderr[-500:]}")
            # ADLS Gen2 ?deletionid= entries are consumed on restore, so a second
            # run with the same deletionid returns 404 (which restore.sh must not
            # ignore); S3, GCS, and Azure Blob soft-delete/versioning are idempotent.
            if store != "azure-directories":
                after_first = b.all()
                p2 = subprocess.run(["bash", f"{out}/restore.sh"], capture_output=True, text=True, env=ENV)
                if p2.returncode:
                    return fail(f"{name}: restore.sh (second run): {p2.stdout[-300:]} {p2.stderr[-500:]}")
                if b.all() != after_first:
                    return fail(f"{name}: restore.sh second run changed the storage")
            steps += 1
        if got != "metadata_first" or steps > 4:
            break
        if r["metadata"] and "--metadata" not in more:
            more += ["--metadata", r["metadata"]]
    if got == "nothing_missing" and steps:
        got = "restorable"  # The metadata was all that was gone.
    note(kind, f"{got} in {steps} step(s)" if steps else got)
    if got != must:
        return fail(f"{name}: {got}, not {must}: {r['table']['blocked']} {r['table']['problems'][:3]}")
    if code != {"restorable": 0, "nothing_missing": 0, "partly": 3, "lost": 3, "undecided": 6}.get(got):
        fail(f"{name}: {got} exits {code}")
    after = b.all()
    for k, v in before.items():
        if after.get(k) != v:
            fail(f"{name}: {k} was there and is changed")
    for k in set(after) - set(before):
        if k not in files or after[k] != files[k][0]:
            fail(f"{name}: {k} is not the file it was")
    if got not in ("restorable", "nothing_missing"):
        return r
    # What came back is what was needed, or metadata of the same time.
    code, c, err = run_corecut("check", uri, *more[:2] if "--metadata" in more else [])
    if code != 0:
        fail(f"{name}: check after it exits {code}: {err or c['problems'][:2] or c['blocked']}")
    home = f"{ROOTS[store[:2]]}/{TABLE}"
    shutil.rmtree(home, ignore_errors=True)
    for k, v in after.items():
        p = f"{ROOTS[store[:2]]}/{k}"
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(v)
    try:
        rows = read(home)
    except Exception as e:
        return fail(f"{name}: does not open: {str(e)[:500]}")
    if rows != want:
        fail(f"{name}: {len(rows)} rows, {len(want)} right")
    return r


def new_store(store):
    if store == "s3":
        MOTO.reset()
        return MOTO.new()
    f = Fake({"gs": "soft", "gs-versions": "versions", "azure": "soft", "azure-versions": "versions",
              "azure-directories": "directories"}[store])
    HTTP[store[:2] + "bkt"] = f.s
    return f


class MotoServer:
    def __init__(self):
        import logging

        import boto3
        from moto.server import ThreadedMotoServer

        logging.getLogger("werkzeug").setLevel(logging.ERROR)

        self.srv = ThreadedMotoServer(port=0, verbose=False)
        self.srv.start()
        host, port = self.srv.get_host_and_port()
        self.url = f"http://127.0.0.1:{port}"
        self.c = boto3.client("s3", endpoint_url=self.url, region_name="us-east-1",
                              aws_access_key_id="k", aws_secret_access_key="s")

    def reset(self):
        import urllib.request

        urllib.request.urlopen(urllib.request.Request(f"{self.url}/moto-api/reset", method="POST")).read()

    def new(self):
        self.c.create_bucket(Bucket="s3bkt")
        self.c.put_bucket_versioning(Bucket="s3bkt", VersioningConfiguration={"Status": "Enabled"})
        return Moto(self.c)


def upload(root, key, to=None):
    """Files below root/key, named below `to` or as they are, as (bytes, time): the order they were made in."""
    out = {}
    for d, _, fs in os.walk(f"{root}/{key}"):
        for f in fs:
            p = os.path.join(d, f)
            if not f.endswith(".crc") or "_delta_log" in d and not f.startswith("."):
                with open(p, "rb") as h:
                    name = os.path.relpath(p, root)
                    out[name if to is None else f"{to}/{name}"] = (h.read(), os.stat(p).st_mtime)
    return dict(sorted(out.items(), key=lambda e: e[1][1]))


def cases(store, name, files, meta, data, deletes, read, want, head=None):
    """`meta`: the files the current version is read through; `head` the one
    that makes it."""
    t = lambda label, gone, **k: attempt(store, f"{name}: {label}", files, gone, read, want, **k)
    t("nothing", [], must="nothing_missing")
    t("a data file", data[:1])
    t("every data file", data)
    if deletes:
        t("a delete file", deletes[:1])
    for m in meta:
        # Only its catalog knows that an Iceberg table's last commit is gone.
        named = ("--metadata", f"{address(store)}/{m}") if m == head and m.endswith(".metadata.json") else ()
        t(f"{os.path.basename(m)[-24:]}", [m], args=named)
    if head and head.endswith(".metadata.json"):
        t("the last metadata file, unnamed", [head], must="undecided")
    log = [k for k in files if k.split("/")[2] in ("metadata", "_delta_log", "_versions", "_transactions")]
    t("the log", log)
    everything = list(files)
    random.Random(name).shuffle(everything)
    t("the whole table", everything)
    t("the whole table, one data file expired", everything, forget=data[:1], must="partly")
    t("everything expired", data[:2], forget=data[:2], must="lost")
    if store == "azure-directories":
        t("the table's directory", [], wipe=TABLE)
        t("the directory above it", [], wipe=TABLE.split("/")[0])
        t("the log's directory", [], wipe=os.path.dirname(head))
        t("the data's directories", [], wipe=os.path.dirname(data[0])) if os.path.dirname(data[0]) != TABLE else None


# --------------------------------------------------------------------------

def spark():
    from pyspark.sql import SparkSession

    jars = os.environ.get("CLOSED_LOOP_JARS")
    b = (SparkSession.builder.master("local[2]").appName("undelete")
         .config("spark.ui.enabled", "false").config("spark.driver.memory", "2g")
         .config("spark.sql.shuffle.partitions", "2").config("spark.default.parallelism", "2")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
                                         "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.databricks.delta.snapshotPartitions", "2"))
    # Addresses of each store, on local disk.
    for s in ("s3", "gs", "az"):
        scheme, host = address(s).split("://")
        b = (b.config(f"spark.hadoop.fs.{scheme}.impl", "org.apache.hadoop.fs.viewfs.ViewFileSystemOverloadScheme")
             .config(f"spark.hadoop.fs.viewfs.overload.scheme.target.{scheme}.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
             .config(f"spark.hadoop.fs.viewfs.mounttable.{host}.link./w", f"file://{ROOTS[s]}/w")
             .config(f"spark.hadoop.fs.viewfs.mounttable.{host.split('@')[-1]}.link./w", f"file://{ROOTS[s]}/w")
             .config(f"spark.hadoop.fs.{scheme}.impl.disable.cache", "true")
             .config(f"spark.sql.catalog.{s}", "org.apache.iceberg.spark.SparkCatalog")
             .config(f"spark.sql.catalog.{s}.type", "hadoop")
             .config(f"spark.sql.catalog.{s}.warehouse", f"{address(s)}/w")
             .config(f"spark.sql.catalog.{s}.cache-enabled", "false"))
    b = b.config("spark.jars", ",".join(sorted(glob.glob(f"{jars}/*.jar")))) if jars else b.config(
        "spark.jars.packages", ",".join(ARGS.packages))
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("OFF")
    return s


def rows_of(df):
    return sorted(tuple("" if v is None else str(v) for v in r) for r in df.collect())


def insert(lo, hi):
    return (f"INSERT INTO $t SELECT id, concat('c ', id % 3), cast(id % 7 AS INT), "
            f"date_add(DATE'2026-01-20', cast(id % 25 AS INT)) FROM range({lo}, {hi})")


CHANGES = [insert(0, 200), insert(200, 300), "DELETE FROM $t WHERE id % 10 = 3", insert(300, 400),
           "UPDATE $t SET n = n + 100 WHERE id % 50 = 0", insert(400, 430)]


def iceberg(spark, stores):
    global TABLE
    for s in dict.fromkeys(x[:2] for x in stores):
        for version in (2, 3):
            TABLE = f"w/ice{version}"
            t = f"{s}.ice{version}"
            spark.sql(f"CREATE TABLE {t} (id BIGINT, c STRING, n INT, d DATE) USING iceberg PARTITIONED BY (c) TBLPROPERTIES "
                      f"('format-version'='{version}', 'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read')")
            for q in CHANGES:
                spark.sql(q.replace("$t", t))
            want = rows_of(spark.table(t))
            files = upload(ROOTS[s], TABLE)
            if not files:
                sys.exit(f"{address(s)} is not mounted at {ROOTS[s]}")
            key = lambda p: p[len(address(s)) + 1:]
            n = max(int(k.split("/v")[-1].split(".")[0]) for k in files if k.endswith(".metadata.json"))
            head = f"{TABLE}/metadata/v{n}.metadata.json"
            j = json.loads(files[head][0])
            snap = next(x for x in j["snapshots"] if x["snapshot-id"] == j["current-snapshot-id"])
            meta = [head, key(snap["manifest-list"])] + [key(r[0]) for r in spark.sql(f"SELECT path FROM {t}.manifests").collect()][:3]
            live = [(r[0], key(r[1])) for r in spark.sql(f"SELECT content, file_path FROM {t}.files").collect()]
            # As a catalog has it: no hint.
            files.pop(f"{TABLE}/metadata/version-hint.text", None)
            hint = (str(n).encode(), files[head][1])
            read = lambda home: rows_of(spark.read.format("iceberg").load(f"{address(s)}/{head}"))
            for store in [x for x in stores if x[:2] == s]:
                if store != "s3":
                    attempt(store, f"iceberg {version}: whole, as the second turns", files,
                            [head, *(k for k in files if k != head)], read, want, tick=True)
                cases(store, f"iceberg {version}", files, meta, [p for c, p in live if c == 0],
                      sorted({p for c, p in live if c}), read, want, head)
                # A table without a catalog names its last version itself.
                attempt(store, f"iceberg {version}: whole, with a hint", {**files, f"{TABLE}/metadata/version-hint.text": hint},
                        [*files, f"{TABLE}/metadata/version-hint.text"], lambda home: rows_of(spark.table(t)), want)


def delta(spark, stores):
    global TABLE
    TABLE = "w/delta"
    path = f"{ROOTS['s3']}/{TABLE}"
    t = f"delta.`{path}`"
    spark.sql(f"CREATE TABLE {t} (id BIGINT, c STRING, n INT, d DATE) USING delta PARTITIONED BY (c) "
              f"TBLPROPERTIES ('delta.enableDeletionVectors'='true', 'delta.checkpointInterval'='4')")
    for q in CHANGES:
        spark.sql(q.replace("$t", t))
    want = rows_of(spark.read.format("delta").load(path))
    files = upload(ROOTS["s3"], TABLE)
    log = sorted(k for k in files if "/_delta_log/" in k)
    from urllib.parse import unquote
    last = {}
    for k in log:
        if k.endswith(".json"):
            for line in files[k][0].decode().splitlines():
                a = json.loads(line)
                for w in ("remove", "add"):
                    if w in a:
                        last[(a[w]["path"], json.dumps(a[w].get("deletionVector"), sort_keys=True))] = w
    data = sorted({f"{TABLE}/{unquote(p)}" for (p, _), w in last.items() if w == "add"})
    vectors = []
    for (_, d), w in last.items():
        d = json.loads(d)
        if w == "add" and d and d["storageType"] == "u":
            vectors.append(vector_file(d["pathOrInlineDv"]))
    vectors = sorted({k for k in files if any(k.endswith(v) for v in vectors)})
    cp = max(int(k.split("/")[-1][:20]) for k in log if ".checkpoint" in k)
    meta = [k for k in log if (k.endswith(".json") or ".checkpoint." in k) and k.split("/")[-1][:20].isdigit()
            and int(k.split("/")[-1][:20]) >= cp + (1 if k.endswith(".json") else 0)]
    head = max(k for k in log if k.split("/")[-1][20:] == ".json")
    # Only its checksum would tell that the last commit is gone.
    files = {k: v for k, v in files.items() if not k.endswith(".crc")}

    def read(home):
        spark._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()
        return rows_of(spark.read.format("delta").load(home))

    for store in stores:
        cases(store, "delta", files, meta, data, vectors, read, want, head)
        made_anew(store, "delta", files, read, want)

    # More files than one request takes.
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake

    TABLE = "w/many"
    n = 1100
    path = f"{ROOTS['s3']}/{TABLE}"
    write_deltalake(path, pa.table({"p": list(range(n)), "x": list(range(n))}), partition_by=["p"])
    files = upload(ROOTS["s3"], TABLE)
    many = lambda home: sorted(DeltaTable(home).to_pyarrow_table().column("x").to_pylist())
    for store in stores:
        attempt(store, "delta: 1100 files", files, list(files), many, list(range(n)))


def vector_file(z):
    """The file of a deletion vector: its id is the last 20 characters, base 85."""
    import uuid

    z85 = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#"
    b = b""
    for i in range(len(z) - 20, len(z), 5):
        n = 0
        for c in z[i:i + 5]:
            n = n * 85 + z85.index(c)
        b += n.to_bytes(4, "big")
    return f"deletion_vector_{uuid.UUID(bytes=b)}.bin"


def made_anew(store, name, files, read, want):
    """The table is dropped, and another made at its place."""
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake

    global TABLE
    was, at = TABLE, tempfile.mkdtemp(dir=WORK)
    write_deltalake(f"{at}/{TABLE}", pa.table({"id": [1, 2, 3]}))
    new = {k: (b, clock()) for k, (b, _) in upload(at, TABLE).items()}

    def then(b):
        b.put({k: (v, clock()) for k, (v, _) in new.items()})

    r = attempt(store, f"{name}: made anew", files, list(files),
                lambda home: sorted(DeltaTable(home).to_pyarrow_table().column("id").to_pylist()),
                [1, 2, 3], then=then,
                # Azure does not say when an earlier version was replaced.
                must="undecided" if store == "azure-versions" else "nothing_missing")
    if r and store != "azure-versions" and not any("earlier table" in n for n in r["table"]["notes"]):
        fail(f"{store} {name}: made anew: not a word on the earlier table")
    # Part of the log was copied back by hand: not taken for a new table.
    # Google tells that it is the file that was deleted.
    some = sorted(k for k in files if k.endswith("00001.json"))[0]
    attempt(store, f"{name}: a commit put back by hand", files, list(files), read, want, must="restorable" if store[:2] == "gs" else "undecided",
            then=lambda b: b.put({some: (files[some][0], clock())}))
    TABLE = was


def lance_(stores):
    import lance
    import pyarrow as pa

    global TABLE
    TABLE = "w/set.lance"
    path = f"{ROOTS['s3']}/{TABLE}"
    rows = lambda lo, hi: pa.table({"id": list(range(lo, hi)), "s": [f"r{i}" for i in range(lo, hi)]})
    lance.write_dataset(rows(0, 200), path, max_rows_per_file=50)
    lance.write_dataset(rows(200, 300), path, mode="append")
    lance.dataset(path).delete("id % 10 = 3")
    lance.write_dataset(rows(300, 330), path, mode="append")
    read = lambda home: sorted(lance.dataset(home).to_table().column("id").to_pylist())
    want = read(path)
    files = upload(ROOTS["s3"], TABLE)
    names = {f"v{v}": k for k in files if "/_versions/" in k and k.endswith(".manifest")
             for v in [2 ** 64 - 1 - int(k.split("/")[-1][:-9]) if len(k.split("/")[-1]) == 29 else int(k.split("/")[-1][:-9])]}
    head = names[max(names, key=lambda v: int(v[1:]))]
    data = sorted(f"{TABLE}/data/{f.path}" for fr in lance.dataset(path).get_fragments() for f in fr.data_files())
    deletes = sorted(k for k in files if "/_deletions/" in k)
    for store in stores:
        cases(store, "lance", files, [head], data, deletes, read, want, head)


def main():
    global ARGS, WORK, ROOTS, ENV, HTTP, MOTO
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--corecut", required=True, type=os.path.abspath)
    p.add_argument("--only", action="append", choices=["iceberg", "delta", "lance"])
    p.add_argument("--store", action="append", choices=STORES)
    p.add_argument("--cloud", choices=["s3", "gs", "azure"], help="every store of one cloud")
    p.add_argument("--packages", nargs="*", default=[
        "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0", "io.delta:delta-spark_4.1_2.13:4.5.0"])
    ARGS = p.parse_args()
    stores = ARGS.store or [s for s in STORES if s.startswith(ARGS.cloud or "")]
    only = ARGS.only or ["iceberg", "delta", "lance"]
    WORK = tempfile.mkdtemp(prefix="undelete-")
    ROOTS = {s: f"{WORK}/{s}" for s in ("s3", "gs", "az")}
    for r in ROOTS.values():
        os.makedirs(f"{r}/w")
    HTTP = {}
    srv, url = clouds.serve(HTTP, clock)
    ENV = {**{k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "AZURE_", "GOOGLE_"))},
           "STORAGE_EMULATOR_HOST": url, "AZURE_STORAGE_BLOB_ENDPOINT": url,
           "GOOGLE_OAUTH_ACCESS_TOKEN": "tok&en", "AZURE_ACCESS_TOKEN": "tok&en",
           "NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"}
    if "s3" in stores:
        MOTO = MotoServer()
        ENV |= {"AWS_ENDPOINT_URL": MOTO.url, "AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s",
                "AWS_DEFAULT_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "true"}
    try:
        s = spark() if {"iceberg", "delta"} & set(only) else None
        if "iceberg" in only:
            iceberg(s, stores)
        if "delta" in only:
            delta(s, stores)
        if "lance" in only:
            lance_(stores)
    finally:
        srv.shutdown()
        shutil.rmtree(WORK, ignore_errors=True)
    for k, t in sorted(TALLY.items()):
        print(k, ", ".join(f"{n} {s}" for s, n in sorted(t.items())))
    print(f"{len(FAILED)} failure(s)" if FAILED else "every table came back whole, or undelete said what is gone")
    sys.exit(bool(FAILED))


if __name__ == "__main__":
    main()
