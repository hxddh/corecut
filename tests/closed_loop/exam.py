#!/usr/bin/env python3
"""An exam anyone, or any tool, can sit: which tables are broken?

A directory of Delta, Iceberg and Lance tables, a quarter of them broken in
their current version (a data file gone or cut short, a manifest list, a
manifest or a deletion file gone), the rest whole, half of those with
something that only looks wrong: files gone that only old versions need, a
stray file no version names.

    exam.py --corecut target/release/corecut          # Corecut sits it
    exam.py --make DIR --seed 7                       # the tables in DIR/tables, the key in DIR/key.json
    exam.py --mark DIR ANSWER.json                    # {"t01": {"broken": true, "lost_rows": 120}, …}
    exam.py --corecut target/release/corecut --million   # a Delta table of a million files, one gone
"""

import argparse
import datetime
import glob
import json
import os
import random
import resource
import shutil
import subprocess
import sys
import tempfile
import time
import warnings

warnings.filterwarnings("ignore")


def rows(at, n):
    import pyarrow as pa
    return pa.table({"id": pa.array(range(at, at + n), pa.int64()), "v": [(i * 37 % 1000) / 7 for i in range(at, at + n)],
                     "s": [f"k{i % 50}" for i in range(at, at + n)]})


def local(uri):
    return uri.removeprefix("file://")


def starts(path):
    import pyarrow.parquet as pq
    return pq.ParquetFile(path).read()["id"][0].as_py()


def make(where, seed, each):
    """`each` tables of every format; returns what is true of them."""
    import lance
    import pyarrow.parquet as pq
    from deltalake import DeltaTable, write_deltalake
    from pyiceberg.catalog.sql import SqlCatalog

    r, key, tables = random.Random(seed), {}, f"{where}/tables"
    os.makedirs(tables)
    cat = SqlCatalog("c", uri=f"sqlite:///{where}/catalog.db", warehouse=f"file://{tables}")
    cat.create_namespace("x")
    breaks = {"delta": ["gone", "cut"], "iceberg": ["gone", "cut", "manifest list"], "lance": ["gone", "deletion file", "newest manifest"]}
    plan = []
    for fmt, kinds in breaks.items():
        bad = each // 4
        plan += [(fmt, kinds[i % len(kinds)]) for i in range(bad)]
        plan += [(fmt, ["whole", "old files gone", "whole", "stray file"][i % 4]) for i in range(each - bad)]
    r.shuffle(plan)
    for i, (fmt, kind) in enumerate(plan, 1):
        name = f"t{i:02d}"
        path, sizes = f"{tables}/{name}", [r.randrange(80, 400) for _ in range(9)]
        at = [sum(sizes[:j]) for j in range(9)]
        parts, lost = [rows(a, n) for a, n in zip(at, sizes)], 0
        dead = f"id >= {at[2] + 10} and id < {at[2] + 60}"

        def hurt(files):
            """The sixth file, whole in the current version, goes or is cut."""
            f = next(f for f in files if starts(f) == at[5])
            os.remove(f) if kind == "gone" else os.truncate(f, os.path.getsize(f) * 2 // 3)
            return sizes[5]

        if fmt == "delta":
            [write_deltalake(path, p, mode="append") for p in parts[:7]]
            old = set(DeltaTable(path).file_uris())
            DeltaTable(path).delete(dead)
            old -= set(DeltaTable(path).file_uris())
            [write_deltalake(path, p, mode="append") for p in parts[7:]]
            if kind == "old files gone":
                [os.remove(local(f)) for f in old]
            elif kind == "stray file":
                pq.write_table(parts[0], f"{path}/part-00000-aaaa1111-2222-4333-8444-555566667777-c000.snappy.parquet")
            elif kind != "whole":
                lost = hurt([local(f) for f in DeltaTable(path).file_uris()])
        elif fmt == "iceberg":
            t = cat.create_table(f"x.{name}", schema=parts[0].schema, location=f"file://{path}")
            files = lambda: {local(f.file.file_path) for f in t.scan().plan_files()}
            [t.append(p) for p in parts[:7]]
            old = files()
            t.delete(dead)
            old -= files()
            [t.append(p) for p in parts[7:]]
            if kind == "old files gone":
                [os.remove(f) for f in old]
                [os.remove(local(s.manifest_list)) for s in t.snapshots()[:3]]
            elif kind == "stray file":
                pq.write_table(parts[0], f"{path}/data/00000-0-aaaa1111-2222-4333-8444-555566667777.parquet")
            elif kind == "manifest list":
                os.remove(local(t.current_snapshot().manifest_list))
            elif kind != "whole":
                lost = hurt(files())
        else:
            [lance.write_dataset(p, path, mode="append" if j else "create") for j, p in enumerate(parts[:7])]
            lance.dataset(path).delete(dead)
            [lance.write_dataset(p, path, mode="append") for p in parts[7:]]
            if kind == "old files gone":
                lance.dataset(path).cleanup_old_versions(older_than=datetime.timedelta(0))
            elif kind == "stray file":
                lance.write_dataset(parts[0], f"{where}/stray-{name}")
                f = glob.glob(f"{where}/stray-{name}/data/*.lance")[0]
                os.rename(f, f"{path}/data/{os.path.basename(f)}")
                shutil.rmtree(f"{where}/stray-{name}")
            elif kind == "gone":
                os.remove(f"{path}/data/{lance.dataset(path).get_fragments()[5].data_files()[0].path}")
                lost = sizes[5]
            elif kind == "deletion file":
                [os.remove(f) for f in glob.glob(f"{path}/_deletions/*")]
            elif kind == "newest manifest":
                os.remove(max(glob.glob(f"{path}/_versions/*.manifest"), key=os.path.getmtime))
        key[name] = {"broken": kind not in ("whole", "old files gone", "stray file"), "lost_rows": lost, "what": f"{fmt}, {kind}"}
    return key


def mark(key, answer):
    wrong = 0
    for name, k in key.items():
        a = answer.get(name) or {}
        said = (bool(a.get("broken")), a.get("lost_rows") or 0)
        if said != (k["broken"], k["lost_rows"]) or not a:
            wrong += 1
            print(f"WRONG {name} ({k['what']}): said {said if a else 'nothing'}, is {(k['broken'], k['lost_rows'])}")
    print(f"{len(key) - wrong} of {len(key)} right")
    return not wrong


def sit(corecut, tables, names):
    """Corecut's answers, one table at a time."""
    out = {}
    for n in names:
        p = subprocess.run([corecut, "check", f"{tables}/{n}", "--json"], capture_output=True, text=True)
        d = (json.loads(p.stdout or "{}").get("data")) or {}
        out[n] = {"broken": p.returncode == 6, "lost_rows": d.get("lost_rows")} if p.returncode in (0, 6) else {}
    return out


def million(corecut, where, n=1_000_000):
    """A Delta table of `n` files (they take no space: only their size is
    looked at), one of them gone and one stray."""
    table = f"{where}/million"
    os.makedirs(f"{table}/_delta_log")
    schema = json.dumps({"type": "struct", "fields": [{"name": "id", "type": "long", "nullable": True, "metadata": {}}]})
    with open(f"{table}/_delta_log/{0:020}.json", "w") as f:
        f.write(json.dumps({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}) + "\n")
        f.write(json.dumps({"metaData": {"id": "m", "format": {"provider": "parquet", "options": {}}, "schemaString": schema,
                                         "partitionColumns": [], "configuration": {}}}) + "\n")
        for i in range(n):
            f.write('{"add":{"path":"%03d/part-%07d.parquet","partitionValues":{},"size":4096,"modificationTime":1,"dataChange":true,"stats":"{\\"numRecords\\":%d}"}}\n'
                    % (i % 1000, i, 1 + i % 7))
    [os.mkdir(f"{table}/{d:03d}") for d in range(1000)]
    for i in range(n):
        fd = os.open(f"{table}/{i % 1000:03d}/part-{i:07d}.parquet", os.O_CREAT | os.O_WRONLY)
        os.ftruncate(fd, 4096)
        os.close(fd)
    gone = 777_777 % n
    os.rename(f"{table}/{gone % 1000:03d}/part-{gone:07d}.parquet", f"{table}/000/stray.parquet")
    start = time.time()
    a = sit(corecut, where, ["million"])["million"]
    took, memory = time.time() - start, resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss // 1024
    print(f"{n} files: {a}, {took:.0f} s, {memory} MiB")
    return a == {"broken": True, "lost_rows": 1 + gone % 7} and took < 120 and memory < 1500


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--corecut")
    p.add_argument("--make", metavar="DIR")
    p.add_argument("--mark", nargs=2, metavar=("DIR", "ANSWER"))
    p.add_argument("--million", action="store_true")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--each", type=int, default=16, help="tables of each format")
    args = p.parse_args()
    if args.mark:
        return mark(json.load(open(f"{args.mark[0]}/key.json")), json.load(open(args.mark[1])))
    if args.make:
        key = make(os.path.abspath(args.make), args.seed, args.each)
        with open(f"{args.make}/key.json", "w") as f:
            json.dump(key, f, indent=1)
        print(f"{len(key)} tables in {args.make}/tables; the key is {args.make}/key.json: keep it from who sits the exam")
        return True
    if not args.corecut:
        p.error("--corecut, --make or --mark")
    where, corecut = tempfile.mkdtemp(prefix="exam-"), os.path.abspath(args.corecut)
    try:
        if args.million:
            return million(corecut, where)
        key = make(where, args.seed, args.each)
        start = time.time()
        answer = sit(corecut, f"{where}/tables", key)
        print(f"answered in {time.time() - start:.1f} s")
        return mark(key, answer)
    finally:
        shutil.rmtree(where, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(not main())
