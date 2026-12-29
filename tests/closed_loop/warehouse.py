#!/usr/bin/env python3
"""Check a whole warehouse: every broken table found, no whole one accused.

pyiceberg, delta-rs and pylance write tables, which are put side by side in S3
(moto), Google Cloud Storage and Azure (clouds.py) and on disk, among files of
no table. Some lose a file their current version needs, some only what it does
not. `corecut check` of the directory, and of an Iceberg REST catalog, must
name the first and not the others, judge each as a check of it alone does, and
say which tables it could not read.

Tables that keep their files in another bucket must be judged by what is there,
and one whose files cannot be looked at is never called whole.

Then deleted files are kept, and only the commands the screen shows are run,
from the first `check` on: every broken table must come back as it was, and
none that was deleted whole unless its own command is run. A table that lost a
file for good must end as a new one, in its place, that engines read.

    warehouse.py --corecut target/debug/corecut
"""

import argparse
import glob
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import warnings
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, unquote, urlsplit

import clouds
import undelete
from home import HOME
from undelete import STORES, Fake, MotoServer, address, clock, fail, later, new_store, upload

warnings.filterwarnings("ignore")
WH = "ware house"


def check(uri, *args):
    p = subprocess.run([ARGS.corecut, "check", uri, "--json", *args], capture_output=True, text=True, env=ENV)
    if not p.stdout.strip():
        return p.returncode, {}, p.stderr
    out = json.loads(p.stdout)
    return p.returncode, out.get("data") or {}, (out.get("error") or {}).get("message", "")


# -- tables ----------------------------------------------------------------
# Each writer makes one table at a time below `root`, and returns the files its
# current version needs, by what they are, and those it does not need.

def iceberg(root, at, name):
    """`at`: the address the table believes to be at."""
    import pyarrow as pa
    from pyiceberg.catalog.sql import SqlCatalog

    HOME.update(root=root, at=at)
    # Its files go to `root`, and say they are at `at`.
    cat = SqlCatalog("w", uri="sqlite:///:memory:", warehouse=at, **{"py-io-impl": "home.Mapped"})
    cat.create_namespace("db")
    rows = lambda lo: pa.table({"id": pa.array(range(lo, lo + 50), pa.int64())})
    t = cat.create_table(f"db.t{abs(hash(name))}", rows(0).schema, location=f"{at}/{name}")
    t.append(rows(0))
    old = [f.file.file_path for f in t.scan().plan_files()]
    t.overwrite(rows(100))
    t.append(rows(200))
    snap = t.current_snapshot()
    key = lambda uri: uri[len(at) + 1:]
    need = {
        "head": [key(t.metadata_location)],
        "log": [key(snap.manifest_list), *(key(m.manifest_path) for m in snap.manifests(t.io) if m.added_files_count)],
        "data": [key(f.file.file_path) for f in t.scan().plan_files()],
    }
    return need, [key(f) for f in old]


def delta(root, at, name):
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake

    path = f"{root}/{name}"
    rows = lambda lo: pa.table({"id": list(range(lo, lo + 50))})
    data = lambda: {os.path.relpath(p, root) for p in glob.glob(f"{glob.escape(path)}/*.parquet")}
    write_deltalake(path, rows(0))
    old = data()
    write_deltalake(path, rows(100), mode="overwrite")
    write_deltalake(path, rows(200), mode="append")
    DeltaTable(path).create_checkpoint()
    write_deltalake(path, rows(300), mode="append")
    write_deltalake(path, rows(400), mode="append")
    log = f"{name}/_delta_log/"
    # That the last commit ever was, nothing else tells: delta-rs keeps no sums.
    return {"log": [f"{log}{3:020}.json"], "data": sorted(data() - old)}, sorted(old)


def lance(root, at, name):
    import lance as ln
    import pyarrow as pa

    path = f"{root}/{name}"
    rows = lambda lo: pa.table({"id": list(range(lo, lo + 50))})
    data = lambda: {os.path.relpath(p, root) for p in glob.glob(f"{glob.escape(path)}/data/*")}
    ln.write_dataset(rows(0), path)
    old = data()
    ln.write_dataset(rows(100), path, mode="overwrite")
    ln.write_dataset(rows(200), path, mode="append")
    ln.dataset(path).delete("id = 105")
    ln.dataset(path).create_branch("dev")
    live = {f"{name}/data/{f.path}" for fr in ln.dataset(path).get_fragments() for f in fr.data_files()}
    newest = lambda k: 2 ** 64 - 1 - int(k) if len(k) == 20 else int(k)
    heads = glob.glob(f"{glob.escape(path)}/_versions/*.manifest")
    head = max(heads, key=lambda p: newest(os.path.basename(p)[:-9]))
    gone = [os.path.relpath(p, root) for p in glob.glob(f"{glob.escape(path)}/_deletions/*")]
    return {"head": [os.path.relpath(head, root)], "data": sorted(live), "deletes": gone}, sorted(old - live)


WRITERS = {"iceberg": iceberg, "delta": delta, "lance": lance}


def warehouse(at):
    """Files by key, and each table's verdict: broken, or None."""
    root = tempfile.mkdtemp(dir=WORK)
    os.makedirs(f"{root}/{WH}")
    truth, lose, cut = {}, [], []
    for fmt, write in WRITERS.items():
        make = lambda n: write(root, at, f"{WH}/{n}")
        need, _ = make(f"{fmt}/good")
        truth[f"{fmt}/good"] = False
        _, old = make(f"{fmt}/deep/é x/good, older file gone")
        truth[f"{fmt}/deep/é x/good, older file gone"] = False
        lose += old
        for kind, files in need.items():
            for i in range(len(files)):
                name = f"{fmt}/bad {kind} {i}"
                n, _ = make(name)
                truth[name] = True
                lose.append(n[kind][i])
        for kind in ("head", "data"):
            if kind in need:
                name = f"{fmt}/bad cut {kind}"
                cut.append(make(name)[0][kind][0])
                truth[name] = True
        # Its data is left and nothing says of what.
        n, _ = make(f"{fmt}/forgotten")
        for d in ("metadata", "_delta_log", "_versions", "_transactions", "tree"):
            shutil.rmtree(f"{root}/{WH}/{fmt}/forgotten/{d}", ignore_errors=True)
    files = upload(root, WH)
    for k in ("part-0.parquet", "metadata/readme.txt", "metadata/export.avro", "x/_SUCCESS"):
        files[f"{WH}/plain/{k}"] = (b"PAR1", 1.0)
    files[f"{WH}/iceberg/good/data/orphan.parquet"] = (b"PAR1", 1.0)
    for k in lose:
        del files[k]
    for k in cut:
        files[k] = (files[k][0][:-7], files[k][1])
    return files, truth


def judged(label, data, base, truth, unread=()):
    """The verdicts against the truth."""
    got = {unquote(t["uri"])[len(base) + 1:]: t for t in data.get("tables", [])}
    if set(got) != set(truth) | set(unread):
        fail(f"{label}: not found {sorted((set(truth) | set(unread)) - set(got))}, made up {sorted(set(got) - set(truth) - set(unread))}")
    for name, t in got.items():
        if name in unread:
            if not t["error"] or t["state"]:
                fail(f"{label}: {name} could not be read, and is called {t['state']}")
        elif name in truth and (t["error"] or (t["state"] != "intact") != truth[name]):
            fail(f"{label}: {name} is {t['state']} {t['error']} {(t['report'] or {}).get('problems')}")
    return got


def store(s, files, truth):
    label, base = s, f"{address(s)}/{WH}"
    if s == "s3":
        MOTO.reset()
        b = MOTO.new()
    else:
        b = Fake("none")
        HTTP[s + "bkt"] = b.s
    b.put(files)
    code, data, err = check(base)
    if code != 6:
        return fail(f"{label}: exits {code}: {err}")
    got = judged(label, data, base, truth)
    others = sum(1 for k in files if re.search("/forgotten/|/plain/", k))
    if data["other_files"] != others:
        fail(f"{label}: {data['other_files']} files of no table, {others} right")
    for name, t in got.items():
        _, one, err = check(t["uri"])
        if one.get("state") != t["state"] or one.get("problems", []) != ((t["report"] or {}).get("problems") or []):
            fail(f"{label}: {name} is {t['state']} among others and {one.get('state')} {err} alone")
    print(f"{label}: {len(got)} tables, {sum(truth.values())} broken", flush=True)

    # The bucket itself, and with nothing broken.
    good = {n: False for n, bad in truth.items() if not bad}
    b.delete([k for k in files if not any(k.startswith(f"{WH}/{n}/") for n in good)])
    for uri, base in ((address(s), address(s)), (address(s) + "/", address(s))):
        code, data, err = check(uri)
        if code:
            fail(f"{label}: exits {code} when all is well: {err}")
        judged(f"{label}, whole", data, base, {f"{WH}/{n}": False for n in good})
    if s == "s3":
        return
    base = f"{address(s)}/{WH}"
    shut = [n for n in good if n.endswith("/good")]
    b.s.denied = [f"{WH}/{n}/{d}" for n in shut for d in ("metadata", "_delta_log", "_versions")]
    code, data, err = check(base)
    if code != 3:
        fail(f"{label}: exits {code} when tables cannot be read: {err}")
    judged(f"{label}, shut", data, base, {n: False for n in good if n not in shut}, shut)
    b.s.denied = ()

    # Commits and a cleanup, after the listing and before the table is read:
    # the metadata that was listed is gone.
    root = tempfile.mkdtemp(dir=WORK)
    os.makedirs(f"{root}/{WH}")
    iceberg(root, address(s), f"{WH}/iceberg/good")
    new = upload(root, f"{WH}/iceberg/good")

    def rewrite():
        gone = [k for k in list(b.s.live) if k.startswith(f"{WH}/iceberg/good/")]
        b.put(new)
        b.delete(gone)

    b.s.first = rewrite
    code, data, err = check(base)
    if code or b.s.first:
        fail(f"{label}: exits {code} when a table is rewritten meanwhile: {err}")
    judged(f"{label}, rewritten meanwhile", data, base, good)


def shell(line, env, cwd):
    p = subprocess.run(["bash", "-c", line], capture_output=True, text=True, env=env, cwd=cwd)
    return p.returncode, p.stdout + p.stderr


def put_in_place(label, line, env, cwd, b):
    """Run the command that copies a rescued table to the storage."""
    if line.startswith("aws "):
        code, out = shell(line, env, cwd)
        return code and fail(f"{label}: {line}: {out}")
    # No such tool talks to the stand-ins: what it would do.
    words = shlex.split(line)
    if words[:4] == ["gcloud", "storage", "rsync", "--recursive"]:
        src, to = words[4:]
        to = to.removeprefix(address("gs") + "/")
    else:
        opts = dict(zip(words[4::2], words[5::2]))
        if words[:4] != ["az", "storage", "blob", "upload-batch"] or opts["--account-name"] != "acct" or opts["--destination"] != "azbkt":
            return fail(f"{label}: {line}")
        src, to = opts["--source"], opts["--destination-path"]
    b.put(upload(os.path.join(cwd, src), "", to))


def follow(label, line, env, cwd, b=None):
    """Run `line` and the one command each output names next, to the last."""
    seen = []
    for _ in range(12):
        code, out = shell(line, env, cwd)
        seen.append(line)
        copy = re.search(r" with\n  ((?:aws|gcloud|az) .*)\ncheck it with\n  (corecut check .*)$", out, re.M)
        if copy:
            put_in_place(label, copy[1], env, cwd, b)
            seen.append(copy[1])
            line = copy[2]
            continue
        then = re.search(r"^  (bash .*)$", out, re.M) or re.search(r"^next[^:]*: (corecut .*)$", out, re.M) \
            or re.search(r"^nothing [^.]*\. next[^:]*: (corecut .*)$", out, re.M)
        if not then:
            return code, out, seen
        line = then[1]
    fail(f"{label}: no end to it: {seen}")
    return code, out, seen


def rows(files, at, table, head):
    """What an engine reads in `files`, the store at `at`."""
    root = tempfile.mkdtemp(dir=WORK)
    for k, b in files.items():
        if k.startswith(f"{table}/"):
            os.makedirs(os.path.dirname(f"{root}/{k}"), exist_ok=True)
            with open(f"{root}/{k}", "wb") as f:
                f.write(b)
    if "/iceberg/" in table:
        from pyiceberg.table import StaticTable

        HOME.update(root=root, at=at)
        t = StaticTable.from_metadata(f"{at}/{head}", {"py-io-impl": "home.Mapped"}).scan().to_arrow()
    elif "/delta/" in table:
        from deltalake import DeltaTable

        t = DeltaTable(f"{root}/{table}").to_pyarrow_table()
    else:
        import lance as ln

        t = ln.dataset(f"{root}/{table}").to_table()
    return sorted(t["id"].to_pylist())


def opened(label, uri, whole):
    """A rescued table, read where it is by an engine that takes files
    outside the table's directory: the rows of the `whole` one less those of
    one file. Each file was written with the ids of one half hundred."""
    import duckdb

    s3 = {"s3.endpoint": MOTO.url, "s3.access-key-id": "k", "s3.secret-access-key": "s", "s3.region": "us-east-1"}
    try:
        if "/iceberg/" in uri:
            from pyiceberg.table import StaticTable

            bucket, _, key = uri[5:].partition("/")
            heads = [o["Key"] for o in MOTO.c.list_objects_v2(Bucket=bucket, Prefix=f"{key}/")["Contents"]]
            head, = (k for k in heads if k.endswith(".metadata.json"))
            got = StaticTable.from_metadata(f"s3://{bucket}/{head}", s3).scan().to_arrow()["id"].to_pylist()
        elif "/delta/" in uri:
            c = duckdb.connect()
            c.execute("INSTALL delta; LOAD delta; INSTALL httpfs; LOAD httpfs")
            c.execute(f"CREATE SECRET (TYPE s3, KEY_ID 'k', SECRET 's', REGION 'us-east-1', URL_STYLE 'path', USE_SSL false, ENDPOINT '{MOTO.url[7:]}')")
            got = [r[0] for r in c.execute("SELECT id FROM delta_scan(?)", [uri]).fetchall()]
        else:
            import lance as ln

            got = ln.dataset(uri, storage_options=LANCE).to_table()["id"].to_pylist()
    except Exception as e:
        return fail(f"{label}: does not open: {str(e)[:300]}")
    gone = {i // 50 for i in whole} - {i // 50 for i in got}
    if len(gone) != 1 or sorted(got) != [i for i in whole if i // 50 not in gone]:
        fail(f"{label}: {len(got)} rows of {len(whole)}, without those of {sorted(gone)}")


def elsewhere():
    """Tables that keep their data in another bucket."""
    import lance as ln
    import pyarrow as pa
    from deltalake import write_deltalake
    from pyiceberg.catalog.sql import SqlCatalog

    MOTO.reset()
    b, c = MOTO.new(), MOTO.c
    c.create_bucket(Bucket="other")
    rows = pa.table({"id": list(range(50))})
    s3 = {"s3.endpoint": MOTO.url, "s3.access-key-id": "k", "s3.secret-access-key": "s", "s3.region": "us-east-1"}
    cat = SqlCatalog("w", uri="sqlite:///:memory:", warehouse="s3://s3bkt/wh", **s3)
    cat.create_namespace("db")
    cat.create_table("db.t", rows.schema, location="s3://s3bkt/wh/iceberg", properties={"write.data.path": "s3://other/iceberg"}).append(rows)
    ln.write_dataset(rows, "s3://other/lance", storage_options=LANCE).shallow_clone("s3://s3bkt/wh/lance", 1, storage_options=LANCE)
    root = tempfile.mkdtemp(dir=WORK)
    write_deltalake(f"{root}/delta", rows)
    files = upload(root, "delta")

    def clone(name, at):
        """What Spark's SHALLOW CLONE writes: a log of absolute paths."""
        k = "delta/_delta_log/00000000000000000000.json"
        log = [json.loads(line) for line in files[k][0].splitlines()]
        for a in log:
            if "add" in a:
                a["add"]["path"] = f"{at}/{a['add']['path']}"
        b.put({f"wh/{name}/{k.split('/', 1)[1]}": ("\n".join(map(json.dumps, log)).encode(), 1.0)})

    clone("delta", "s3://other/delta")
    for k, (d, _) in files.items():
        c.put_object(Bucket="other", Key=k, Body=d)
    gs = HTTP["shut"] = Fake("none").s
    gs.denied = [""]

    def expect(label, code, **states):
        got, data, err = check("s3://s3bkt/wh")
        states = {f"s3://s3bkt/wh/{k}": v for k, v in states.items()}
        if got != code or {t["uri"]: t["state"] for t in data.get("tables", [])} != states:
            fail(f"elsewhere, {label}: exits {got} {err}: {[(t['uri'], t['state'], t['error']) for t in data.get('tables', [])]}")
        for uri, state in states.items():
            for cmd, codes in (("check", {"intact": 0, "unchecked": 3}), ("undelete", {"intact": 0, "unchecked": 3, "rows_lost": 3})):
                p = subprocess.run([ARGS.corecut, cmd, uri], capture_output=True, text=True, env=ENV)
                if p.returncode != codes.get(state, 6) or (state != "intact") == ("INTACT" in p.stdout):
                    fail(f"elsewhere, {label}: {cmd} of {uri}, {state}, exits {p.returncode}: {p.stdout}{p.stderr}")

    whole = {"iceberg": "intact", "delta": "intact", "lance": "intact"}
    expect("whole", 0, **whole)
    for name, at in (("machine", "file:///elsewhere/delta"), ("denied", "gs://shut/delta")):
        clone(name, at)
    expect("out of reach", 3, **whole, machine="unchecked", denied="unchecked")
    for k in ("machine", "denied"):
        b.delete([f"wh/{k}/_delta_log/00000000000000000000.json"])
    for o in c.list_objects_v2(Bucket="other")["Contents"]:
        if o["Key"].endswith((".parquet", ".lance")):
            c.delete_object(Bucket="other", Key=o["Key"])
    expect("deleted", 6, **dict.fromkeys(whole, "rows_lost"))
    print("elsewhere: 3 tables with their data in another bucket", flush=True)


def by_the_screen(s, files, tables):
    """`tables`: each one's files by what they are, as its writer said."""
    base = f"{address(s)}/{WH}"
    b = new_store(s)
    b.put(files)
    later(s)
    whole = lambda n: [k for k in files if k.startswith(f"{WH}/{n}/")]
    broken, dropped, unsettled = [], [], []
    # Whole without its last commit; and those whose file is gone for good.
    back, lost = "delta/set back", [n for n in tables if n.endswith("/lost")]
    for n, need in tables.items():
        kind = "dropped" if "dropped" in n else n.split("/")[1]
        if kind == "dropped" and s == "azure-directories":
            clouds.delete_directory(b.s, f"{WH}/{n}", clock())
        elif kind == "dropped":
            b.delete(whole(n))
        elif n == back:
            b.delete([f"{WH}/{n}/_delta_log/{4:020}.json"])
        elif n in lost:
            b.delete(need["data"][:1])
            b.forget(need["data"][0])
        elif kind != "good":
            b.delete(need[kind][:1])
        if n in (back, *lost):
            continue
        # Only a catalog knows which Iceberg metadata file is the last.
        (dropped if kind == "dropped" else unsettled if n == "iceberg/head" else broken if kind != "good" else []).append(n)
    cwd = tempfile.mkdtemp(dir=WORK)
    os.makedirs(f"{cwd}/bin")
    os.symlink(ARGS.corecut, f"{cwd}/bin/corecut")
    env, options = {**ENV, "PATH": f"{cwd}/bin:{ENV['PATH']}"}, ""
    if s == "s3":
        # Said once, and carried on from command to command.
        options = f" --endpoint {env.pop('AWS_ENDPOINT_URL')} --region us-east-1 --path-style"
    before = b.all()
    code, out, seen = follow(s, f"corecut check '{base}'{options}", env, cwd)
    if not re.search(r"^no deleted file is left to restore", out, re.M):
        fail(f"{s}: {seen} ends with {code}: {out}")
    code, out = shell(f"corecut check '{base}'{options}", env, cwd)
    now = b.all()
    if code != 6 or f"{len(unsettled) + len(lost)} broken" not in out:
        fail(f"{s}: ends with {code} after {seen}: {out}")
    want = {k: v[0] for k, v in files.items()}
    if any(now.get(k) != v for k, v in before.items()) or any(want.get(k) != v for k, v in now.items()):
        fail(f"{s}: a file is not what it was")
    unasked = [k for n in dropped for k in whole(n) if k in now]
    if unasked:
        fail(f"{s}: brought back though no one asked: {unasked[:3]}")
    for n in (*unsettled, back, *lost):
        if any(k not in before and k in now for k in whole(n)):
            fail(f"{s}: {n} is not settled, and files of it are back")
    code, out = shell(f"corecut undelete '{base}'{options}", env, cwd)
    for n, what in ((back, "if that was a mistake"), *((n, "next, to keep what is left") for n in lost)):
        line = re.search(rf" {re.escape(f'{base}/{n}')}: .*\n  {what}: (corecut .*)$", out, re.M)
        if not line:
            fail(f"{s}: {n} is not said: {out}")
            continue
        code, said, seen = follow(f"{s} {n}", line[1], env, cwd, b)
        if code or "INTACT" not in said:
            fail(f"{s}: {n} ends with {code} after {seen}: {said}")
        elif n in lost and s == "s3":
            opened(f"{s} {n}", f"{base}/{n}-rescued", rows(want, address(s), f"{WH}/{n}", tables[n].get("head", [""])[0]))
    for n in dropped:
        line = re.search(rf"^  {re.escape(f'{base}/{n}')}: .*\n    (corecut undelete .*)$", out, re.M)
        if not line:
            fail(f"{s}: {n} was deleted, and is not listed: {out}")
            continue
        code, said, seen = follow(f"{s} {n}", line[1], env, cwd)
        if code:
            fail(f"{s}: {n} ends with {code} after {seen}: {said}")
    now = b.all()
    for n in (*broken, *dropped, back):
        head = tables[n].get("head", [""])[0]
        try:
            got, right = (rows(f, address(s), f"{WH}/{n}", head) for f in (now, want))
        except Exception as e:
            fail(f"{s}: {n} does not open: {str(e)[:300]}")
            continue
        if got != right:
            fail(f"{s}: {n} has {len(got)} rows, {len(right)} right")
    print(f"{s}: {len(broken)} broken and {len(dropped)} deleted tables back by the commands shown", flush=True)


def kept():
    made = {}
    for s in STORES:
        at = address(s)
        if at not in made:
            root = tempfile.mkdtemp(dir=WORK)
            tables = {}
            for fmt, write in WRITERS.items():
                for kind in ("good", "head", "log", "data", "deletes", "dropped", "deep/dropped, é"):
                    n = f"{fmt}/{kind}"
                    need = write(root, at, f"{WH}/{n}")[0]
                    if kind in ("good", "dropped", "deep/dropped, é") or kind in need:
                        tables[n] = need
                    else:
                        shutil.rmtree(f"{root}/{WH}/{n}")
            for n in ("delta/set back", "delta/lost", "iceberg/lost", "lance/lost"):
                tables[n] = WRITERS[n.split("/")[0]](root, at, f"{WH}/{n}")[0]
            made[at] = upload(root, WH), tables
        by_the_screen(s, *made[at])


class Catalog(BaseHTTPRequestHandler):
    """An Iceberg REST catalog: pages of two, namespaces in namespaces."""

    tables, denied = {}, ()

    def log_message(self, *_):
        pass

    def reply(self, status, body):
        body = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        u = urlsplit(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query).items()}
        if self.headers.get("Authorization") != "Bearer t0k":
            return self.reply(401, {})
        parts = [unquote(p) for p in u.path.removeprefix("/v1/wh/namespaces").strip("/").split("/") if p]
        at = int(q.get("pageToken") or 0)

        def page(field, items):
            more = {"next-page-token": str(at + 2)} if at + 2 < len(items) else {"next-page-token": None}
            self.reply(200, {field: items[at:at + 2], **more})

        spaces = {ns[:i] for ns, _ in self.tables for i in range(1, len(ns) + 1)}
        if not parts:
            up = tuple(q["parent"].split("\x1f")) if "parent" in q else ()
            if up and up not in spaces:
                return self.reply(404, {})
            return page("namespaces", sorted(list(n) for n in spaces if n[:-1] == up))
        ns = tuple(parts[0].split("\x1f"))
        if ns in self.denied:
            return self.reply(403, {})
        if ns not in spaces:
            return self.reply(404, {})
        if len(parts) == 2:
            return page("identifiers", [{"namespace": list(n), "name": t} for n, t in self.tables if n == ns])
        head = self.tables.get((ns, parts[2]))
        if head is None:
            # What a catalog says that cannot read the table's metadata.
            return self.reply(500, {"error": {"message": "NotFoundException"}})
        self.reply(200, {"metadata-location": head, "metadata": {"location": head.rsplit("/metadata/", 1)[0]}, "config": {}})


def catalog():
    """Tables a catalog knows, wherever they are."""
    at = address("gs")
    root = tempfile.mkdtemp(dir=WORK)
    os.makedirs(f"{root}/c")
    b = Fake("none")
    HTTP["gsbkt"] = b.s
    tables, truth, lose, heads = {}, {}, [], {}
    for ns, name, kind in [(("a",), "good", None), (("a",), "good 2/é", None), (("a",), "bad", "data"), (("a",), "bad log", "log"),
                           (("a", "in ner"), "bad head", "head"), (("a", "in ner"), "good", None), (("b",), "good", None),
                           (("c",), "gone", "all"), (("shut",), "good", None)]:
        need, _ = iceberg(root, at, f"c/{len(tables)}")
        tables[ns, name] = f"{at}/{need['head'][0]}"
        heads[ns, name] = f"c/{len(tables) - 1}/"
        truth["\x1f".join(ns) + "/tables/" + name] = kind is not None
        if kind == "all":
            lose.append(heads[ns, name])
        elif kind:
            lose.append(need[kind][0])
    iceberg(root, at, "c/dropped")
    files = upload(root, "c")
    b.put({k: v for k, v in files.items() if not k.startswith(tuple(lose)) and not ("dropped" in k and "/data/" in k)})
    Catalog.tables = tables | {(("b",), "dangling"): None}
    srv = ThreadingHTTPServer(("127.0.0.1", 0), Catalog)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{srv.server_port}/v1/wh/namespaces"
    code, data, err = check(url)
    if code != 6:
        fail(f"catalog: exits {code}: {err}")
    got = judged("catalog", data, url, truth, ["b/tables/dangling"])
    for name, t in got.items():
        if name in truth and check(t["uri"])[1].get("state") != t["state"]:
            fail(f"catalog: {name} is judged otherwise alone")
    print(f"catalog: {len(got)} tables, {sum(truth.values())} broken", flush=True)
    within = lambda *ns: {n: v for n, v in truth.items() if n.split("/")[0] in ns}
    for ns, code_, names, unread in (("a", 6, within("a", "a\x1fin ner"), []), ("a\x1fin ner", 6, within("a\x1fin ner"), []),
                                     ("b", 3, within("b"), ["b/tables/dangling"])):
        code, data, err = check(f"{url}/{quote(ns, safe='')}")
        if code != code_:
            fail(f"catalog {ns!r}: exits {code}: {err}")
        judged(f"catalog {ns!r}", data, url, names, unread)
    # A namespace that may not be listed is said; one asked for is an error.
    Catalog.denied = (("shut",),)
    _, data, _ = check(url)
    judged("catalog, one namespace shut", data, url, {n: v for n, v in truth.items() if n[:4] != "shut"}, ["b/tables/dangling", "shut"])
    for bad in (f"{url}/shut", f"{url}/none"):
        code, data, err = check(bad)
        if code in (0, 3, 6) or data:
            fail(f"catalog: {bad} exits {code}: {err}")
    srv.shutdown()


def main():
    global ARGS, WORK, ENV, HTTP, MOTO, LANCE
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--corecut", required=True, type=os.path.abspath)
    p.add_argument("--only", choices=("check", "kept"), help="half of it")
    ARGS = p.parse_args()
    WORK = tempfile.mkdtemp(prefix="warehouse-")
    HTTP = undelete.HTTP = {}
    srv, url = clouds.serve(HTTP, clock)
    MOTO = undelete.MOTO = MotoServer()
    ENV = {**{k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "AZURE_", "GOOGLE_", "CORECUT_"))},
           "STORAGE_EMULATOR_HOST": url, "AZURE_STORAGE_BLOB_ENDPOINT": url,
           "GOOGLE_OAUTH_ACCESS_TOKEN": "tok&en", "AZURE_ACCESS_TOKEN": "tok&en", "CORECUT_CATALOG_TOKEN": "t0k",
           "NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1", "AWS_ENDPOINT_URL": MOTO.url, "AWS_ACCESS_KEY_ID": "k",
           "AWS_SECRET_ACCESS_KEY": "s", "AWS_DEFAULT_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "true"}
    LANCE = {"endpoint": MOTO.url, "allow_http": "true", "access_key_id": "k", "secret_access_key": "s", "region": "us-east-1"}
    try:
        if ARGS.only != "check":
            kept()
        if ARGS.only == "kept":
            return
        elsewhere()
        for s in ("s3", "gs", "az"):
            store(s, *warehouse(address(s)))
        # On disk, as it is.
        disk = f"{WORK}/disk"
        files, truth = warehouse(f"file://{disk}")
        for k, (b, _) in files.items():
            os.makedirs(os.path.dirname(f"{disk}/{k}"), exist_ok=True)
            with open(f"{disk}/{k}", "wb") as f:
                f.write(b)
        code, data, err = check(f"{disk}/{WH}")
        if code != 6:
            fail(f"disk: exits {code}: {err}")
        judged("disk", data, f"{disk}/{WH}", truth)
        catalog()
    finally:
        srv.shutdown()
        shutil.rmtree(WORK, ignore_errors=True)
        print(f"{len(undelete.FAILED)} failure(s)" if undelete.FAILED else "as it should be")


if __name__ == "__main__":
    main()
    sys.exit(bool(undelete.FAILED))
