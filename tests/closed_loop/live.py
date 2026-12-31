#!/usr/bin/env python3
"""Check tables while they are written to: none may be called broken.

pylance, delta-rs and pyiceberg append to a table, rewrite its files and clean
up behind them, all at once, and are killed at random moments. Meanwhile
`corecut check` runs without a pause. Nothing is ever lost, so every check
must say so. Once the writers are done, the rows it counts must be the
engine's; then one file is taken away for good, and it must be missed.

On disk, or with `--store s3` in a local S3 (moto), where a listing comes page
by page over the network while files come and go.

    live.py --corecut target/debug/corecut [--only lance|delta|iceberg] [--store s3] [--seconds 40]
"""

import argparse
import collections
import datetime
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import warnings

warnings.filterwarnings("ignore")
FORMATS = ("lance", "delta", "iceberg")


def rows(at, n=50):
    import pyarrow as pa
    return pa.table({"id": pa.array(range(at, at + n), pa.int64())})


def remote():
    """The options of the local S3, when the tables are there."""
    return os.environ.get("AWS_ENDPOINT_URL")


class Lance:
    def __init__(self, work):
        import lance
        self.lance, self.path = lance, f"{work}/lance"
        self.opts = {"endpoint": remote(), "allow_http": "true"} if remote() else None

    def open(self):
        return self.lance.dataset(self.path, storage_options=self.opts)

    def create(self):
        self.lance.write_dataset(rows(0), self.path, storage_options=self.opts)

    def append(self, at):
        self.lance.write_dataset(rows(at), self.path, mode="append", storage_options=self.opts)

    def rewrite(self, _):
        self.open().optimize.compact_files()
        self.open().cleanup_old_versions(older_than=datetime.timedelta(0))

    def count(self):
        return self.open().count_rows()

    def a_file(self):
        return f"{self.path}/data/{self.open().get_fragments()[0].data_files()[0].path}"


class Delta:
    def __init__(self, work):
        import deltalake
        self.lib, self.path = deltalake, f"{work}/delta"
        self.opts = {"AWS_ENDPOINT_URL": remote(), "AWS_ALLOW_HTTP": "true", "aws_conditional_put": "etag"} if remote() else None

    def open(self):
        return self.lib.DeltaTable(self.path, storage_options=self.opts)

    def create(self):
        self.append(0)

    def append(self, at):
        self.lib.write_deltalake(self.path, rows(at), mode="append", storage_options=self.opts)

    def rewrite(self, n):
        self.open().optimize.compact()
        # As the writers of a file not committed yet need it: an hour.
        self.open().vacuum(retention_hours=1, enforce_retention_duration=False, dry_run=False)
        if n % 3 == 0:
            self.open().create_checkpoint()

    def count(self):
        return self.open().to_pyarrow_table().num_rows

    def a_file(self):
        return self.open().file_uris()[0].removeprefix("file://")


class Iceberg:
    def __init__(self, work):
        from pyiceberg.catalog.sql import SqlCatalog
        self.path = f"{work}/iceberg"
        self.uri = self.path if remote() else f"file://{self.path}"
        more = {"s3.endpoint": remote()} if remote() else {}
        self.cat = SqlCatalog("c", uri=f"sqlite:///{os.environ['LIVE_CATALOG']}", warehouse=self.uri, **more)

    def create(self):
        self.cat.create_namespace("n")
        self.cat.create_table("n.t", schema=rows(0).schema, location=self.uri)
        self.append(0)

    def append(self, at):
        self.cat.load_table("n.t").append(rows(at))

    def rewrite(self, _):
        t = self.cat.load_table("n.t")
        t.overwrite(t.scan().to_arrow())

    def count(self):
        return self.cat.load_table("n.t").scan().to_arrow().num_rows

    def a_file(self):
        return next(iter(self.cat.load_table("n.t").scan().plan_files())).file.file_path.removeprefix("file://")


def table(fmt, work):
    return {"lance": Lance, "delta": Delta, "iceberg": Iceberg}[fmt](work)


def work_on(fmt, work, role, seed, end):
    """A writer or a rewriter, until it is killed or `end`. A commit that
    loses to another one is not an error here."""
    t, n = table(fmt, work), 0
    while time.time() < end:
        try:
            t.append(seed * 10**7 + n * 50) if role == "append" else t.rewrite(n)
        except Exception:  # noqa: BLE001
            pass
        n += 1
        time.sleep(0 if role == "append" else 0.1)


def check(corecut, path):
    p = subprocess.run([corecut, "check", path, "--json"], capture_output=True, text=True)
    out = json.loads(p.stdout) if p.stdout.strip() else {}
    return p.returncode, out.get("data") or {}, p.stderr or json.dumps(out.get("error"))


def remove(path):
    if not path.startswith("s3://"):
        return os.remove(path)
    import boto3
    bucket, key = path.removeprefix("s3://").split("/", 1)
    boto3.client("s3", endpoint_url=remote()).delete_object(Bucket=bucket, Key=key)


def live(fmt, args):
    here = tempfile.mkdtemp(prefix=f"live-{fmt}-")
    os.environ["LIVE_CATALOG"] = f"{here}/catalog.db"
    work = f"s3://live/{fmt}" if remote() else here
    failed = []
    try:
        t = table(fmt, work)
        t.create()
        end = time.time() + args.seconds
        codes, lock = collections.Counter(), threading.Lock()

        def look():
            while time.time() < end - 1:
                code, data, err = check(args.corecut, t.path)
                with lock:
                    codes[code] += 1
                    if code and len(failed) < 3:
                        failed.append(f"called broken while it was written to (exit {code}): {json.dumps(data)[:1500]} {err[:500]}")

        def start(role, seed):
            return subprocess.Popen(
                [sys.executable, __file__, "--worker", role, "--seed", str(seed), "--until", str(end), "--only", fmt, "--work", work],
                stderr=subprocess.DEVNULL)

        lookers = [threading.Thread(target=look) for _ in range(2)]
        [x.start() for x in lookers]
        seed, killed, r = 3, 0, random.Random(args.seed)
        workers = [("append", start("append", 1)), ("append", start("append", 2)), ("rewrite", start("rewrite", 3))]
        while time.time() < end - 5:
            time.sleep(r.uniform(1, 3))
            role, p = workers.pop(r.randrange(len(workers)))
            p.kill()
            p.wait()
            killed, seed = killed + 1, seed + 1
            workers.append((role, start(role, seed)))
        [p.wait() for _, p in workers]
        [x.join() for x in lookers]
        # A killed commit may be the last thing on record: one more ends it.
        t.append(0)
        code, data, err = check(args.corecut, t.path)
        want, got = t.count(), (data.get("rows") or 0) - (data.get("deleted_rows") or 0)
        if code or got != want:
            failed.append(f"at rest: exit {code}, {got} row(s) against the engine's {want}: {json.dumps(data)[:1500]} {err[:500]}")
        remove(t.a_file())
        code, data, _ = check(args.corecut, t.path)
        if code != 6 or data.get("lost_files") != 1:
            failed.append(f"a file is gone, and it exits {code}: {json.dumps(data)[:1500]}")
        n = sum(codes.values())
        print(f"{fmt}: {n} checks while it was written to, {n - codes[0]} false alarm(s); {killed} kill(s), {want} row(s) at the end")
        if n < args.seconds / 4:
            failed.append(f"only {n} checks ran")
    finally:
        shutil.rmtree(here, ignore_errors=True)
    for f in failed:
        print(f"FAIL {fmt}: {f}")
    return not failed


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--corecut", default="target/debug/corecut")
    p.add_argument("--only", choices=FORMATS)
    p.add_argument("--seconds", type=float, default=40)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--store", choices=["disk", "s3"], default="disk")
    p.add_argument("--port", type=int, default=5057)
    p.add_argument("--worker", help=argparse.SUPPRESS)
    p.add_argument("--work", help=argparse.SUPPRESS)
    p.add_argument("--until", type=float, help=argparse.SUPPRESS)
    args = p.parse_args()
    if args.worker:
        work_on(args.only, args.work, args.worker, args.seed, args.until)
        return True
    args.corecut = os.path.abspath(args.corecut)
    if args.store == "s3":
        for k in [k for k in os.environ if k.startswith("AWS_")]:
            del os.environ[k]
        import boto3
        # On its own: this process waits for its writers.
        srv = subprocess.Popen(["moto_server", "-p", str(args.port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        os.environ.update(AWS_ENDPOINT_URL=f"http://127.0.0.1:{args.port}", AWS_ACCESS_KEY_ID="k", AWS_SECRET_ACCESS_KEY="s",
                          AWS_DEFAULT_REGION="us-east-1", AWS_REGION="us-east-1", AWS_EC2_METADATA_DISABLED="true",
                          NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
        try:
            for n in range(60):
                try:
                    boto3.client("s3", endpoint_url=remote()).create_bucket(Bucket="live")
                    break
                except Exception:  # noqa: BLE001
                    time.sleep(0.5)
            return all([live(f, args) for f in ([args.only] if args.only else FORMATS)])
        finally:
            srv.terminate()
    return all([live(f, args) for f in ([args.only] if args.only else FORMATS)])


if __name__ == "__main__":
    sys.exit(not main())
