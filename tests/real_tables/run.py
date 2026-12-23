#!/usr/bin/env python3
"""Corecut's numbers against the readers' own, on tables other people made.

Each table is a public Hugging Face dataset at a fixed revision. Corecut scans
it over hf:// and says what a query reads; Lance runs the query on the same
revision and counts, and pyarrow reads the row groups of a batch from Parquet. A release needs every number within its tolerance.

    pip install -r tests/closed_loop/requirements.txt
    python tests/real_tables/run.py --bin target/release/corecut [--only NAME,…]
"""

import argparse
import json
import random
import re
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# A scan's bytes are a sum of columns; rows fetched one by one cost whole
# blocks around them, which only a model gives:
SCAN = 1.25
# what the CLI says next to such a number is "within about 2x".
ROWS = 2.0
# Opening a table on an object store takes up to this whatever is asked (the
# least Lance reads of manifests, footers and index headers) and is no part of
# the numbers. So each table also asks for reads far larger than it.
OPENING = 512 << 10
FEW_REQUESTS = 16

TABLES = {
    # Images, boxes and an embedding with an index; 16 files of 3 fragments.
    "bdd": ("lance-format/BDD100K-enriched", "data/bdd100k.lance", [
        ("SELECT image_id WHERE weather = 'no such weather'", "scan"),
        ("SELECT embedding WHERE timestamp > 99999999999999999", "scan"),
        ("image_id = 'no such image'", "scan"),
        ("SELECT image_id WHERE vector(embedding, 10)", "at_most"),
        ("SELECT image_bytes, scene WHERE take(64)", "rows"),
        ("weather = 'foggy'", "rows"),
        ("SELECT embedding WHERE take(64)", "rows"),
    ]),
    # Robot episodes: images and short vectors, no index at all.
    "pusht": ("galilai-group/lewm-pusht", "pusht_expert_train.lance", [
        ("episode_idx = 500", "scan"),
        ("SELECT action WHERE episode_idx = -5", "scan"),
        ("SELECT action WHERE vector(action, 10)", "scan"),
        ("take(16)", "rows"),
        ("SELECT pixels, action WHERE take(256)", "rows"),
        ("SELECT pixels, action WHERE take(256, 64)", "rows"),
    ]),
    # A million papers: text, embeddings, no scalar index.
    "arxiv": ("davanstrien/arxiv-cs-papers-lance", "data/train.lance", [
        ("SELECT title WHERE id = 'no such paper'", "scan"),
        ("id = 'no such paper'", "scan"),
        ("SELECT id WHERE vector(embedding, 10)", "at_most"),
    ]),
    # Long passages in file format 2.1, with every kind of index.
    "marco": ("lance-format/ms-marco-v2.1-lance", "data/validation.lance", [
        ("SELECT query WHERE selected_passage = 'no such passage'", "scan"),
        ("SELECT selected_passage WHERE take(100)", "rows"),
        ("take(256)", "rows"),
    ]),
    # File format 2.1, with scalar, text and vector indexes.
    "squad": ("lance-format/squad-v2-lance", "data/validation.lance", [
        ("SELECT id WHERE question = 'no such question'", "scan"),
        ("SELECT title WHERE vector(question_emb, 10)", "at_most"),
        ("take(64)", "rows"),
        ("SELECT question_emb WHERE take(64)", "rows"),
        ("take(256, 32)", "rows"),
    ]),
    # Parquet: small images, and long texts, in training batches.
    "cifar": ("uoft-cs/cifar10", "plain_text", [
        ("take(64)", "rows"),
        ("take(64, 32)", "rows"),
        ("SELECT label WHERE take(256)", "rows"),
    ]),
    "imdb": ("stanfordnlp/imdb", "plain_text", [
        ("take(16)", "rows"),
        ("take(256, 64)", "rows"),
    ]),
}


def pinned():
    return json.loads(Path(__file__).with_name("revisions.json").read_text())


def retry(what, f, tries=4):
    for i in range(tries):
        try:
            return f()
        except Exception as e:  # the network, or the Hub's rate limit
            if i == tries - 1:
                raise
            pause = 10 * (i + 1)
            said = re.search(r"(?:wait|retry after|retry-after:?) (\d+)", str(e), re.I)
            if said or "rate limit" in str(e) or "429" in str(e):
                # The Hub counts requests over five minutes.
                pause = min(int(said[1]) if said else 150, 300) + 5
            print(f"   {what}: {str(e)[:160]}: again in {pause} s", flush=True)
            time.sleep(pause)


def measure(uri, text):
    """`count` in a process of its own: a read the network stalls is ended."""
    p = subprocess.run(
        [sys.executable, __file__, "--count", uri, text],
        capture_output=True, text=True, timeout=60,
    )
    if p.returncode:
        raise RuntimeError(p.stderr.strip()[-300:])
    return json.loads(p.stdout.splitlines()[-1])


def positions(n, take):
    """The rows of `n, block`: runs of `block` from random places."""
    want, _, block = take.partition(",")
    want, block = int(want), int(block or 1)
    starts = random.Random(7).sample(range(n // block), want // block)
    return sorted(s * block + i for s in starts for i in range(block))


class Counted:
    """A file that counts what the Parquet reader asks of it."""

    closed = False

    def __init__(self, f):
        self.f, self.bytes, self.reads = f, 0, 0

    def read(self, n=-1):
        b = self.f.read(n)
        self.bytes, self.reads = self.bytes + len(b), self.reads + 1
        return b

    def seek(self, *a):
        return self.f.seek(*a)

    def tell(self):
        return self.f.tell()

    readable = seekable = lambda self: True
    writable = lambda self: False
    flush = lambda self: None

    def close(self):
        self.closed = True


def count_parquet(uri, text):
    """Rows, bytes and requests of a batch's row groups, footers apart."""
    import bisect

    import pyarrow as pa
    import pyarrow.parquet as pq
    from huggingface_hub import HfFileSystem

    columns, rest = None, text
    if text.startswith("SELECT "):
        head, rest = text[len("SELECT "):].split(" WHERE ", 1)
        columns = [c.strip() for c in head.split(",")]
    fs = HfFileSystem()
    groups, starts, at = [], [], 0
    for f in sorted(fs.find(uri.removeprefix("hf://"))):
        if not f.endswith(".parquet"):
            continue
        h = fs.open(f, "rb")
        meta = pq.read_metadata(h)
        for g in range(meta.num_row_groups):
            groups.append((f, meta, g))
            starts.append(at)
            at += meta.row_group(g).num_rows
    ids = positions(at, rest[len("take("):-1])

    def group(i):
        f, meta, g = groups[i]
        c = Counted(fs.open(f, "rb", cache_type="none"))
        file = pq.ParquetFile(pa.PythonFile(c, mode="r"), metadata=meta, pre_buffer=True)
        file.read_row_group(g, columns=columns)
        return c.bytes, c.reads

    with ThreadPoolExecutor(8) as pool:
        got = list(pool.map(group, sorted({bisect.bisect_right(starts, r) - 1 for r in ids})))
    read, reads = sum(b for b, _ in got), sum(n for _, n in got)
    return len(ids), read, reads


def count(uri, text):
    """Rows, bytes and requests Lance itself counts, on a dataset opened for it."""
    import lance

    columns, rest = None, text
    if text.startswith("SELECT "):
        head, rest = text[len("SELECT "):].split(" WHERE ", 1)
        columns = [c.strip() for c in head.split(",")]
    ds = lance.dataset(uri)
    n = ds.count_rows()
    kw = {"columns": columns}
    if rest.startswith("vector("):
        name, k = rest[len("vector("):-1].split(",")
        q = ds.take([n // 3], columns=[name]).column(0)[0].as_py()
        kw["nearest"] = {"column": name, "q": q, "k": int(k)}
    ids = None
    if rest.startswith("take("):
        ids = positions(n, rest[len("take("):-1])
    elif "nearest" not in kw:
        kw["filter"] = rest
    ds = lance.dataset(uri)
    ds.count_rows()
    ds.io_stats_incremental()
    if ids is not None:
        rows = ds.take(ids, columns=columns).num_rows
    else:
        rows = sum(b.num_rows for b in ds.to_batches(**kw))
    s = ds.io_stats_incremental()
    return rows, s.read_bytes, s.read_iops


def off(a, b):
    return max(a, b, 1) / max(min(a, b), 1)


def table(binary, name):
    repo, path, queries = TABLES[name]
    uri = f"hf://datasets/{repo}@{pinned()[name]}/{path}"
    lines, failed = [f"{name} · {uri}"], []
    with tempfile.TemporaryDirectory() as tmp:
        snap = str(Path(tmp) / "t.corecut")

        def run(*args):
            p = subprocess.run([binary, *args], capture_output=True, text=True, timeout=90)
            if p.returncode:
                raise RuntimeError(p.stderr.strip() or p.stdout.strip()[-400:])
            return p.stdout

        retry("scan", lambda: run("scan", uri, "--no-orphans", "-o", snap))
        args = [a for q, _ in queries for a in ("--query", q)]
        views = json.loads(run("inspect", snap, *args, "--show-values", "--json"))["data"]["queries"]
    for (text, kind), view in zip(queries, views):
        r = view["reads"]
        rows, got, iops = retry(text, lambda: measure(uri, text))
        said = r["bytes"]
        # One matching row is counted; the view says what each further one adds.
        said += max(rows - 1, 0) * (r.get("row_bytes") or 0)
        if kind == "at_most":
            ok = got <= said * SCAN + OPENING
        else:
            ok = abs(got - said) <= OPENING
            ok = ok or off(said, got) <= (ROWS if kind == "rows" else SCAN)
        asked = ""
        if r.get("requests"):
            asked = f", {r['requests']} requests (reader: {iops})"
            ok = ok and (
                abs(r["requests"] - iops) <= FEW_REQUESTS or off(r["requests"], iops) <= ROWS
            )
        lines.append(
            f"   {'ok  ' if ok else 'FAIL'} {text}: {said:,} bytes{asked}, "
            f"reader: {got:,} for {rows} rows ({kind})"
        )
        if not ok:
            failed.append(f"{name}: {text}")
    return lines, failed


def main():
    if sys.argv[1:2] == ["--count"]:
        uri = sys.argv[2]
        print(json.dumps((count if ".lance" in uri else count_parquet)(uri, sys.argv[3])))
        return
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--only", default=",".join(TABLES))
    a = ap.parse_args()
    names = a.only.split(",")
    failed = []
    with ThreadPoolExecutor(4) as pool:
        for lines, bad in pool.map(lambda n: table(str(Path(a.bin).resolve()), n), names):
            print("\n".join(lines), flush=True)
            failed += bad
    if failed:
        sys.exit("off: " + "; ".join(failed))
    print("every number holds")


if __name__ == "__main__":
    main()
