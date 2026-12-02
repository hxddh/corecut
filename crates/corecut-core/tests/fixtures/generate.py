#!/usr/bin/env python3
"""Generate the external ground-truth fixtures (spec §10.1).

The datasets are written by the upstream libraries themselves (pylance,
pyiceberg) and the expected facts are read back through *their* APIs, so the
Rust parsers are checked against an independent implementation.

    python -m venv .venv && .venv/bin/pip install pylance pyiceberg[sql-sqlite,pyarrow]
    .venv/bin/python crates/corecut-core/tests/fixtures/generate.py

CI does not run this script; it only reads the committed output.
"""

import json
import os
import shutil
import sys
import tempfile

import lance
import pyarrow as pa
import pyiceberg
from pyiceberg.catalog.sql import SqlCatalog

HERE = os.path.dirname(os.path.abspath(__file__))
MAX_FILE = 256 * 1024


def table(n, start=0):
    return pa.table(
        {
            "id": pa.array(range(start, start + n), pa.int64()),
            "name": pa.array([f"name-{i:04d}" for i in range(start, start + n)]),
            "score": pa.array([float(i) * 0.5 for i in range(start, start + n)]),
        }
    )


def lance_fixture(version):
    out = os.path.join(HERE, f"lance_v{version.replace('.', '_')}")
    shutil.rmtree(out, ignore_errors=True)
    # 1-2: two fragments; 3: side file via add_columns; 4: metadata-only drop;
    # 5: deletion file; 6: BTree index over fragments 0-1; 7: unindexed append.
    lance.write_dataset(table(40), out, data_storage_version=version)
    ds = lance.write_dataset(table(40, 40), out, mode="append")
    ds.add_columns({"double_id": "id * 2"})
    ds = lance.dataset(out)
    ds.drop_columns(["name"])
    ds = lance.dataset(out)
    ds.delete("id < 3")
    ds = lance.dataset(out)
    ds.create_scalar_index("id", "BTREE")
    ds = lance.dataset(out)
    extra = table(20, 80).drop(["name"])
    extra = extra.append_column("double_id", pa.array([i * 2 for i in range(80, 100)], pa.int64()))
    ds = lance.write_dataset(extra, out, mode="append")
    ds = lance.dataset(out)

    frags = []
    for f in ds.get_fragments():
        md = f.metadata
        frags.append(
            {
                "id": md.id,
                "physical_rows": md.physical_rows,
                "num_deletions": md.num_deletions,
                "files": [
                    {
                        "path": "data/" + df.path,
                        "fields": list(df.fields),
                        "column_indices": list(df.column_indices),
                        "file_size_bytes": df.file_size_bytes,
                        "file_metadata_size_bytes": df.file_metadata_size_bytes,
                        "major": df.file_major_version,
                        "minor": df.file_minor_version,
                    }
                    for df in md.files
                ],
            }
        )
    indices = [
        {
            "name": i["name"],
            "uuid": i["uuid"],
            "type": i["type"],
            "fragment_ids": sorted(int(x) for x in i["fragment_ids"]),
        }
        for i in ds.list_indices()
    ]
    manifests = [n for n in os.listdir(os.path.join(out, "_versions")) if n.endswith(".manifest")]
    truth = {
        "generator": {"pylance": lance.__version__, "pyarrow": pa.__version__},
        "version": ds.version,
        "data_storage_version": ds.data_storage_version,
        "schema_field_ids": sorted(f.id() for f in ds.lance_schema.fields()),
        "fragments": frags,
        "indices": indices,
        "manifests": len(manifests),
        "count_rows": ds.count_rows(),
    }
    return out, truth


def iceberg_fixture():
    out = os.path.join(HERE, "iceberg_v2")
    shutil.rmtree(out, ignore_errors=True)
    with tempfile.TemporaryDirectory() as tmp:
        warehouse = os.path.join(tmp, "warehouse")
        os.makedirs(warehouse)
        cat = SqlCatalog(
            "fixture",
            uri=f"sqlite:///{tmp}/catalog.db",
            warehouse=f"file://{warehouse}",
        )
        cat.create_namespace("db")
        t = cat.create_table("db.events", schema=table(1).schema, properties={"format-version": "2"})
        t.append(table(30))
        t.append(table(30, 30))
        t.delete("id < 10")  # copy-on-write: the first file becomes historical
        t = cat.load_table("db.events")
        md = t.metadata
        live = t.inspect.files().to_pylist()
        everything = t.inspect.all_files().to_pylist()
        loc = md.location
        rel = lambda p: p[len(loc) + 1 :]
        truth = {
            "generator": {"pyiceberg": pyiceberg.__version__, "pyarrow": pa.__version__},
            "original_location": loc,
            "format_version": md.format_version,
            "current_snapshot_id": md.current_snapshot_id,
            "snapshot_ids": [s.snapshot_id for s in md.snapshots],
            "metadata_file": rel(t.metadata_location),
            "live_data_files": sorted(
                [
                    {"rel": rel(f["file_path"]), "record_count": f["record_count"], "file_size_in_bytes": f["file_size_in_bytes"]}
                    for f in live
                    if f["content"] == 0
                ],
                key=lambda x: x["rel"],
            ),
            "all_data_files": sorted({rel(f["file_path"]) for f in everything if f["content"] == 0}),
            "field_ids": {f.name: f.field_id for f in md.schema().fields},
        }
        shutil.copytree(loc.removeprefix("file://"), out)
    return out, truth


def check_sizes(root):
    for dirpath, _, files in os.walk(root):
        for f in files:
            p = os.path.join(dirpath, f)
            if os.path.getsize(p) > MAX_FILE:
                sys.exit(f"fixture file too large: {p}")


def main():
    for out, truth in [lance_fixture("2.0"), lance_fixture("2.1"), iceberg_fixture()]:
        check_sizes(out)
        with open(out + ".truth.json", "w") as fh:
            json.dump(truth, fh, indent=2, sort_keys=True)
            fh.write("\n")
        print("wrote", os.path.relpath(out, HERE))


if __name__ == "__main__":
    main()
