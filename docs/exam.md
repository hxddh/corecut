# The exam

The hard cases `check` and `rescue` are put through before every release, how to
run them yourself, and where Corecut loses. All run on one machine with local
tables or a local S3; **nothing here was tried on a real cloud account**.

| What | How | Passes when |
|---|---|---|
| Checked while written to | `live.py`: writers append, rewrite, clean up and are killed at random moments, on disk and with `--store s3` | not one check says broken; then one file goes, and it is missed |
| Broken or only odd | `exam.py`: 48 Delta, Iceberg and Lance tables, 12 of them broken, others with stray files or old files gone | each judged right, and the lost rows counted right |
| A million files | `exam.py --million`: a Delta table, one file gone | found, in under 120 s and 1500 MiB |
| Lost Lance deletion files | `rescue.py --only lance`: random deletes, updates, merges and new columns, and a delete that never was committed | the same rows are deleted again, or none |
| Every kind of loss | `rescue.py`, `undelete.py`, `warehouse.py` | the rows read back are the right ones, or it refused |

## Sit it yourself

Any tool, or an AI, can sit the same exam:

```sh
pip install -r tests/closed_loop/requirements.txt
python tests/closed_loop/exam.py --make lake --seed 7      # tables in lake/tables, the key in lake/key.json
python tests/closed_loop/exam.py --mark lake answer.json   # {"t01": {"broken": true, "lost_rows": 120}, …}
```

## Results, 31 December 2026

**Checked while written to**, calls of a whole table broken:

| | 13.2 | 13.3 |
|---|---|---|
| Iceberg, disk | 17 of 475 | 0 of 1876 |
| Lance, disk | 0 of 808 | 0 of 2563 |
| Delta, disk | 1 of 1819 (an error) | 0 of 1150 |
| Lance, local S3 | not run | 0 of 425 |
| Iceberg, local S3 | not run | 0 of 188 |

The first version of 13.3 still called Lance broken once in 2616 checks, at
about 200 commits a second; this gate found it before the release. On a Lance
dataset with more than ten thousand versions not cleaned up, and a hundred
commits a second, a single check can take over a minute.

**Lost Lance deletion files**, 240 random tables: 76 got the same rows deleted
again, 74 were refused by the script, 53 had no usable condition on record, 37
had no deletion left to lose. None deleted a wrong row.

## Where it is no better

General AI models were given such tables, with Python and the usual libraries
but no word of Corecut. One run each, on small local tables, so take it as a
sign and no more:

- **Which of 48 tables are broken?** Two models, a large and a small one, got
  all 48 right, and so did Corecut. They took 2 and 6 minutes, Corecut seconds.
- **Repairing one broken table** (4 tables, 8 tries): 7 were right. The small
  model once brought deleted rows back and called the result highly certain.
- **A lost Delta commit without checksums:** both the right and the wrong
  repair above were of this table. Corecut 13.2 only refused; 13.3 still
  refuses, and lists what the larger model found, as a clue.
- **A lost Lance deletion file:** both models found the condition in the
  transaction file. Corecut 13.2 did not look there; 13.3 does.
- **Data files deleted by a clean-up during writes** (Lance's
  `delete_unverified`): a few lines of Lance keep exactly the rows `rescue`
  does.

What is left for Corecut is that it is quick, gives the same answer every time,
and refuses where it cannot prove.
