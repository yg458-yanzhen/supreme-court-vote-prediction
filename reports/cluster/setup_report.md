# Spark Cluster Usage: what we ran, where, and how long it took

Run on 2026-11-25 (UTC). This is the source material for the Spark Cluster Usage Report. Everything below comes from the console logs in `logs/`, the Spark event logs in S3, and the screenshots in `screenshots/`.

## The cluster

A Spark **standalone** cluster on EC2, built the same way as Homework 7: one master on our main instance plus three worker instances.

| Role | Instance | Type | vCPUs | Memory |
|---|---|---|---|---|
| Master + driver | `sv642-dsan6k-dev` (172.31.37.218) | t3.large | 2 | 8 GB |
| Worker 1 | `spark-worker1` (172.31.46.47) | t3.large | 2 | 8 GB (6.6 GB to Spark) |
| Worker 2 | `spark-worker2` (172.31.36.50) | t3.large | 2 | 8 GB (6.6 GB to Spark) |
| Worker 3 | `spark-worker3` (172.31.35.27) | t3.large | 2 | 8 GB (6.6 GB to Spark) |

- **Totals:** 3 workers, **6 executor cores**, 19.9 GiB of executor memory. All four instances are in us-east-1a.
- **Software:** Spark 4.3.0 (Scala 2.13), Java 21, Python 3.14.4, PySpark 4.3.0.
- **Executors:** one per worker, with 2 cores and 5 GB each. The driver has 4 GB.
- **S3 access:** through `s3a://` with `org.apache.hadoop:hadoop-aws:3.5.0`, using the lab's instance role. No keys are stored anywhere.
- **How each step ran:** `run_step.sh` (in this folder and at `s3://dsan6000-supreme-court-sv642/code/run_step.sh`) launches it with the same `spark-submit` settings, writes its console log, and records the Spark event log.

## The data in S3

The bucket is `s3://dsan6000-supreme-court-sv642`. It's private: public access is blocked and the default encryption is on.

| Prefix | What | Size |
|---|---|---|
| `raw/` | Official SCDB 2024_01 CSVs (UTF-8), the ConvoKit corpus (1955–2019), the Oyez extension (2020–23), and ConvoKit's `cases.jsonl` | 26 files, 956 MiB |
| `code/` | `pipeline.zip`, the step scripts, and `run_step.sh` | |
| `processed/` | 17 output tables (below) | |
| `logs/` | Full console logs and the Spark event logs (use them to rebuild the Spark UI) | |

The raw files were downloaded on the master instance straight from their public sources and uploaded in **37 seconds**. That's much faster than uploading from a laptop.

## The jobs

| Step (`run_step.sh <step>`) | Wall time | Tasks | Failed | Executor time | Read | Shuffle written | Writes |
|---|---|---|---|---|---|---|---|
| `check_raw` | 70 s | 75 | 0 | 1.6 min | 2.0 GB | – | (checks only: **20/20 passed**) |
| `labels` | 132 s | 435 | 0 | 4.8 min | 4.0 GB | 7 MB | `case_map`, `vote_labels` |
| `vote_table` | 107 s | 370 | 0 | 4.5 min | 3.9 GB | 12 MB | `justice_case` |
| `utterances` | 124 s | 69 | 0 | 6.5 min | 2.0 GB | 365 MB | `utterances` (1,775,715 rows, 254 MiB) |
| `modeling_table` | 247 s | 2,339 | 0 | 9.2 min | 1.3 GB | 760 MB | `modeling_table` + 15 feature tables |
| **Total (final run)** | **≈ 11 min** | 3,288 | 0 | 26.6 min | | | |

"Wall time" is from the Spark event logs. The console logs include the extra startup time on top of that. "Executor time" is the summed task run time across the 6 cores.

## What went wrong first, and the fix (S3 "small files" problem)

On the first attempt, `labels` took 388 s, and `vote_table` was **stopped by us after 2,055 s**. Its computation had finished in about 6 minutes; the remaining ~28 minutes were spent **committing** the output to S3.

- **Cause:** both tables are partitioned by term (69 terms), and every one of Spark's 200 shuffle partitions wrote its own file into every term folder. That's up to 200 × 69 ≈ 13,800 tiny Parquet files: `justice_case` had 5,769 committed and 7,722 still pending when we checked. S3 has no real rename, so committing each file is a copy, done one at a time at about 5 files per second.
- **Fix:**
  - Repartition by term before each partitioned write, so there's **one file per term**.
  - Write each small table as a single file.
  - Lower `spark.sql.shuffle.partitions` to 24, which fits 6 cores and data this size.

  See `write_by_term` and `write_small` in `pipeline/common.py`.
- **Result:**

| Step | Before | After |
|---|---|---|
| `labels` | 388 s | **132 s** |
| `vote_table` | >2,055 s, stopped | **107 s** |
| `justice_case` | ~13,500 files | **69 files** (one per term) |
| `vote_labels` | 640 files | **69 files** |

Both runs' logs are in `logs/` and `logs/first-attempt/`.

**One Spark 4 compatibility fix.** Spark 4 turns on ANSI SQL mode by default, which makes casting an empty SCDB cell (`''`) to a number an error instead of null. We pinned `spark.sql.ansi.enabled=false` in `pipeline/common.py`, so Spark 3.5 (laptops) and 4.3 (the cluster) behave the same. All 7 tests pass on both.

## The cluster results match the laptop run exactly

| Check | Cluster | Laptop (local Spark 3.5) |
|---|---|---|
| Raw-data checks | 20/20 | 20/20 |
| Cases matched to SCDB (explicit + term/docket, unmatched) | 6,721 + 238, 11 | 6,721 + 238, 11 |
| Valid votes | 60,194 | 60,194 |
| SCDB labels vs ConvoKit, 1955–2019 | 58,112 / 58,112 agree | 58,112 / 58,112 agree |
| Modeling table | 62,338 rows × 88 columns | 62,338 × 88 |
| Single-feature AUC: word share to petitioner / lawyer airtime / ideology vs lower court | 0.341 / 0.615 / 0.647 | 0.341 / 0.615 / 0.647 |

## Screenshots (`screenshots/`)

- `master-ui-after-check-raw.jpg`: the master UI with **3 alive workers, 6 cores, 19.9 GiB**, and `scotus-check-raw` finished.
- `master-ui-labels-running.jpg`: `scotus-labels` running on all 6 cores (5 GiB per worker in use).
- `executors-summary-labels.jpg` and `executors-list-labels.jpg`: the job's Executors tab, showing the driver plus **3 executors** (172.31.35.27, .36.50, .46.47) with 2 cores each.

## Rerun it

From the master instance, with the workers attached (`start-worker.sh spark://<master private ip>:7077` on each):

```bash
for step in check_raw labels vote_table utterances modeling_table; do ~/scotus/run_step.sh $step || break; done
```

The full run takes about 11 minutes, and the outputs overwrite `processed/`.
