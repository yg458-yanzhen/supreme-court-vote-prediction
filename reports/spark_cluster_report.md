---
title: "Supreme Court Vote Prediction: Spark Progress Report"
subtitle: "DSAN 6000 · Final Project 3: Spark Progress Report · November 29, 2026 · Sharanya Atluri, Yanzhen Gao, Ishika Gobin, Sebastian Villalobos"
format:
  typst:
    papersize: us-letter
    margin: {x: 0.55in, y: 0.38in}
    fontsize: 8.3pt
    columns: 1
---

**Question and data.** Once a case's facts are known, how much does oral-argument behavior improve predictions of each justice's vote? We have 60,194 labeled justice votes (1955–2023) and 1.78M transcribed turns (ConvoKit to 2019, Oyez for 2020–23), joined to the Supreme Court Database. The full corpus is 8.4 GB unzipped, and each Spark job reads 1.3–4 GB from S3.

**Cluster and storage.** We ran a **Spark 4.3 standalone cluster on EC2**: 1 master/driver plus **3 worker instances** (all t3.large), giving **6 executor cores and 19.9 GiB**, with one 5 GB executor per worker. The data lives in a private S3 bucket (`raw/` 956 MiB, `processed/`, `code/`, `logs/`), read through `s3a` with the lab's instance role, so no keys are stored anywhere. Every step runs through `spark-submit` with the same settings. The times below come from the Spark event logs, and there were **zero failed tasks**.

| Spark job | Output | Wall time | Tasks | Read | Shuffle |
|-----------|--------------------------------------------|---------|-----|------|------|
| `check_raw` | 20/20 checks on raw files and encodings passed | 70 s | 75 | 2.0 GB | – |
| `labels` | Votes from SCDB; 58,112/58,112 agree with ConvoKit | 132 s | 435 | 4.0 GB | 7 MB |
| `vote_table` | One row per justice per case, silent justices kept | 107 s | 370 | 3.9 GB | 12 MB |
| `utterances` | 1.78M cleaned turns (order, cut-offs, talk time) | 124 s | 69 | 2.0 GB | 365 MB |
| `modeling_table` | 88 features: case facts, justice history, argument behavior | 247 s | 2,339 | 1.3 GB | 760 MB |

**Preliminary results (Spark MLlib).** The training job (`train_models`, 8 min) has so far run in local Spark on the same feature table the cluster built; it moves to the cluster next. We train on 1980–2009 and test once on 2010–2023 (7,725 votes, 879 cases). Settings are tuned on 2000–2009, and all fitting happens inside the MLlib Pipeline, so no test year is used.

| Model (logistic regression) | Features | Accuracy | AUC |
|----------------------------------------------|------|------|------|
| Baseline: always predict petitioner | – | 61.9% | 0.500 |
| Baseline: "votes against the side questioned more" | – | 59.2% | 0.627 |
| **Case model**: case facts + justice history (earlier terms only) | 29 | 63.8% | 0.645 |
| **Argument model**: oral-argument behavior | 45 | 66.6% | 0.700 |
| **Combined model**: both | 66 | **68.1%** | **0.724** |

Adding argument behavior to the case model (**combined − case**) gains **+4.3 accuracy points (95% CI +2.7 to +5.7)** and **+0.079 AUC (+0.061 to +0.097)**, bootstrapped by resampling whole cases. **It holds without the fields SCDB codes from the opinion** (issue area, law type): combined 68.6% vs case 64.0%, a gain of +4.6 points (+3.1 to +6.1) and +0.079 AUC. Gradient-boosted trees did slightly worse than logistic regression on every set (combined: 67.0% / 0.708).

- **The strongest signals are where talk goes.** Single-feature AUCs: the share of a justice's words aimed at the petitioner (0.341), cut-offs of each side's lawyer (0.362), and lawyer airtime (0.615). Justices spend 59% of their turns on the side they will vote against. Counting questions alone loses to "always petitioner".

**What we learned on the cluster.** (1) **The S3 small-files problem.** Our first run spent 30+ minutes *committing* about 13,500 tiny Parquet files, because S3 "renames" each file by copying it, one at a time. Writing one file per term and using 24 shuffle partitions cut `vote_table` from more than 34 min to **107 s**, and `labels` from 388 s to 132 s. (2) **Spark 4's ANSI mode** turned empty SCDB cells into cast errors, so we pinned `spark.sql.ansi.enabled=false`. All 11 tests pass on Spark 3.5 and 4.3. (3) **The cluster outputs match a laptop run exactly** (62,338 × 88 table, identical AUCs).

**Next.** Run `train_models` on the cluster, then split the gain by close (5–4) cases, by justice and for the 2020–21 phone era, using the saved test predictions, and add the held-out embedding tone score as a feature.

{{< pagebreak >}}

**The cluster at work.** Both screenshots were taken during the `labels` job.

![Spark master UI: 3 workers alive, all 6 cores and 15 of 19.9 GiB in use, running the `scotus-labels` job.](cluster/screenshots/report-master-ui.jpg){width=88%}

![Executors page for the same job: the driver on the master plus one executor on each of the 3 worker instances (2 cores each).](cluster/screenshots/report-executors.jpg){width=78%}
