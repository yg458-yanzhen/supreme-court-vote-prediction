# Supreme Court Vote Prediction

DSAN 6000 final project by Sharanya Atluri, Yanzhen Gao, Ishika Gobin, and Sebastian Villalobos.

## Research question

Once case background is known, how much does oral argument behavior improve predictions of each justice's vote?

We plan to link ConvoKit Supreme Court oral arguments with the Supreme Court Database (SCDB). The final modeling unit is one justice's vote in one case.

## Start the EDA

Use Python 3.11 (the Spark pipeline needs it; PySpark 3.5 does not support 3.12+ reliably). In a terminal inside this repository, run:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
jupyter lab
```

In VS Code, install the Microsoft Python and Jupyter extensions. Open `notebooks/01_eda.ipynb`, click **Select Kernel**, and select the repository's `.venv` Python interpreter. Run cells from the top.

The default dataset is `supreme-corpus`, downloaded directly through ConvoKit into the ignored local `data/` directory. This lets the team start EDA without AWS credentials. Inspect observed year coverage and record it in the report. Loading the full corpus and pandas tables needs sufficient RAM. If memory is insufficient, process yearly releases separately and combine aggregates. `supreme-2019` can be used as a temporary smoke test.

## Contents

- `notebooks/01_eda.ipynb` downloads the full corpus, checks quality, counts unique justice–case votes, and generates figures.
- `notebooks/02_scdb_eda.ipynb` checks SCDB quality, inventories the extension, and measures case matching.
- `notebooks/04_walkthrough.ipynb` is the main EDA, run in Polars on the pipeline's Parquet tables for 1955–2023. It covers the data by term, what's in `utterances`, who talks, nine argument metrics checked against the votes, what justices say to each side, data traps, and interruptions. Run the four pipeline steps below first.
- `reports/eda_report.md` contains the EDA progress report.
- `reports/eda_report.pdf` is the one-page version for review and submission.
- `reports/figures/` receives figures produced by the notebook.

## Interpretation

The default notebook targets all records in the full corpus. Verify observed year coverage and distinguish observed counts from documentation estimates. Saved notebook outputs and figures contain the current EDA results. The original download was verified to cover case-ID years 1955-2019. The separate extension adds terms 2020-2023.

Question marks are a proxy for questions. Speaker changes alone do not establish interruptions. Justice questions must be linked to lawyer sides through validated transcript context. Vote labels are counted once per justice and case, with conflicting, missing, and ambiguous labels reported separately. When modeling, keep all votes and argument sessions from one case in the same split and remove fields available only after the decision.

## Spark pipeline

Needs Java 11 or 17 and Python 3.11 (PySpark 3.5 does not support 3.13). Put the data in `data/` using the layout in "Data locations" below. Use the official SCDB 2024 Release 01 CSVs, which are UTF-8 (pass `--scdb-encoding cp1252` only for a re-encoded copy). Then run:

**Setting up S3 and the cluster: follow [DATA_SETUP.md](DATA_SETUP.md).**

```bash
python -m pipeline.check_raw
```

```bash
python -m pipeline.labels
```

```bash
python -m pipeline.vote_table
```

```bash
python -m pipeline.utterances
```

```bash
python -m pipeline.modeling_table
```

```bash
python -m pytest tests -q
```

- `pipeline/check_raw.py` checks every raw input against the known file sizes, row counts and encoding before anything else runs. The target is 20/20 checks passed.
- `pipeline/labels.py` builds vote labels from SCDB for every term (`partyWinning` + `majority`). It writes `data/processed/case_map` and `data/processed/vote_labels`, then checks the labels against ConvoKit's `votes_side`. Do not use the extension's `votes_side`: it marks every respondent win as -1.
- `pipeline/vote_table.py` builds `data/processed/justice_case`. That table has one row per justice per case and starts from the votes. Argument features are attached afterward, so justices who never spoke stay in with zeros and `is_silent = true`.
- `pipeline/utterances.py` saves every utterance from both sources as one clean table (`data/processed/utterances`, partitioned by term). Each row has its order in the session (`section` = one lawyer's time at the podium, `turn`), word and question-mark counts, `--` cut-off markers, and talk time with broken timestamp segments dropped.
- `pipeline/modeling_table.py` builds every feature and the **modeling table** (`data/processed/modeling_table`, one row per justice per case, partitioned by term). It also writes the intermediate tables it joins:
  - `case_features`: pre-decision SCDB facts and argument-format flags
  - `justice_history`, `justice_issue_history`, `justice_lc_history`, `court_history`: built from earlier terms only
  - `prior_outcome_rates_*`: petitioner win rates in earlier terms by lower court, party type, cert reason and issue area
  - `argument_features` and `case_argument_features`: the EDA's argument metrics, ported to Spark
- `pipeline/feature_catalog.py` lists every modeling-table column: its group, its meaning, whether it's coded from the opinion, and whether it carries over to later terms.
  - **Groups:** A = case facts and justice history; B = argument behavior; context = format and data quality.
  - **Ready-made column lists for models A, B and C:** `MODEL_A_COLUMNS`, `MODEL_B_COLUMNS`, `MODEL_C_COLUMNS`.
  - **Guard:** the build fails if a post-decision SCDB field or an unlisted column appears.
- `pipeline/justice_map.csv` maps SCDB justice codes to ConvoKit speaker IDs.
- All the pipeline scripts take `--data-root` and `--out-root`, which can be `s3://` prefixes on EMR. To run on a cluster, ship the code as a zip with `spark-submit --py-files pipeline.zip` (see DATA_SETUP.md §6–7).
- The speaking table in `notebooks/01_eda.ipynb` is EDA only and is replaced by `justice_case`.

## Sources

- Dataset documentation: https://convokit.cornell.edu/documentation/supreme.html
- Course project: https://jjacobs.me/dsan6000/final-project/

The current starter runs local EDA with pandas. The planned distributed Spark pipeline will be developed for the cluster milestone.

## Data locations and reproducing the SCDB analysis

**Project bucket:** `s3://dsan6000-supreme-court-sv642`. It's private, with public access blocked and default encryption on. It was filled from the public sources and passes `check_raw` 20/20.

- `raw/`: the layout the pipeline expects (DATA_SETUP.md §1):
  - `raw/scdb/`: official SCDB 2024_01 CSVs, UTF-8
  - `raw/supreme-corpus/`: ConvoKit, 1955–2019
  - `raw/supplemental/supreme-2020…2023/`: the Oyez extension
  - `raw/supplemental/case-metadata/cases.jsonl`
- `processed/`: every pipeline output, including `modeling_table`, written by the cluster run on 2026-11-25.
- `code/`: the zipped pipeline (`pipeline.zip`), the step scripts, and `run_step.sh` (the spark-submit wrapper used on the class cluster).
- `logs/`: console logs and Spark event logs from the cluster runs.

The cluster setup, job timings and screenshots for the Spark Cluster Usage Report are in `reports/cluster/setup_report.md`.

**Teammate access:** each teammate's lab role still has to be added to the bucket policy (DATA_SETUP.md §0b). The earlier bucket `dsan6000-supreme-court-yg458` wasn't readable from other members' AWS accounts.

To run `02_scdb_eda.ipynb`, first download the two CSV files into `data/scdb/`, the contents of the S3 `supplemental/` prefix into `data/supplemental/`, and the original `conversations.json` into `data/supreme-corpus/`. The local SCDB files checked for this analysis are UTF-8. Select the `.venv` kernel and run the notebook from the top.

The optional S3 cells at the end of `01_eda.ipynb` prompt for temporary credentials using hidden input. They are unnecessary for the main local corpus analysis. Do not put credentials into code or saved outputs. Restarting the kernel clears the in-memory session.

The report uses original-release speaking statistics from `01_eda.ipynb` and SCDB quality and linkage results from `02_scdb_eda.ipynb`. Detailed utterance feature integration for 2020-2023 remains pending.
