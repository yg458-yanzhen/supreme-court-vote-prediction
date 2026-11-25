# Data Setup: S3 + Spark

Goal: get our S3 bucket into the exact shape the pipeline expects, prove it's right with one check command, then run the pipeline on the cluster. When this is done, the EDA can start from the cleaned tables in `processed/`.

Every expected number below was measured on the official sources on 2026-11-23. If yours differ, something is wrong with the file, not with this guide.

---

## 0. Before you start

- **AWS CLI** installed (`aws --version`), and your AWS Academy session credentials loaded in the terminal (`~/.aws/credentials` or environment variables). **Never paste keys into notebooks or code.**
- See which account you're in:
  ```bash
  aws sts get-caller-identity
  ```
- **Set the bucket name once.** Every command below uses `$BUCKET`, so switching buckets means changing only this line:
  ```bash
  export BUCKET=dsan6000-supreme-court-yg458
  ```

## 0a. Can you read the team bucket?

The bucket `dsan6000-supreme-court-yg458` belongs to Yanzhen's AWS account. Test it:
```bash
aws s3 ls s3://$BUCKET/raw/
```
- **It lists folders** → go to section 1.
- **`AccessDenied` or `NoSuchBucket`** → use the fallback in 0b. Don't wait on it: every raw file comes from a public source, so a new bucket can be rebuilt from scratch in about an hour.

## 0b. Fallback: create a new team bucket and give every teammate access

1. **Pick a name.** It must be globally unique and lowercase, e.g. your NetID, and then point `$BUCKET` at it:
   ```bash
   export BUCKET=dsan6000-supreme-court-YOURNETID
   aws s3 mb s3://$BUCKET --region us-east-1
   ```
   Leave **Block Public Access ON** (the default). "Everyone" means **our four accounts**, not the internet. Never make the bucket public.
2. **Collect each teammate's role ARN.** Each person runs `aws sts get-caller-identity` in their own AWS Academy session and sends you the `Arn`. If it looks like `arn:aws:sts::123456789012:assumed-role/voclabs/user123`, the role ARN to use is `arn:aws:iam::123456789012:role/voclabs`. Also add the role the cluster machines run as in any account that will start a cluster (e.g. `arn:aws:iam::ACCOUNT_ID:role/LabRole` or `EMR_EC2_DefaultRole`).
3. **Write the policy** to a file named `team-bucket-policy.json`. Put **every teammate's ARN and every cluster role** in both `Principal` lists, and replace `BUCKET_NAME`:
    ```json
    {
      "Version": "2012-10-17",
      "Statement": [
        {
          "Sid": "TeamReadAll",
          "Effect": "Allow",
          "Principal": {"AWS": [
            "arn:aws:iam::TEAMMATE1_ACCOUNT_ID:role/voclabs",
            "arn:aws:iam::TEAMMATE2_ACCOUNT_ID:role/voclabs",
            "arn:aws:iam::TEAMMATE3_ACCOUNT_ID:role/voclabs",
            "arn:aws:iam::CLUSTER_ACCOUNT_ID:role/LabRole"
          ]},
          "Action": ["s3:GetObject", "s3:ListBucket"],
          "Resource": ["arn:aws:s3:::BUCKET_NAME",
                       "arn:aws:s3:::BUCKET_NAME/*"]
        },
        {
          "Sid": "TeamWriteProcessedAndCode",
          "Effect": "Allow",
          "Principal": {"AWS": [
            "arn:aws:iam::TEAMMATE1_ACCOUNT_ID:role/voclabs",
            "arn:aws:iam::TEAMMATE2_ACCOUNT_ID:role/voclabs",
            "arn:aws:iam::TEAMMATE3_ACCOUNT_ID:role/voclabs",
            "arn:aws:iam::CLUSTER_ACCOUNT_ID:role/LabRole"
          ]},
          "Action": ["s3:PutObject", "s3:DeleteObject"],
          "Resource": ["arn:aws:s3:::BUCKET_NAME/processed/*",
                       "arn:aws:s3:::BUCKET_NAME/code/*"]
        }
      ]
    }
    ```
   Teammates can read everything and write only to `processed/` and `code/`, so nobody can overwrite the raw data by accident. Your own account doesn't need to be listed; as the owner you already have full access.
4. **Apply it:**
   ```bash
   aws s3api put-bucket-policy --bucket $BUCKET --policy file://team-bucket-policy.json
   ```
   `MalformedPolicy: Invalid principal` means one ARN is mistyped or that role doesn't exist in that account. Fix it and re-run.
5. **Each teammate tests** `aws s3 ls s3://$BUCKET/` from their own session.
6. **Fill the bucket** with sections 3, 4 and 5. In section 3, skip the "move the old copies aside" line, because the new bucket has nothing to move. Then run section 6. **20/20** means the new bucket is complete and correct.
7. **Tell the team the new name** and update the "Data locations" section of the README in a PR.

**If access between accounts is blocked anyway** (AWS Academy sometimes restricts it): each person who needs the data builds their own copy with steps 1, 6 and 7 (the same public sources), and `check_raw` showing 20/20 proves every copy is identical. One person runs the cluster jobs, and results are shared through the repo (figures and stats files are small). **Never share AWS keys or sign in to each other's accounts.**

**Quicker alternative, if Yanzhen is around:** Yanzhen applies the same policy (steps 2–4) to `dsan6000-supreme-court-yg458`, and nothing needs rebuilding.

---

## 1. What the bucket should look like

```
s3://$BUCKET/
├── raw/                                         <- pass this as --data-root
│   ├── scdb/
│   │   ├── SCDB_2024_01_caseCentered_Docket.csv      3,481,663 bytes, UTF-8, 10,783 rows
│   │   └── SCDB_2024_01_justiceCentered_Docket.csv  33,941,828 bytes, UTF-8, 96,577 rows
│   ├── supreme-corpus/
│   │   └── utterances.jsonl                     1,700,789 lines  (UNZIPPED, 1955-2019)
│   └── supplemental/
│       ├── case-metadata/cases.jsonl           13,337,468 bytes, 7,748 lines
│       ├── supreme-2020/utterances.jsonl        9,098,466 bytes, 13,602 lines
│       ├── supreme-2021/utterances.jsonl       11,617,172 bytes, 18,041 lines
│       ├── supreme-2022/utterances.jsonl       12,554,114 bytes, 20,427 lines
│       └── supreme-2023/utterances.jsonl       13,678,410 bytes, 22,856 lines
├── processed/                                   <- pass this as --out-root (pipeline writes here)
└── code/                                        <- pipeline.zip + entry scripts for spark-submit
```

Other files in those folders (`conversations.json`, `speakers.json`, manifests) can stay. The pipeline ignores them.

---

## 2. Look at what's there now

```bash
aws s3 ls s3://$BUCKET/raw/ --recursive --human-readable --summarize
```

Compare against section 1 and note what's missing or different. Likely problems:

| Likely problem | Why we think so | Fix |
|---|---|---|
| SCDB files are **cp1252**, not the official UTF-8 | `notebooks/01_eda.ipynb` reads the S3 copy as cp1252 without errors, and the official files crash when read that way | Step 3 |
| `supreme-corpus/` holds the **zip**, not `utterances.jsonl` | The README only says "the original release" | Step 4 |
| `cases.jsonl` missing or in a different folder | Notebook 02 used a local copy at `supplemental/case-metadata/` | Step 5 |

---

## 3. Replace SCDB with the official UTF-8 files

1. Download from <https://scdb.la.psu.edu/data/2024-release-01/> the two CSV downloads named **`SCDB_2024_01_caseCentered_Docket.csv`** (about 0.76 MB zipped) and **`SCDB_2024_01_justiceCentered_Docket.csv`** (about 1.9 MB zipped). Use the *Docket* versions, not *Citation*, *Vote*, or *LegalProvision*. Unzip both.
2. Confirm they're UTF-8. This prints `OK` twice:
   ```bash
   for f in SCDB_2024_01_*_Docket.csv; do python3 -c "open('$f', encoding='utf-8').read(); print('OK', '$f')"; done
   ```
3. Move the old copies aside (don't delete them), then upload:
   ```bash
   aws s3 mv s3://$BUCKET/raw/scdb/ s3://$BUCKET/raw/scdb_old_cp1252/ --recursive
   aws s3 cp SCDB_2024_01_caseCentered_Docket.csv   s3://$BUCKET/raw/scdb/
   aws s3 cp SCDB_2024_01_justiceCentered_Docket.csv s3://$BUCKET/raw/scdb/
   ```

## 4. Original corpus (1955-2019): upload `utterances.jsonl` unzipped

Skip this step if `raw/supreme-corpus/utterances.jsonl` already exists with 1,700,789 lines.

The download is 1.26 GB zipped and several GB unzipped, so **do it from the cluster's main node (or any EC2 machine), not over home Wi-Fi**:
```bash
curl -L -o supreme-corpus.zip https://zissou.infosci.cornell.edu/convokit/datasets/supreme-corpus/supreme-corpus.zip
unzip supreme-corpus.zip
wc -l supreme-corpus/utterances.jsonl      # expect 1700789
aws s3 cp supreme-corpus/utterances.jsonl s3://$BUCKET/raw/supreme-corpus/utterances.jsonl
```
Upload it **uncompressed**. Spark can't split a `.gz` file across workers, so one worker would end up reading the whole file alone.

## 5. 2020-2023 extension and `cases.jsonl`

Skip any file that already matches section 1.
```bash
curl -L -o ext.zip https://github.com/jeeyonkang/Supreme-Court-Dataset-Extended/raw/main/data/supreme-2019-2023.zip
unzip ext.zip
for y in 2020 2021 2022 2023; do
  aws s3 cp supreme-$y/utterances.jsonl s3://$BUCKET/raw/supplemental/supreme-$y/utterances.jsonl
done
curl -L -o cases.jsonl https://zissou.infosci.cornell.edu/convokit/datasets/supreme-corpus/cases.jsonl
aws s3 cp cases.jsonl s3://$BUCKET/raw/supplemental/case-metadata/cases.jsonl
```
The extension's `supreme-2019/` folder isn't needed (the pipeline takes 2019 from the original corpus and ignores it). **Don't use the extension's vote labels.** They mark every respondent win as -1 (see AUDIT.md). The pipeline builds labels from SCDB instead.

---

## 6. Prove the data is right: `check_raw`

This one command checks every file: that it exists, its row and line counts, its columns, that SCDB is valid UTF-8, and that the JSON isn't corrupt. **Target: `20/20 checks passed`.** It's also a cheap first cluster job.

Package the code once (from the repo root), and upload it:
```bash
zip -r pipeline.zip pipeline -x '*/__pycache__/*'
aws s3 cp pipeline.zip                 s3://$BUCKET/code/
aws s3 cp pipeline/check_raw.py        s3://$BUCKET/code/
aws s3 cp pipeline/labels.py           s3://$BUCKET/code/
aws s3 cp pipeline/vote_table.py       s3://$BUCKET/code/
aws s3 cp pipeline/utterances.py       s3://$BUCKET/code/
aws s3 cp pipeline/modeling_table.py   s3://$BUCKET/code/
```

Run on the cluster (on EMR, from the main node over SSH, or as an EMR Step with the same arguments):
```bash
spark-submit --deploy-mode client \
  --py-files s3://$BUCKET/code/pipeline.zip \
  s3://$BUCKET/code/check_raw.py \
  --data-root s3://$BUCKET/raw
```

What a failure means:

| FAIL line | Meaning | Fix |
|---|---|---|
| `SCDB …: lines with non-UTF-8 bytes` > 0 | Still the cp1252 copy | Step 3 |
| `SCDB …: rows` off | Wrong release or a truncated upload | Re-download SCDB 2024_01 |
| `original release utterances.jsonl: lines` off | Partial upload, or a single-year file | Step 4 |
| `extension YYYY …: lines` off | Wrong year folder or the extension's 2019 | Step 5 |
| any `rows without a case_id` > 0 | Corrupt or truncated JSON | Re-upload that file |
| `Path does not exist` error | Wrong folder name, see section 1 | Rename or move it |

## 7. Run the pipeline

Same pattern, in this order:
```bash
spark-submit --deploy-mode client \
  --py-files s3://$BUCKET/code/pipeline.zip \
  s3://$BUCKET/code/labels.py \
  --data-root s3://$BUCKET/raw \
  --out-root  s3://$BUCKET/processed

spark-submit --deploy-mode client \
  --py-files s3://$BUCKET/code/pipeline.zip \
  s3://$BUCKET/code/vote_table.py \
  --data-root s3://$BUCKET/raw \
  --out-root  s3://$BUCKET/processed

spark-submit --deploy-mode client \
  --py-files s3://$BUCKET/code/pipeline.zip \
  s3://$BUCKET/code/utterances.py \
  --data-root s3://$BUCKET/raw \
  --out-root  s3://$BUCKET/processed

spark-submit --deploy-mode client \
  --py-files s3://$BUCKET/code/pipeline.zip \
  s3://$BUCKET/code/modeling_table.py \
  --data-root s3://$BUCKET/raw \
  --out-root  s3://$BUCKET/processed
```

What you should see (from the EDA notebooks and our 2019-2023 test run):
- **Case map:** about 6,970 cases. About 6,721 match by explicit ID and 238 by term + docket. **11 are unmatched** (the same 11 listed in AUDIT.md).
- **Cross-check vs ConvoKit:** nearly all `both valid, agree`. **Any `DISAGREE` rows are worth a look before moving on.**
- **2020–2023 valid votes by term:** 485 / 538 / 503 / 547, with petitioner share 0.60–0.68.
- **vote_table:** `Rows: N (same as label table)`. The silent share will be far higher in early terms than the 4.4% we saw for 2019–23.
- **utterances:** 1,775,715 utterances (1,700,789 original + 74,926 extension).
- **modeling_table** (full local run on 2026-11-24, 63 s on a laptop):
  - **62,338 rows, 88 columns**; 60,194 valid votes, 34,237 of them from 1980 on.
  - Single-feature AUCs (1980 on): `ideology_vs_lower_court` 0.647, `word_share_to_petitioner` 0.341, `lawyer_airtime_diff` 0.615.
- Outputs:
  - **Labels and transcripts:** `processed/case_map/`, `processed/vote_labels/term=…/`, `processed/justice_case/term=…/`, `processed/utterances/term=…/`
  - **Model features:** the feature tables listed in the README, plus `processed/modeling_table/term=…/`. The model reads this one table.

Notes:
- **`--deploy-mode client`** so the printed summaries appear in your terminal. In `cluster` mode they go to the driver's log in YARN.
- On **EMR use `s3://`**. Anywhere else (e.g. a laptop) Spark needs the `hadoop-aws` package and `s3a://`. Easier to just download `raw/` and run locally (section 9).
- Tested with Python 3.9 (EMR 7's default) and 3.11, and Spark 3.5.3.

## 8. Capture for the Cluster Usage Report (due Sun Nov 29)

While the jobs run, save into a shared folder:
- [ ] Cluster ID, EMR release / Spark version, instance types and counts, region
- [ ] Wall-clock time of each `spark-submit` (start and end)
- [ ] Input and output sizes: `aws s3 ls s3://$BUCKET/raw/ --recursive --summarize --human-readable`, and the same for `processed/`
- [ ] Spark UI screenshots: **Jobs**, **Stages** (the biggest stage), **SQL** (one query plan), **Executors**
- [ ] Rough cost: instance-hours × price
- [ ] The full terminal output of `check_raw`, `labels`, `vote_table`

---

## 9. Running on a laptop instead

```bash
python3.11 -m venv .venv        # or: uv venv --python 3.11 .venv
.venv/bin/python -m pip install -r requirements.txt
aws s3 sync s3://$BUCKET/raw/ data/
.venv/bin/python -m pipeline.check_raw
.venv/bin/python -m pipeline.labels
.venv/bin/python -m pipeline.vote_table
.venv/bin/python -m pytest tests -q
```
Use `python -m …` locally, not `spark-submit`. Spark's own launch scripts break when the folder path has spaces (like `Fall 2026/Big Data - 6000`). Java 11 or 17 must be installed. `python -m` handles the Python version for local workers automatically.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `PYTHON_VERSION_MISMATCH` | Locally: run with `python -m`, not a different `python3`. Cluster: make sure driver and executors use the same Python (EMR does by default) |
| `UnicodeDecodeError` / `non-UTF-8 bytes` | Old cp1252 SCDB copy, see step 3 |
| `… justice missing from pipeline/justice_map.csv` | A new justice code. Add a row to `pipeline/justice_map.csv`, rezip, re-upload |
| `AccessDenied` | Section 0a. If it persists, use the fallback in 0b |
| `$BUCKET` is empty / `s3:///raw` in an error | Run `export BUCKET=…` again (each new terminal needs it) |
| `find-spark-home: No such file or directory` | Path with spaces, see section 9 |

## Done when
- [ ] `check_raw` prints **20/20 checks passed** on the cluster
- [ ] `labels` and `vote_table` finish, and `processed/` has three tables
- [ ] Cross-check shows no unexplained `DISAGREE` rows
- [ ] Section 8 material saved
- [ ] Tell the team: the EDA starts from `s3://$BUCKET/processed/`
