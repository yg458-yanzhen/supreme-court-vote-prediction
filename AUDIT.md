# Repo Audit: Supreme Court Vote Prediction

Audited 2026-11-23 against commit `7644e86` (the only branch, `main`, 6 commits, all from 2026-11-22). This was a read-only review: nothing in the repo was changed, run, or committed apart from adding this file. No Spark jobs or paid resources were used.

**Security check: clean.** I searched every file in all 6 commits, including the deleted `notebooks/02_s3_inspection.ipynb`, for AWS keys (`AKIA…`/`ASIA…`), secret keys, session tokens, GitHub tokens, private keys, and hardcoded passwords. Nothing was found. The S3 cell in `01_eda.ipynb` asks for credentials with `getpass`, and its saved output says only "AWS session configured." `.gitignore` already covers `.env`, `.aws/`, `*.pem`, and `data/`.

**Overall picture:** The repo is an EDA milestone. Both notebooks are careful and honestly written, but they run on pandas on one laptop. There is no Spark code, no modeling table, no features beyond word and question-mark counts, no models, no streaming, and no Quarto project. The Cluster Usage Report is due in 6 days and nothing has run on a cluster yet.

---

## 1. Top 5 issues (ranked by damage to grade/results)

| # | Issue | Where | One-line fix |
|---|---|---|---|
| 1 | **Nothing past EDA exists, and the Cluster Usage Report is due Nov 29.** There's no Spark code, no `pyspark` in requirements, and no cluster logs, Spark UI screenshots, or job sizes to report. Every downstream deliverable (models A/B/C, streaming, Parquet table, Quarto) is missing. | whole repo; [requirements.txt](requirements.txt) | This week, run one real Spark job on the cluster (raw JSON/CSV on S3 → Parquet tables on S3) and record its config, runtimes, and Spark UI screenshots as you go. |
| 2 | **✅ FIXED 2026-11-23 in [pipeline/labels.py](pipeline/labels.py).** Labels now come from SCDB for every term. Tested locally on 2019–2023: 2020–23 has **2,073** valid votes (up from 1,513), petitioner share is 60–68% per term, and 2019 agrees with ConvoKit on **492/492** votes. Original finding: **CONFIRMED: label bug in the 2020–2023 data.** The extension's scraper sets `win_side = row['partyWinning'] if row['partyWinning'] else -1.0`. When the respondent wins, `partyWinning` is `0`, which Python treats as false, so `win_side` becomes `-1` and **every justice's vote in that case becomes `-1`**. Checked on the real files: `win_side == 0` appears **zero times** in 2019–2023, and **64 of 237** cases from 2020–23 (27%) have every vote set to −1. The surviving votes are 79–87% pro-petitioner, against 59.9% historically. In the 2019 term, which both sources cover, all 20 respondent wins became −1, so 180 of 474 valid votes (38%) were lost. The 294 votes that survive agree 100% with ConvoKit. The test set, the COVID comparison, and the 2023 streaming demo would all be built on petitioner-win cases only. | Upstream scraper: [Case_builder.py line 468](https://github.com/jeeyonkang/Supreme-Court-Dataset-Extended/blob/main/scripts/Case_builder.py#L468) (builds `votes_side` at lines 523–548) | Build labels for **all** years directly from SCDB's justice file (`majority` + `partyWinning`, handling 0 explicitly). Use ConvoKit's `votes_side` only as a cross-check. |
| 3 | **✅ FIXED 2026-11-23 in [pipeline/vote_table.py](pipeline/vote_table.py).** The justice-case table now starts from votes; features are left-joined with zeros and an `is_silent` flag, and unknown-speaker utterances are counted per case. Tested on 2019–2023: 2,646 rows in and 2,646 out, and 113 silent valid votes are kept (4.4%; Thomas 18%) that the old join would have dropped. Original finding: **The speaking-feature table silently drops about 25% of valid votes.** It starts from justices who *spoke* and left-joins votes onto them, so a justice who voted but said nothing (Clarence Thomas for most of 2006–2016, for example) disappears. 58,112 valid votes shrink to 43,418 rows. It also keeps only `speaker_type == "J"`, which drops 88,103 utterances with no speaker type. Those utterances ask questions at nearly the justice rate (0.49 vs 0.55 question marks per utterance), so many are probably unidentified justices. | [notebooks/01_eda.ipynb:1566](notebooks/01_eda.ipynb:1566), [notebooks/01_eda.ipynb:1576](notebooks/01_eda.ipynb:1576) | Make the vote table the base, left-join argument features onto it, and fill zeros (plus an "is_silent" flag). Report how many unknown-speaker utterances there are per case. |
| 4 | **Post-decision outcome columns are baked into the derived join table.** `convokit_scdb_case_matches.csv` merges all 53 SCDB case columns, including `partyWinning`, `decisionDirection`, `majVotes`, `minVotes`, `splitVote`, `majOpinWriter`, `caseDisposition`, `dateDecision`, and others. The `conversations` frame in notebook 01 also carries `win_side` and **every justice's vote** as columns. If either becomes the starting point for case features, Model A will leak. | [notebooks/02_scdb_eda.ipynb:1170](notebooks/02_scdb_eda.ipynb:1170), [notebooks/02_scdb_eda.ipynb:1182](notebooks/02_scdb_eda.ipynb:1182), [notebooks/01_eda.ipynb:501](notebooks/01_eda.ipynb:501) | Define one explicit **allowlist** of pre-decision SCDB columns (see §3) in a shared config, and select only those when building case features. |
| 5 | **The COVID comparison is confounded and underpowered as planned.** (a) The data source changes at exactly 2020: from Cornell's ConvoKit release to an Oyez scrape with different side coding, `"U"` instead of `None` for unknown speakers, and string-encoded timestamps. Any 2020+ shift could be a data artifact. (b) Phone arguments were May 2020 (OT2019, about 10 cases, in the *original* release) plus OT2020. OT2021 was back in person, so labeling "2020–21 terms" as remote is wrong. (c) The round-robin questioning format kept going after 2021. (d) The remote sample is about 66 cases (about 590 votes). | [notebooks/02_scdb_eda.ipynb:715](notebooks/02_scdb_eda.ipynb:715) (release boundary); extension side coding in [Case_builder.py lines 254–287](https://github.com/jeeyonkang/Supreme-Court-Dataset-Extended/blob/main/scripts/Case_builder.py#L254) | Label remote sessions by **argument date** (May 4–13, 2020 through the end of OT2020), harmonize side/speaker coding across releases, and present the result as descriptive with a case-level CI rather than as a causal claim. |

---

## 2. Plan vs. repo status

### File map (every file in the repo)

| File | What it does |
|---|---|
| [README.md](README.md) | Setup (venv + Jupyter), S3 bucket layout, how to rerun notebook 02, interpretation caveats. |
| [requirements.txt](requirements.txt) | boto3, pandas, matplotlib, jupyterlab, convokit, ipykernel (version ranges, no lockfile, **no pyspark/pyarrow**). |
| [.gitignore](.gitignore) | Standard Python template plus `data/`, `.env*`, `.aws/`, `*.pem`. |
| [notebooks/01_eda.ipynb](notebooks/01_eda.ipynb) | Downloads the original ConvoKit corpus (1,700,789 utterances, 7,817 conversations, 6,733 cases, case IDs 1955–2019) and loads it into pandas. Gives missingness, speaker-type and side counts, word and question-mark stats, deduplicated ConvoKit votes, and a per-justice-per-case speaking table (written to ignored `data/derived/`). The last two cells read SCDB from S3 with `getpass` credentials. |
| [notebooks/02_scdb_eda.ipynb](notebooks/02_scdb_eda.ipynb) | Loads SCDB 2024 Release 01 locally (10,783 dockets, 96,577 justice votes, terms 1946–2023). Checks ID quality, inventories the 2020–23 extension (237 cases, 74,926 utterances, counted only), and matches ConvoKit cases to SCDB dockets (99.84%). Writes match tables to ignored `data/derived/scdb/`. |
| [reports/eda_report.md](reports/eda_report.md) / [.pdf](reports/eda_report.pdf) | One-page EDA progress report (PDF text matches the .md). |
| `reports/figures/*.png` (5 files) | Utterances by year, median length by speaker type, SCDB dockets by term, match rate by release, votes by justice. |
| *(deleted)* `notebooks/02_s3_inspection.ipynb` | Unexecuted S3 starter, removed in `dbaa047`. It held the only side-aware feature code (sides 0/1 only). |

No scripts, no Spark jobs, no data files, and no Quarto files are committed. The data lives in `s3://dsan6000-supreme-court-yg458/raw/{supreme-corpus,supplemental,scdb}/` (per README) and in each person's ignored local `data/`.

### Plan → implementation

| Plan item | File(s) | Status |
|---|---|---|
| Load ConvoKit corpus | `01_eda.ipynb` (original, full, pandas); `02_scdb_eda.ipynb` (extension, case IDs and line counts only) | **Partial**: extension utterances are never parsed |
| Load SCDB (release covering 2023) | `02_scdb_eda.ipynb` cell 1; `01_eda.ipynb` last cell | **Done** (2024 Release 01, terms through 2023), EDA only |
| Join on `scdb_docket_id` | `02_scdb_eda.ipynb` cell 7 | **Partial**: case-level match done (6,959/6,970). Not joined to votes or utterances. 11 unmatched and 238 fallback matches not reviewed |
| One row per justice per case | `pipeline/labels.py`, `pipeline/vote_table.py` (EDA version: `01_eda.ipynb` cell 11) | **Done in pipeline**: SCDB labels for every term, uniqueness asserted. Needs a full-corpus run |
| Spark pipeline raw → clean → modeling table | [pipeline/](pipeline/): `labels.py` (SCDB labels + case map), `vote_table.py` (vote-first justice-case table), [tests/](tests/) | **Partial**: first two stages exist and were tested locally on 2019–2023. Not yet run on the full corpus or the cluster; no case features, side features, or talk time yet |
| Case features (pre-decision SCDB) | none | **Missing** |
| Argument features: counts / question marks | `01_eda.ipynb` cell 13 | **Partial** (pandas, justice-level, no side) |
| Argument features: interruptions | none | **Missing** |
| Argument features: side differences | none (deleted notebook had a sketch) | **Missing** |
| Argument features: talk time | none | **Missing** |
| Models A / B / C (LR + GBT in MLlib) | none | **Missing** |
| Baselines (always petitioner; questioned-more side loses) | none | **Missing** |
| Bootstrap CI for C − A by case | none | **Missing** |
| Breakdowns: close cases / swing justices / issue areas | none | **Missing** |
| COVID / remote comparison | none (no remote labels) | **Missing** |
| Structured Streaming replay of 2023 | none | **Missing** |
| Public justice-vote Parquet table | none | **Missing** |
| Quarto Manuscript + PDF + GitHub Pages | none (`eda_report.md` / `.pdf` only) | **Missing** |
| Spark Cluster Usage Report material | none | **Missing** |
| Slides | none | **Missing** |

---

## 3. Full findings

### Step 2: Data integrity

- **[Important] How ConvoKit is loaded:** the full original corpus, via `convokit.download("supreme-corpus")` then `Corpus(...)`, then into pandas ([01_eda.ipynb:93](notebooks/01_eda.ipynb:93)). The team found it covers case IDs **1955–2019 only**. The 2020–23 terms come from a separate Oyez scrape ([jeeyonkang/Supreme-Court-Dataset-Extended](https://github.com/jeeyonkang/Supreme-Court-Dataset-Extended)), and only its case IDs and line counts are read so far ([02_scdb_eda.ipynb:736](notebooks/02_scdb_eda.ipynb:736)). Observed totals are 1,775,715 utterances and 8,054 sessions, not the "~1.8M / ~8,300" in the plan.
- **[Done] SCDB:** 2024 Release 01, case-centered and justice-centered **docket** files, terms 1946–2023. **It covers the 2023 term.** No missing or duplicate `docketId`, and no duplicate docket–justice pairs.
- **[Important] SCDB encoding mismatch.** Notebook 01 reads the S3 copy as `cp1252` ([01_eda.ipynb:2092](notebooks/01_eda.ipynb:2092)), and `§` prints correctly, so that file is *not* UTF-8. Notebook 02 reads the local copy as `utf-8-sig` ([02_scdb_eda.ipynb:308](notebooks/02_scdb_eda.ipynb:308)), and the README says the local files are UTF-8. So the S3 copy and the copy used for the reported numbers are different files. A teammate who follows the README (download from S3, run 02) will likely hit a `UnicodeDecodeError`. **Update 2026-11-23:** I downloaded the official 2024_01 files from scdb.la.psu.edu. They are **UTF-8**, and reading them as cp1252 crashes (byte `0x9d`). So the S3 copy is a re-encoded file, and notebook 01's cp1252 read would fail on the official one. Fix: replace the S3 copy with the official UTF-8 files. The new pipeline defaults to UTF-8 and has a `--scdb-encoding` flag.
- **[Good] Join quality.** 6,959 of 6,970 unique ConvoKit cases matched (99.84%): 6,721 by explicit `scdb_docket_id` from `cases.jsonl`, and 238 by exact (term, docket) fallback. The fallback covers all 237 extension cases plus 1 original. The 107 ambiguous SCDB (term, docket) keys are excluded. **The join created no one-to-many duplicates:** `validate="many_to_one"` passed, and 0 matched cases share a docket.
  - [Important] The 11 unmatched cases (4 original-jurisdiction `-orig` dockets: `1955_9-orig`, `1964_17-orig`, `1977_5-orig`, `2003_129-orig`; plus `1965_51`, `1968_74`, `1970_70-8`, `1981_81-1349`, `1981_81-1377`, `2018_17-1107`, `2019_18-217`) haven't been reviewed. Small numbers, but list them in the report.
  - [Important] The 238 fallback matches assume the case-ID year equals the SCDB term. That is true by construction for the extension, but nobody has spot-checked titles or argument dates.
- **[Critical, for the next step] One row per justice per case.** There is no modeling table yet. The EDA deduplication is correct: it checks for conflicting labels across sessions (found 0), then runs `drop_duplicates(["case_id","justice"])` ([01_eda.ipynb:1347](notebooks/01_eda.ipynb:1347)). The result is 58,876 justice–case votes for 1955–2019. The Spark pipeline needs the same rule and an assertion that `count() == count(distinct case_id, justice)`. **Now done:** `pipeline/labels.py` and `pipeline/vote_table.py` assert uniqueness on (case_id, justice), and that the row count doesn't change through the feature join.
- **[Critical → fixed] Speaking table loses votes.** See Top 5 #3. The 25% figure comes from the full 1955–2019 EDA outputs. On 2019–2023 alone the silent share is 4.4%, and **0% in the 2020 remote term**, because round-robin questioning gave every justice a turn. That's another sign the remote format changes the argument features themselves. 58,112 valid votes vs 43,418 speaking rows with a vote. 14,694 valid votes (25%) have no speaking row, and 1,212 speaking rows have no valid vote (recusals, `-1`, or ID mismatches; not inspected).
- **[Important] Labels.** `votes_side == -1` *is* dropped in the EDA via `isin([0, 1])` ([01_eda.ipynb:1349](notebooks/01_eda.ipynb:1349)); that's 764 votes. `win_side` is never read anywhere, so nobody has counted cases with `win_side` −1 or 2. In the extension, `win_side == 2` (SCDB "unclear") is deliberately turned into all `-1` votes, which is fine. But `win_side == 0` is broken (Top 5 #2, **confirmed**). Extension `win_side` counts per term:

  | Term | Cases | win_side 1 | win_side −1 | win_side 2 / NaN | Cases with all votes −1 | Valid votes | Petitioner share |
  |---|---:|---:|---:|---:|---:|---:|---:|
  | 2019 (overlap) | 57 | 34 | 21 | 2 / 0 | 23 | 303 | 81.5% |
  | 2020 | 56 | 43 | 12 | 1 / 0 | 13 | 380 | 82.6% |
  | 2021 | 63 | 47 | 14 | 1 / 1 | 16 | 422 | 78.7% |
  | 2022 | 57 | 34 | 22 | 0 / 1 | 23 | 305 | 86.6% |
  | 2023 | 61 | 45 | 16 | 0 / 0 | 16 | 406 | 84.5% |

  In 2019, original ConvoKit has `win_side` = 0 for 21 cases, 1 for 34, 2 for 2, and None for 1. Pairing the 55 shared cases: (orig 0 → ext −1) = 20, (1 → 1) = 33, (2 → 2) = 2. Vote fields are also stored as Python-literal *strings* in the extension (`"{'j__…': 1}"`, `"1.0"`), not JSON, so they need `ast.literal_eval` or a Spark `regexp`/`from_json` after quote fixing. ConvoKit and SCDB labels have still not been compared for 1955–2018.
- **[Important] Side codes.** No side-difference feature exists yet, so nothing currently mistreats side 2/3. Some things to know before building one:
  - Original release utterance sides are 1 (341k), 0 (305k), **3 (154k, 9%)**, 2 (24k), and NaN (876k, essentially all justice turns). Excluding side 3 throws away 9% of advocate speech. Check what 3 means in the original release before dropping it.
  - In the **extension**, side is inferred by substring-matching the advocate's role text. An amicus "supporting petitioners" gets coded **1**, not 2, because "petitioner" matches first. The U.S./amicus code is 2 only when nothing else matches. If the respondent's name fails to parse, it becomes `""`, which matches *every* role, so all advocates become respondents ([Case_builder.py lines 268–287](https://github.com/jeeyonkang/Supreme-Court-Dataset-Extended/blob/main/scripts/Case_builder.py#L268)). **Confirmed on 2019, same advocates in both sources:** of 27 matched advocates the original codes as side 2 (amicus), the extension recodes 14 to petitioner and 8 to respondent and keeps only 5 as 2. For example, the SG "as amicus curiae, supporting the respondent" is 2 in the original and 0 in the extension. The original 2019 term has 31 side-2 advocates; the extension has 5–12 per term in 2020–23. So "side 2" means different things before and after 2020. The extension's rule is arguably *more* useful (amici supporting a side count toward it), but it has to be applied to both releases the same way, by parsing "supporting the petitioner/respondent" in the role text.
  - Justices have no side. "Questions to the petitioner" must come from *which advocate is at the podium*, i.e. the side of the surrounding advocate turns. The README acknowledges this is unvalidated.
- **[Important] `<INAUDIBLE>` / unknown speakers.** The original release has `speaker_type = None` on 88,103 utterances (5.18%). The extension uses `"U"` for the same thing ([Utterance_builder.py line 351](https://github.com/jeeyonkang/Supreme-Court-Dataset-Extended/blob/main/scripts/Utterance_builder.py#L351)). The current code drops both because it filters on `== "J"`. Any future code that checks `isNull()` will miss the extension's `"U"`. In the 2019 extension, `"U"` is used for an *advocate* (`jeffrey_fisher`, 40 utterances) whom the original codes as `A`, so `"U"` is not only unidentified justices. The literal string "inaudible" appears in **0** utterances in either source for 2019–2023, so `<INAUDIBLE>` isn't a factor in recent terms. The 88k `None` speaker types are in older years, which weren't downloaded.
- **[Nice-to-have] Sanity checks.** Run on 2019–2023 only; see "Verification run" at the end. The overall petitioner share is 34,831 / 58,112 = **59.9%** (1955–2019). The saved notebook outputs don't give a breakdown by term.

### Step 3: Leakage (most important)

No model features exist yet, so no leakage is *currently* happening. The risk is in the tables the next step will start from.

- **[Critical] Post-decision columns sit in the joined table.** See Top 5 #4. Do not use these as features (case file): `decisionType`, `dateDecision`, `decisionDirection`, `decisionDirectionDissent`, `caseDisposition`, `caseDispositionUnusual`, `partyWinning`, `precedentAlteration`, `declarationUncon`, `authorityDecision1/2`, `majOpinWriter`, `majOpinAssigner`, `splitVote`, `majVotes`, `minVotes`, `voteUnclear`, and the citations (`usCite`, `sctCite`, `ledCite`, `lexisCite`, which only exist after the opinion). Justice file: `vote`, `opinion`, `direction`, `majority`, `firstAgreement`, `secondAgreement`.
- **[Critical] ConvoKit conversation metadata is label data.** `meta.win_side` and `meta.votes_side.*` (every justice's vote) are columns of the `conversations` frame ([01_eda.ipynb:501](notebooks/01_eda.ipynb:501)). Keep them out of any feature table. Using other justices' votes as a feature for this justice would push accuracy to around 90% or more.
- **Suggested pre-decision allowlist:** `term`, `naturalCourt`, `chief`, `dateArgument`, `dateRearg`, `petitioner`, `petitionerState`, `respondent`, `respondentState`, `jurisdiction`, `adminAction`, `adminActionState`, `threeJudgeFdc`, `caseOrigin`, `caseOriginState`, `caseSource`, `caseSourceState`, `lcDisagreement`, `certReason`, `lcDisposition`, `lcDispositionDirection`, plus justice identity. Allowed but **coded from the opinion** (list as a limitation in the report): `issue`, `issueArea`, `lawType`, `lawSupp`, `lawMinor`.
- **[Important] Justice history features** (e.g. a justice's past petitioner rate or liberal share) must be computed from **earlier terms only** (rolling), never from the full sample.
- **[Important] Train/test split.** Nothing exists yet. The README and report both commit to "chronological splits that keep each case's sessions and votes together", which is the right plan. Make it concrete: split on SCDB `term`, and assert that no `case_id` appears in both sets. Note that Barrett (2020+) and Jackson (2022+) appear only in test terms, so per-justice parameters won't exist for them.
- **[Important] Fit-on-train only.** No scalers, encoders, or imputers exist yet. In MLlib, put `StringIndexer`, `OneHotEncoder`, `Imputer`, and `StandardScaler` inside one `Pipeline` and call `.fit()` on the training DataFrame only. Any target encoding (e.g. justice × issueArea) must also be fit on training terms only.
- **[Good] No opinion-announcement leak from the extension.** The scraper only collects links of type `oral_argument_audio` ([Case_builder.py line 158](https://github.com/jeeyonkang/Supreme-Court-Dataset-Extended/blob/main/scripts/Case_builder.py#L158)), so post-decision announcement audio isn't in the transcripts.
- **[Important] Streaming demo design.** SCDB rows exist only *after* a decision. "Forecast when a case enters the database" must be simulated with the allowlisted columns only, and the event time should be `dateArgument` (or cert grant), never `dateDecision`.

### Step 4: Feature correctness

- **[Critical] Interruption detection does not exist.** The README correctly notes that "speaker changes alone do not establish interruptions." I tested both candidate rules on the real 2019 ConvoKit term (13,707 utterances) and the extension's 2019–2023 files.
  - **The timestamp-overlap rule (`next start < previous stop`) never fires. Don't use it.** In 100% of speaker changes (13,560 of 13,560 in original 2019; 13,256–22,666 per term in the extension), the next turn starts at *exactly* the previous turn's stop time. The timestamps are segment boundaries from transcript-to-audio alignment, not real speech timing, so overlap can't be seen in them.
  - **The trailing `--` rule is the only usable signal**, but it's noisy. It flags 4,694 of 13,562 speaker changes in 2019 (35%) and 2,884–6,051 per term in 2020–23. By direction (2019): advocate→justice 3,006, justice→advocate 1,364, justice→justice 323.
  - **Examples it gets right** (real 2019 snippets):
    - Advocate Feigin: "…That is one --" → Kagan: "But it's not appropriating the George Washington Bridge…". A justice cutting an advocate off.
    - Advocate Stris: "…I want to be very --" → Kavanaugh: "Is that -- MR. STRIS -- clear --". Crosstalk, a real interruption. Note the stray speaker label inside the text.
    - Advocate Joshi (2023): "…The other thing to point --" → Kavanaugh: "I'm sorry. I -- I -- I don't understand that…". A real interruption, even with the apology.
  - **Examples it gets wrong or over-counts:**
    - **Resumption / crosstalk chains (24% of flags in 2019: 1,130):** Roberts: "The --" → Kneedler: "-- cause of action would be inferred." The *advocate* is finishing the sentence the Chief cut off, and the rule credits the advocate with interrupting the Chief. One exchange produces several flags in both directions.
    - **Yielding (76 in 2019):** Kagan: "I hate to press that a little bit --" → advocate Allen: "No, go ahead." The next speaker gives the floor back. That isn't an interruption by them.
    - **Backchannels and floor management (622 one- or two-word replies in 2019; 1,150 in 2023):** advocate Curran: "…retroactive imposition of --" → Breyer: "Yeah." And in the 2020 remote term, the Chief calling the next justice: advocate Spiva: "…go to the wrong precinct --" → Roberts: "Justice Kagan." That's the round-robin format, not an interruption, and it will inflate Roberts's 2020 count.
  - Suggested rule: flag when the previous turn ends in `--` **and** the next turn does *not* start with `--`, is longer than 2 words, and doesn't start with "go ahead / sorry / finish". Report counts per side, and hand-check 30 flags to estimate precision. Build it with a Spark window (`lag` over `conversation_id`, ordered by section and utterance index from the ID), not a Python UDF.
- **[Important] Side-difference sign convention.** Not built. Labels use `1 = voted for petitioner`. Pick **petitioner − respondent** so a positive feature means "the justice pressed the petitioner harder". Prior work says that predicts a vote *against* the petitioner (a negative coefficient). Write the convention in one place and test it on 3–4 hand-checked cases.
- **[Important] Talk time.** Not computed yet. Checked on real data:
  - **Negative durations exist, and they're huge.** About 60 utterances per term (64 in original 2019; 56–61 per extension term) have a segment whose stop time is `0.0` at the end of an audio section. Example: `24927__3_017` has segment (3755.4, 0.0), which gives a total of **−3,754 seconds**. If you just sum `stop − start`, one of these wipes out an hour of talk time for that justice.
  - Zero-length utterances: 10 in original 2019, 157 in the 2023 extension.
  - Good news: list lengths always match, and no utterance has empty time lists in 2019–2023.
  - Fix: drop any segment with `stop <= start` before summing, and count how many were dropped per case.
  - The extension stores the lists as strings (`"[0.155]"`) that must be parsed. 40 extension utterances in 2020 start with a speaker label in the text (`"MR. McCONNELL: …"`), which slightly inflates word counts. Strip it.

### Step 5: Evaluation

- **[Critical] Baselines.** Neither exists. (a) "Always petitioner" scores 59.9% on 1955–2019 votes. Recompute it on the **test terms**, because the reversal rate drifts over time. (b) "Votes against the side questioned more" is a strong argument-only benchmark from the literature. Model B has to beat it to be interesting.
- **[Critical] Uncertainty for C − A.** Not present. Do a case-level bootstrap: resample *cases* with replacement (≥1,000 draws), recompute accuracy for A and C on every vote in the drawn cases, and report the 2.5/97.5 percentiles of C − A. The predictions table is small (thousands of rows), so collecting *predictions* for the bootstrap is fine.
- **[Important] Group sizes.** Through 2019, Kavanaugh has 115 valid votes, Gorsuch 195, Minton 93, Reed 133. In a recent test window, per-justice groups will be in the low hundreds or fewer, and Barrett and Jackson will be smaller still. Close (5–4) cases are a minority of each term, so in a test window of about 500 cases expect on the order of 100 such cases. Report group *n* (cases and votes) next to every breakdown, use case-level bootstrap CIs, and don't rank groups whose intervals overlap.
- **[Important] COVID terms.** See Top 5 #5. Correct remote set: arguments May 4–13, 2020 (OT2019, in the original release) plus all of OT2020 (56 cases in the extension). About 66 cases is too few to detect a difference of a few points in C − A. Treat it as descriptive.
- **[Important] Leakage tripwire.** Published SCDB-feature models reach roughly 70% at the justice level. If Model A comes in well above that (say over 75%), stop and audit the features before writing it up.

### Step 6: Spark and cloud

- **[Critical] No Spark at all.** Every step is pandas on one machine. The whole ConvoKit corpus goes into memory, then `pd.json_normalize` over 1.7M utterances. The conversations frame becomes **7,817 × 18,700 columns**, because each advocate's name turns into its own column ([01_eda.ipynb:496](notebooks/01_eda.ipynb:496), [:501](notebooks/01_eda.ipynb:501)). There are no `.collect()` or `.toPandas()` calls only because there's no Spark. In Spark, read `utterances.jsonl` with `spark.read.json`, and turn the `advocates` and `votes_side` maps into rows with `explode`, not columns.
- **[Nice-to-have] UDFs, partitioning, caching.** None yet. When building: use built-in array functions (`size`, `aggregate`, `arrays_zip`, `posexplode`) for timestamp math, not Python UDFs. Write Parquet partitioned by `term`, and `.cache()` the utterance table before computing several feature groups.
- **[Important] Data location.** Raw data is in `s3://dsan6000-supreme-court-yg458/raw/…`. There's no `processed/` layer yet. The README says access from teammates' Academy accounts is "pending verification." If the cluster runs under someone else's account, it can't read the bucket. Test this now. Code paths are repo-relative, which is good. Saved outputs show `/Users/yzg/...` paths (cosmetic).
- **[Critical] Material for the Cluster Usage Report: none.** No cluster config, job sizes, runtimes, Spark UI screenshots, or logs. The first Spark job should capture: cluster type and size, instance types, Spark version, input size (raw S3 is about 1.3 GB zipped for the original corpus), stage runtimes, and Spark UI screenshots of the Jobs, Stages, and SQL tabs.
- **[Critical] Structured Streaming: not implemented** (no file, no stub).

### Step 7: Repo hygiene and reproducibility

- **[Good] Secrets.** None in the repo or its history (details at the top).
- **[Good] Large files.** None. The biggest file is `01_eda.ipynb` at 993 KB, mostly one saved output that prints the 18,700-column header. Data is gitignored.
- **[Nice-to-have]** Clear that giant output cell, or the notebook will bloat every diff.
- **[Important] Requirements incomplete.** (Update: `pyspark>=3.5.3,<3.6` and `pytest` were added on 2026-11-23, and the README now says Python 3.11.) Originally `pyspark` and `pyarrow` were missing, and there's no `scikit-learn` if any pandas-side metrics are planned. Only ranges are pinned, with no lockfile, and Python ≥3.11 is mentioned only in the README. No random seeds are set yet; set `seed=` on every MLlib estimator, split, and bootstrap.
- **[Important] Rerun from scratch.** Notebook 01 can be rerun by anyone (1.3 GB download plus a lot of RAM). Notebook 02 can't be rerun as documented: it needs manual S3 downloads with no script, a `case-metadata/cases.jsonl` whose origin isn't documented, S3 access that's untested for teammates, and possibly the encoding mismatch above.
- **[Critical] Quarto.** No `_quarto.yml`, no manuscript project, no PDF format, no Pages workflow. Also: **the GitHub repo is private and Pages is not enabled.** Pages for private repos needs a paid GitHub plan. Make the repo public, or check the owner's plan, before Dec 13.

### Step 8: Claims vs. evidence

The README and EDA report are careful. They describe the project as a question to be tested and claim nothing about prediction. Flags:

- **[Nice-to-have]** The report table's "Argument sessions: 237" for the extension isn't printed by any notebook cell. Only unique cases (237) and utterances (74,926) are. It's plausible, but add a cell that prints it.
- **[Nice-to-have]** [README.md:28](README.md:28) says notebook 01 "downloads the full corpus". It's the 1955–2019 release, which line 36 clarifies. Say so on line 28 too.
- **[Important]** [README.md:57](README.md:57) says the local SCDB files are UTF-8, but notebook 01 reads the S3 copy as cp1252. See Step 2.
- **[Important]** The report's 58,876 justice–case votes and per-justice counts are ConvoKit 1955–2019 only. Don't reuse them as the full-sample count in the final report.
- **[Important]** The project plan's corpus numbers (~1.8M utterances, ~8,300 transcripts, 1955–2023) don't match what was observed: 1,775,715 utterances and 8,054 sessions, with utterance-level EDA covering 1955–2019 only. Use the observed numbers in the final report.
- **[Important]** "Raw data are stored in our shared S3 bucket" is true, but "teammate access remains to be tested". Don't claim a shared pipeline until it is.
- None of the plan's headline claims (argument behavior improves prediction, where the gain is largest, the remote-term effect) have any supporting code or results yet. None should appear in slides without a case-level CI.

---

## 4. Suggested task list

Today is Mon Nov 23.

### By Sun Nov 29: Spark Cluster Usage Report
1. **Confirm cluster can read the S3 bucket** from the account that runs the cluster (Top 5 #1, Step 6).
2. **Spark ingest job (on the cluster):** original + extension `utterances.jsonl` / `conversations.json` and both SCDB CSVs → typed Parquet in `s3://…/processed/`. Fix the SCDB encoding once here. Harmonize `speaker_type` (`None`/`"U"` → `"U"`), cast extension timestamps to `array<double>`, explode `advocates` and `votes_side` into long tables.
3. **Labels table from SCDB** (`majority` + `partyWinning`, all terms), one row per (case, justice), with an uniqueness assertion. Cross-check against ConvoKit `votes_side` and report the agreement rate. This settles Top 5 #2.
4. **Capture report material as you go:** cluster config, Spark version, input and output sizes, runtimes, Spark UI screenshots.
5. Add `pyspark`/`pyarrow` to requirements, plus a `scripts/` folder for the jobs.

### By Sun Dec 6: Slides
6. **Modeling table** = labels table ⟕ allowlisted case features ⟕ argument features (fill 0, add an `is_silent` flag) (Top 5 #3, #4).
7. **Argument features in Spark:** utterances, words, and questions per justice, *per side* (petitioner − respondent, from the advocate at the podium), talk time with sanity checks, and interruptions (both rules, hand-check 20 examples).
8. **Temporal split** by term with a no-shared-case assertion. **Models A/B/C** with LR + GBT in MLlib Pipelines fit on train only, with seeds.
9. **Both baselines.** **Case-level bootstrap CI** for C − A. Leakage tripwire: Model A over 75% means stop and audit.
10. Slides: question, data, pipeline diagram, A/B/C vs baselines with CI, one limitation slide.

### By Sun Dec 13: Final report
11. Breakdowns (close cases, justices, issue areas) with *n* and CIs per group. Drop or merge tiny groups.
12. COVID: date-based remote labels, a descriptive comparison with CI, and the data-source confound stated plainly.
13. Structured Streaming replay of OT2023: file source of per-case events ordered by `dateArgument`, then transcript arrival. Score with the saved Model A, then Model C.
14. Write the public justice-vote Parquet table (pre-decision columns plus label, partitioned by term).
15. Quarto Manuscript project (`_quarto.yml` with `type: manuscript`, html + pdf), a GitHub Pages deploy action, and **make the repo public or confirm Pages works on private**.
16. Limitations section: issue/lawType coded from the opinion, inferred advocate sides, the question-mark proxy, and the release boundary at 2020.

---

### Verification run (2026-11-23)
With your OK I downloaded two small public files outside the repo (in my scratch folder, not committed): `supreme-2019-2023.zip` (11.3 MB, from the extension's GitHub repo, the same source the team's S3 `supplemental/` copy came from) and `supreme-2019.zip` (7.3 MB, ConvoKit's own 2019 term). I parsed them with plain Python; no Spark and no paid resources. Results are folded in above: Top 5 #2 (confirmed), Step 2 labels / side codes / unknown speakers, and Step 4 interruptions / talk time.

I did **not** check the team's S3 copy byte-for-byte against GitHub. Its 2020–23 counts (237 cases, 74,926 utterances) match the GitHub files exactly, so it's almost certainly the same data. Older terms (1955–2018), including the 88k `None`-speaker utterances, weren't downloaded.
