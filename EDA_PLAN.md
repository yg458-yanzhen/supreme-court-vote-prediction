# EDA Rework Plan

Draft, 2026-11-23, for working through together on 2026-11-24. See [AUDIT.md](AUDIT.md) for the evidence behind each item.

## Why redo it

The current EDA ([01_eda.ipynb](notebooks/01_eda.ipynb), [02_scdb_eda.ipynb](notebooks/02_scdb_eda.ipynb)) is careful, but:

- It runs in pandas on one laptop, so it adds nothing to the Cluster Usage Report.
- It stops at 2019. The 2020–23 transcripts are counted but never actually looked at.
- It uses ConvoKit vote labels instead of SCDB, and never shows the vote mix by term.
- Its speaking table drops justices who didn't speak (now fixed in `pipeline/`).
- It never asks the question the project is about: does how a justice questions each side line up with how they vote?
- Question marks are used to stand in for questions, but nobody has checked that this works.
- It doesn't look at talk time, which side a question was aimed at, interruptions, remote sessions, or the case features we plan to use.

## Ground rules

1. **Spark on the cluster, reading the cleaned Parquet tables** (`processed/vote_labels`, `processed/justice_case`, plus new ones below). Use pandas only for plotting small, already-aggregated results.
2. **Every number in the report comes from a cell.** No hand-copied counts. Write one `reports/eda_stats.json` (or `.csv`) that the Quarto report reads.
3. **Figures go in `reports/figures/`**, one style, titles that say what the chart shows, and the time period in the caption.
4. **Note the run time of each heavy cell** and screenshot the Spark UI. That's free material for the Cluster Usage Report.
5. Keep **1955–2019 (Cornell ConvoKit)** and **2020–23 (Oyez scrape)** visible as two sources in every by-term chart, so a jump at 2020 can't be mistaken for a real effect.

## Before the EDA (tomorrow morning)

- [ ] AWS: confirm who owns the bucket, that every teammate and the cluster's role can read it, and how long credentials last.
- [ ] S3 layout: `raw/` (as now) + `processed/`. Replace the SCDB copy with the **official UTF-8** files and add ConvoKit's `cases.jsonl`.
- [ ] Start the cluster (your OK on size and cost first) and run `pipeline.labels` then `pipeline.vote_table` on the full 1955–2023 data. That's our first logged cluster job.

## The EDA, in order of importance

### A. Coverage and labels: must-have (≈1 h)
- Per term, from 1955 to 2023: cases, sessions, utterances, words, and valid votes, plus how many cases match SCDB and how.
- Label status per term: valid / winner unclear / didn't vote / evenly split. Petitioner share per term. That share is the "always petitioner" baseline and it moves over time.
- Review all **11 unmatched cases** and spot-check **20 term-and-docket matches** against case title and argument date (a hand task; split between us).
- **Output:** Figure 1 (coverage by term, the two sources shaded), Figure 2 (petitioner share by term), and the numbers table.

### B. Speakers and data quality: must-have (≈1 h)
- Where the **88k utterances with no speaker type** are: by term and by case. Their question-mark rate (0.49) is close to justices' (0.55). Can some be assigned to a justice by name, or are they concentrated in early terms we might leave out?
- Speaker IDs in transcripts that aren't in `pipeline/justice_map.csv` (expect none for justices).
- Talk-time checks: drop segments whose stop time isn't after their start (about 60 per term, each off by around an hour). Then show the remaining durations and the share of utterances with no usable timing.
- **Decision for us:** which first term to model from, based on speaker-ID quality.

### C. Is a "?" really a question? must-have, a hand task (≈45 min together)
- Pull 100 random justice turns (fixed seed), split across years. We each label 50: is it a question, yes or no? Then we both label an overlapping 20 to check how often we agree.
- Report how often "?" correctly flags a question, and how many real questions it misses. Decide whether "?" count is good enough, or whether to add a rule (e.g. turns opening with "Isn't…", "Wouldn't…", "Why…").

### D. Which side was the justice questioning? must-have, the core motivating result (≈1.5 h)
- Assign each justice turn to the side of the lawyer currently arguing: carry forward the side of the most recent lawyer turn in that session (Spark window, `last(..., ignorenulls=True)`).
- Lawyer side codes: 1 = petitioner and 0 = respondent count. Amici count toward the side the role text says they support ("supporting the petitioner/respondent"), using the **same rule for both sources**. Side 3 and unparseable roles are excluded and counted.
- Hand-check 3–4 cases end to end.
- **Key chart (Figure 3):** chance a justice votes for the petitioner, against (questions to petitioner − questions to respondent), in bins, overall and in recent terms. If the "the side questioned more loses" pattern appears, that's the reason for Model B. Also compute that rule's accuracy; it's Baseline (b).
- Sign convention, written once: **petitioner − respondent**.

### E. How justices speak across justices and time: should-have (≈1 h)
- Questions and words per case, by justice, by term. Silent share by justice (Thomas 2006–2016 should stand out).
- **Figure 4:** a speaking measure over time with the 2020 remote term marked. We already know the silent share fell to 0% in 2020 because of round-robin questioning.

### F. Remote sessions: should-have (≈45 min)
- Argument date per session: from `cases.jsonl` transcript names (e.g. "Oral Argument - November 15, 1955") through 2019, and from SCDB `dateArgument`/`dateRearg` for 2020+.
- Remote = argued May 4–13 2020, or anytime in the 2020 term. Count cases and votes. Say plainly that the 2021 term was in person but kept round-robin.

### G. Interruptions: should-have (≈1 h)
- Use the trailing `--` rule with filters: the next turn doesn't begin with `--`, is longer than 2 words, and isn't "go ahead / sorry / finish". The timestamp-overlap rule never fires; don't use it.
- Hand-check 30 flagged pairs and report precision. Count per justice and per side, and per term (watch 2020).

### H. Case features (pre-decision SCDB only): should-have (≈45 min)
- For each column on the allowed list in AUDIT.md §3: missing rate by term, number of distinct values, and rare categories to merge.
- Petitioner share by `issueArea` and by `lcDispositionDirection`, for matched cases only. Note in the report that issue/issueArea are coded from the opinion.
- **Figure 5:** case-feature missingness by term (heatmap) or petitioner share by issue area.

## What makes ours stand out

A normal EDA stops at counts and histograms. Ours should *preview the answer to the research question* and show we can be trusted with the data. Five signature analyses, each built on A–H:

1. **"Does the questioning signal survive once you know the case?"** Re-draw Figure 3 *within* groups of cases: by issue area, by lower-court direction, and by whether the lower court ruled liberal or conservative. If questioning still tracks the vote inside each group, that's direct visual evidence that argument adds information beyond case facts. In other words, the C − A gap, previewed before any model.
2. **"Which justices give away their vote?"** For each justice and era, how often "they vote against the side they question more" is right. A heatmap of justices × decades, with case counts in each cell and bootstrapped intervals. Expect big differences, e.g. a justice who is hard to read vs. one who telegraphs.
3. **"Did the phone era blunt the signal?"** The same accuracy, term by term, 2005–2023, with 2020 highlighted, using case-level bootstrap bands. It shows our COVID follow-up early and honestly. With about 66 remote cases, wide bands *are* the finding.
4. **Who interrupts whom.** A justice-to-justice and justice-to-lawyer interruption network per natural court (directed, weighted by interruptions per 100 turns), built with Spark aggregations. Link it to published work on interruptions on the Court, as context only.
5. **Data trust as a feature.** Put the data audit in the report: the 2019 overlap check (the extension lost 38% of votes, our SCDB labels match ConvoKit on 492/492), the timestamp finding, and the hand-validated precision of our question and interruption measures. Graders rarely see a project that catches a bug in its own data source.

Presentation: interactive figures (Plotly) in the HTML manuscript with static versions in the PDF, one consistent color scale for petitioner vs. respondent across every chart, and captions that state the period, the number of cases, and the source.

### Nice-to-have, if time allows
- Tone of questions aimed at each side, using a public word list for pleasant and unpleasant words, as in prior work on emotional language in oral argument.
- Petitioner share for unanimous vs split cases (outcome-based: describe it, never use it as a feature).
- Number of lawyers and amici per case over time.

## What "done" looks like
- [ ] One Spark EDA notebook (or `pipeline/eda.py`) that runs top to bottom on the cluster from `processed/`
- [ ] Figures 1–5 plus the five signature figures in `reports/figures/`, plus `reports/eda_stats.json`
- [ ] Hand-check results saved (question proxy, side attribution, interruptions, fallback matches) with who checked what
- [ ] Decisions written down: first term to model, how to treat amici and side 3, question definition, remote definition, train/test cutoff terms
- [ ] Runtimes and Spark UI screenshots saved for the Cluster Usage Report

## Order of work (the two of us)
| When | What |
|---|---|
| Tue Nov 24 | AWS + S3 + cluster; full pipeline run; A and B |
| Wed Nov 25 | C (hand labeling), D (side attribution + Figure 3), signature #1 |
| Fri Nov 27 | E, F, G, signatures #2–#3; start the Cluster Usage Report |
| Sat Nov 28 | H, signatures #4–#5, polish figures; finish and submit the report by Sun Nov 29 |

Thursday Nov 26 is Thanksgiving, so it's not planned. The hand tasks in C (100 turns) and G (30 flags) go faster split between the two of us. If time runs short, cut the nice-to-haves first, then #4. Signatures #1–#3 carry the story.
