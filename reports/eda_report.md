# Supreme Court Vote Prediction

EDA Progress Report | DSAN 6000 | November 22, 2026

Sharanya Atluri, Yanzhen Gao, Ishika Gobin, Sebastian Villalobos

## Research question and data

We ask whether oral argument behavior improves predictions of each Supreme Court justice's vote once case background is known. The modeling unit will be one justice's vote in one case. We downloaded the original ConvoKit corpus, an extension for the 2020-2023 terms, case metadata, and SCDB 2024 Release 01. The original download covers case-ID years 1955-2019 despite the documentation describing coverage through 2023. We therefore obtained the newer terms separately. Raw data are stored in our shared S3 bucket, dsan6000-supreme-court-yg458. Detailed utterance EDA currently covers the original release, while case linkage includes both releases.

| Release | Utterances | Argument sessions | Unique cases |
|---|---:|---:|---:|
| Original corpus | 1,700,789 | 7,817 | 6,733 |
| 2020-2023 extension | 74,926 | 237 | 237 |

## Data quality and linkage

SCDB contains 10,783 docket rows and 96,577 justice vote rows, covering terms 1946-2023. We found no missing or duplicate docket IDs in the case table and no duplicate docket-justice pairs in the vote table. We matched 6,959 of 6,970 unique ConvoKit cases to SCDB (99.84%). Of these, 6,721 used explicit metadata IDs and 238 used exact term and docket matches. All 237 extension cases matched using the latter method. The 11 unmatched original cases require review, and fallback matches need title and argument-date validation. Among matched cases, lower-court disposition is missing for 9.17% and issue area for 0.46%.

## Initial findings

In the original release, lawyer utterances have a median length of 21 words, compared with 14 for justices. Justices average 0.553 question marks per utterance, compared with 0.063 for lawyers. These differences motivate testing speaking and questioning features, with question marks treated as a punctuation-based proxy. Speaker type is missing for 88,103 utterances (5.18%). After removing repeated session-level votes, we retained 58,876 justice-case vote records, including 764 unavailable or unclear labels that must be excluded from binary prediction.

## Next steps

We will normalize the extension's string-encoded timestamps and vote dictionaries, integrate its utterance features, and validate question-to-side attribution. We will inspect unmatched cases and identify remote hearings using actual argument dates and hearing formats. Next, we will build the Spark pipeline and compare models using case features, argument features, and both. Evaluation will use chronological splits that keep each case's sessions and votes together. Predictor selection will exclude information available only after the decision. Teammate access to S3 remains to be tested.

## Data sources

[ConvoKit corpus documentation](https://convokit.cornell.edu/documentation/supreme.html) · [Extension data repository](https://github.com/jeeyonkang/Supreme-Court-Dataset-Extended) · [SCDB 2024 Release 01](https://scdb.la.psu.edu/data/2024-release-01/)
