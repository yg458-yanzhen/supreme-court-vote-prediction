# Supreme Court Vote Prediction

DSAN 6000 final project by Sharanya Atluri, Yanzhen Gao, Ishika Gobin, and Sebastian Villalobos.

## Research question

Once case background is known, how much does oral argument behavior improve predictions of each justice's vote?

We plan to link ConvoKit Supreme Court oral arguments with the Supreme Court Database (SCDB). The final modeling unit is one justice's vote in one case.

## Start the EDA

Use Python 3.11 or newer. In a terminal inside this repository, run:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
jupyter lab
```

Open `notebooks/01_eda.ipynb` and follow its cells in order. Enter the course S3 URI in the configuration cell, inspect the inventory, then choose the exact utterance and metadata file keys. Start with a bounded sample to inspect the schema. Increase the limit only after checking memory use.

The notebook uses your AWS SDK default credential chain. In AWS Academy, use the current lab credentials including the session token, or run in the course environment with its existing AWS role. Keep credentials outside this repository. An AccessDenied response can mean the lab session expired or the course role lacks access.

## Contents

- `notebooks/01_eda.ipynb` inventories S3, samples utterances, inspects metadata, and produces initial figures.
- `reports/eda_report.md` is an unfilled report outline. Replace its prompts with measured results.
- `reports/figures/` receives figures produced by the notebook.

## Interpretation

The initial utterance charts describe a bounded, file-order sample and may overrepresent particular years or cases. They must be labeled as sampled. The inventory counts all listed files under the supplied prefix. No EDA findings have been generated yet.

Question marks are a proxy for questions. Speaker changes alone do not establish interruptions. Vote and side codes must be checked against the documentation, and missing or ambiguous codes must be counted separately. When modeling, keep all votes and argument sessions from one case in the same split and remove fields available only after the decision.

## Sources

- Dataset documentation: https://convokit.cornell.edu/documentation/supreme.html
- Course project: https://jjacobs.me/dsan6000/final-project/

The current starter runs local EDA with pandas. The planned distributed Spark pipeline will be developed for the cluster milestone.
