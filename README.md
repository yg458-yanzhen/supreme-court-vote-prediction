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

In VS Code, install the Microsoft Python and Jupyter extensions. Open `notebooks/01_eda.ipynb`, click **Select Kernel**, and select the repository's `.venv` Python interpreter. Run cells from the top.

The default dataset is `supreme-corpus`, downloaded directly through ConvoKit into the ignored local `data/` directory. This lets the team start EDA without AWS credentials. Inspect observed year coverage and record it in the report. Loading the full corpus and pandas tables needs sufficient RAM. If memory is insufficient, process yearly releases separately and combine aggregates. `supreme-2019` can be used as a temporary smoke test.

The optional `notebooks/02_s3_inspection.ipynb` preserves the earlier S3 workflow. It requires a course S3 URI and working AWS credentials. Keep all credentials outside GitHub.

## Contents

- `notebooks/01_eda.ipynb` downloads the full corpus, checks quality, counts unique justice–case votes, and generates figures.
- `notebooks/02_s3_inspection.ipynb` optionally inventories S3 and inspects a bounded file-order sample.
- `reports/eda_report.md` is an unfilled report outline. Replace its prompts with measured results.
- `reports/figures/` receives figures produced by the notebook.

## Interpretation

The default notebook targets all records in the full corpus. Verify observed year coverage and distinguish observed counts from documentation estimates. No EDA findings have been generated yet. The optional S3 notebook uses a bounded file-order sample whose year and case distribution may be uneven.

Question marks are a proxy for questions. Speaker changes alone do not establish interruptions. Justice questions must be linked to lawyer sides through validated transcript context. Vote labels are counted once per justice and case, with conflicting, missing, and ambiguous labels reported separately. When modeling, keep all votes and argument sessions from one case in the same split and remove fields available only after the decision.

## Sources

- Dataset documentation: https://convokit.cornell.edu/documentation/supreme.html
- Course project: https://jjacobs.me/dsan6000/final-project/

The current starter runs local EDA with pandas. The planned distributed Spark pipeline will be developed for the cluster milestone.
