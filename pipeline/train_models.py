"""Train and evaluate Models A, B and C with Spark MLlib on the modeling table.

- A = case facts + justice history, B = oral-argument behavior, C = both (all plus "context" flags),
  using the portable column lists from pipeline/feature_catalog.py.
- Two model families: logistic regression and gradient-boosted trees.
- Time-based evaluation, no test year ever used for fitting or tuning:
    tune on   train <= 1999, validate 2000-2009   (pick settings by validation AUC)
    refit on  1980-2009, test once on 2010-2023
- Every fitted step (category indexers, missing-value imputation, scaling) is inside the MLlib Pipeline,
  so it is fit on training years only. Missing-value indicators are row-wise, so nothing is learned.
- Robustness: A and C again without the opinion-coded fields (issue area, law type).
- Baselines on the test years: always predict the petitioner, and "votes against the side questioned
  more" (question_diff). Uncertainty for C - A: bootstrap that resamples whole cases, since votes in the
  same case are not independent.

Writes to <out-root>/models/: metrics, bootstrap, feature_importance, test_predictions (by term).
Run after pipeline.modeling_table:  python -m pipeline.train_models [--data-root data] [--out-root data/processed]
"""
from __future__ import annotations

import itertools
import time

import numpy as np
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.common import base_arg_parser, get_spark, paths_from_args, write_by_term, write_small
from pipeline.feature_catalog import FEATURES, MODEL_A_COLUMNS, MODEL_B_COLUMNS, MODEL_C_COLUMNS

FIRST_TERM = 1980          # before 1980 too many lawyers have an unknown side (see the EDA)
LAST_TUNE_TERM = 1999      # tuning: fit <= 1999, validate 2000-2009
LAST_TRAIN_TERM = 2009     # final: fit 1980-2009, test 2010-2023
SEED = 6000
MODEL_SETS = {"A": MODEL_A_COLUMNS, "B": MODEL_B_COLUMNS, "C": MODEL_C_COLUMNS}
# Robustness check: the same A and C without fields SCDB codes from the opinion (issue area, law type).
# Logistic regression only (it beat the trees on every set).
WITHOUT_OPINION_CODED = {f"{name}_no_opinion": [c for c in MODEL_SETS[name] if not FEATURES[c].opinion_coded]
                         for name in ("A", "C")}
GRIDS = {
    "logistic": [{"regParam": r, "elasticNetParam": e} for r, e in itertools.product([0.001, 0.01, 0.1], [0.0, 0.5])],
    "gbt": [{"maxDepth": d, "maxIter": 60} for d in (3, 5)],
}


# ---- data preparation -------------------------------------------------------------------------

def temporal_split(table: DataFrame, last_train_term: int, first_test_term: int) -> tuple[DataFrame, DataFrame]:
    train = table.where(F.col("term") <= last_train_term)
    test = table.where(F.col("term") >= first_test_term)
    shared = train.select("case_id").intersect(test.select("case_id")).count()
    if shared:
        raise AssertionError(f"{shared} cases appear in both train and test")
    return train, test


def feature_spec(train: DataFrame, columns: list[str]) -> tuple[list[str], list[str], list[str]]:
    """(categorical, numeric, missing-indicator) column names, dropping columns empty in training."""
    non_null = train.select([F.count(F.col(c)).alias(c) for c in columns]).first().asDict()
    n_train = train.count()
    usable = [c for c in columns if non_null[c] > 0]
    categorical = [c for c in usable if FEATURES[c].kind == "categorical"]
    numeric = [c for c in usable if FEATURES[c].kind != "categorical"]
    indicators = [f"{c}_missing" for c in numeric if non_null[c] < n_train]
    return categorical, numeric, indicators


def add_numeric_and_indicators(df: DataFrame, numeric: list[str]) -> DataFrame:
    """Cast numeric features to double and add a 0/1 missing flag per numeric feature (row-wise)."""
    return df.select("*", *[F.col(c).isNull().cast("double").alias(f"{c}_missing") for c in numeric]) \
             .select(*[F.col(c).cast("double").alias(c) if c in numeric else F.col(c) for c in df.columns],
                     *[f"{c}_missing" for c in numeric])


def build_pipeline(family: str, categorical: list[str], numeric: list[str], indicators: list[str], params: dict) -> Pipeline:
    indexed = [f"{c}_index" for c in categorical]
    imputed = [f"{c}_imputed" for c in numeric]
    stages = [StringIndexer(inputCols=categorical, outputCols=indexed, handleInvalid="keep")] if categorical else []
    stages.append(Imputer(inputCols=numeric, outputCols=imputed, strategy="median"))
    if family == "logistic":
        onehot = [f"{c}_onehot" for c in categorical]
        if categorical:
            stages.append(OneHotEncoder(inputCols=indexed, outputCols=onehot, handleInvalid="keep"))
        stages += [VectorAssembler(inputCols=imputed + indicators + onehot, outputCol="raw_features"),
                   StandardScaler(inputCol="raw_features", outputCol="features", withMean=False, withStd=True),
                   LogisticRegression(labelCol="label", featuresCol="features", maxIter=200, **params)]
    else:
        stages += [VectorAssembler(inputCols=imputed + indicators + indexed, outputCol="features"),
                   GBTClassifier(labelCol="label", featuresCol="features", stepSize=0.1, subsamplingRate=0.8,
                                 maxBins=64, seed=SEED, **params)]
    return Pipeline(stages=stages)


# ---- evaluation helpers (pure numpy, tested in tests/test_models.py) ----------------------------

def auc_numpy(y: np.ndarray, score: np.ndarray) -> float:
    """Area under the ROC curve via ranks (tied scores share their average rank)."""
    _, group, counts = np.unique(score, return_inverse=True, return_counts=True)
    last_rank = np.cumsum(counts)
    ranks = ((last_rank - counts + 1 + last_rank) / 2)[group]
    positives = y == 1
    n_pos, n_neg = positives.sum(), (~positives).sum()
    return float((ranks[positives].sum() - n_pos * (n_pos + 1) / 2) / (n_pos * n_neg))


def questioned_more_rule(question_diff: np.ndarray) -> np.ndarray:
    """Predict a vote AGAINST the side asked more questions; ties go to the petitioner (the majority)."""
    return np.where(question_diff > 0, 0, 1)


def bootstrap_by_case(case_ids: np.ndarray, y: np.ndarray, p_base: np.ndarray, p_full: np.ndarray,
                      n_draws: int = 1000, seed: int = SEED) -> dict:
    """Bootstrap the accuracy and AUC gain of p_full over p_base, resampling whole cases."""
    rng = np.random.default_rng(seed)
    cases, inverse = np.unique(case_ids, return_inverse=True)
    rows_by_case = [np.flatnonzero(inverse == k) for k in range(len(cases))]
    acc_gain, auc_gain = [], []
    for _ in range(n_draws):
        rows = np.concatenate([rows_by_case[k] for k in rng.integers(0, len(cases), len(cases))])
        yy = y[rows]
        acc_gain.append(((p_full[rows] > 0.5) == yy).mean() - ((p_base[rows] > 0.5) == yy).mean())
        auc_gain.append(auc_numpy(yy, p_full[rows]) - auc_numpy(yy, p_base[rows]))
    summary = {}
    for name, draws, point in [("accuracy_gain", acc_gain, ((p_full > 0.5) == y).mean() - ((p_base > 0.5) == y).mean()),
                               ("auc_gain", auc_gain, auc_numpy(y, p_full) - auc_numpy(y, p_base))]:
        summary[name] = {"estimate": float(point), "ci_low": float(np.percentile(draws, 2.5)),
                         "ci_high": float(np.percentile(draws, 97.5))}
    summary["cases"], summary["votes"], summary["draws"] = len(cases), len(y), n_draws
    return summary


# ---- training ---------------------------------------------------------------------------------

def evaluate(predictions: DataFrame) -> dict:
    auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="probability",
                                        metricName="areaUnderROC").evaluate(predictions)
    accuracy = predictions.select(F.avg((F.col("prediction") == F.col("label")).cast("double"))).first()[0]
    return {"auc": auc, "accuracy": accuracy}


def main() -> None:
    args = base_arg_parser(__doc__.splitlines()[0]).parse_args()
    paths = paths_from_args(args)
    spark = get_spark("scotus-train-models")
    started = time.time()

    table = (spark.read.parquet(paths.out("modeling_table"))
                  .where(F.col("vote_petitioner").isNotNull() & (F.col("term") >= FIRST_TERM))
                  .withColumn("label", F.col("vote_petitioner").cast("double")))
    train, test = temporal_split(table, LAST_TRAIN_TERM, LAST_TRAIN_TERM + 1)
    tune_fit, tune_valid = temporal_split(train, LAST_TUNE_TERM, LAST_TUNE_TERM + 1)

    keys = ["case_id", "scdb_justice", "convokit_id", "term", "label", "question_diff"]
    test_predictions = test.select(*keys).cache()
    metrics, importance_rows = [], []
    for model_set, columns in {**MODEL_SETS, **WITHOUT_OPINION_CODED}.items():
        categorical, numeric, indicators = feature_spec(train, columns)
        prepare = lambda df: add_numeric_and_indicators(df.select(*(set(keys) | set(columns))), numeric)
        fit_df, valid_df = prepare(tune_fit).cache(), prepare(tune_valid).cache()
        train_df, test_df = prepare(train).cache(), prepare(test).cache()
        families = {"logistic": GRIDS["logistic"]} if model_set in WITHOUT_OPINION_CODED else GRIDS
        for family, grid in families.items():
            tuned = []
            for params in grid:
                model = build_pipeline(family, categorical, numeric, indicators, params).fit(fit_df)
                tuned.append((evaluate(model.transform(valid_df))["auc"], params))
            best_valid_auc, best_params = max(tuned, key=lambda pair: pair[0])
            final = build_pipeline(family, categorical, numeric, indicators, best_params).fit(train_df)
            scored = final.transform(test_df)
            result = evaluate(scored)
            metrics.append({"model": model_set, "family": family, "n_features": len(categorical) + len(numeric),
                            "best_params": str(best_params), "validation_auc": best_valid_auc,
                            "test_auc": result["auc"], "test_accuracy": result["accuracy"],
                            "train_votes": train_df.count(), "test_votes": test_df.count()})
            print(f"{model_set} {family:8s} validation AUC {best_valid_auc:.3f} -> test AUC {result['auc']:.3f}, "
                  f"accuracy {result['accuracy']:.3f}  {best_params}", flush=True)
            probability = scored.select("case_id", "scdb_justice",
                                        vector_to_array("probability")[1].alias(f"p_{family}_{model_set}"))
            test_predictions = test_predictions.join(probability, ["case_id", "scdb_justice"])
            if family == "gbt" and model_set == "C":
                names = [f"{c}_imputed" for c in numeric] + indicators + [f"{c}_index" for c in categorical]
                weights = final.stages[-1].featureImportances.toArray()
                importance_rows = sorted(({"feature": n.removesuffix("_imputed").removesuffix("_index"), "importance": float(w)}
                                          for n, w in zip(names, weights)), key=lambda r: -r["importance"])
        for frame in (fit_df, valid_df, train_df, test_df):
            frame.unpersist()

    # Baselines and the case-level bootstrap on the (small) test predictions
    local = test_predictions.toPandas()
    y = local["label"].to_numpy().astype(int)
    metrics.append({"model": "baseline", "family": "always petitioner", "test_accuracy": float(y.mean()), "test_auc": 0.5})
    rule = questioned_more_rule(local["question_diff"].to_numpy())
    metrics.append({"model": "baseline", "family": "questioned-more side loses", "test_accuracy": float((rule == y).mean()),
                    "test_auc": auc_numpy(y, -local["question_diff"].to_numpy().astype(float))})
    bootstrap_rows = []
    for family in GRIDS:
        comparisons = [("A", "C"), ("A", "B"), ("B", "C")]
        if family == "logistic":
            comparisons.append(("A_no_opinion", "C_no_opinion"))
        for base, full in comparisons:
            result = bootstrap_by_case(local["case_id"].to_numpy(), y, local[f"p_{family}_{base}"].to_numpy(),
                                       local[f"p_{family}_{full}"].to_numpy())
            for metric in ("accuracy_gain", "auc_gain"):
                bootstrap_rows.append({"family": family, "comparison": f"{full} - {base}", "metric": metric,
                                       **result[metric], "cases": result["cases"], "votes": result["votes"]})

    out = paths.out("models")
    metric_fields = ["model", "family", "n_features", "best_params", "validation_auc", "test_auc", "test_accuracy",
                     "train_votes", "test_votes"]
    metrics_table = spark.createDataFrame(
        [tuple(m.get(f) for f in metric_fields) for m in metrics],
        "model string, family string, n_features int, best_params string, validation_auc double, test_auc double, "
        "test_accuracy double, train_votes long, test_votes long")
    write_small(metrics_table, f"{out}/metrics")
    write_small(spark.createDataFrame(bootstrap_rows), f"{out}/bootstrap")
    write_small(spark.createDataFrame(importance_rows), f"{out}/feature_importance_gbt_C")
    write_by_term(test_predictions, f"{out}/test_predictions")

    print(f"\n== Test years {LAST_TRAIN_TERM + 1}-2023 ({len(y):,} votes, {local['case_id'].nunique():,} cases); "
          f"trained on {FIRST_TERM}-{LAST_TRAIN_TERM}")
    for m in metrics:
        print(f"  {m['model']:12s} {m['family']:28s} accuracy {m['test_accuracy']:.3f}   AUC {m['test_auc']:.3f}")
    print("== Gain from adding argument behavior, bootstrapped by case (95% interval)")
    for b in bootstrap_rows:
        print(f"  {b['family']:8s} {b['comparison']}  {b['metric']:13s} {b['estimate']:+.3f}  [{b['ci_low']:+.3f}, {b['ci_high']:+.3f}]")
    print("== Top 10 features in GBT model C")
    for row in importance_rows[:10]:
        print(f"  {row['feature']:44s} {row['importance']:.3f}")
    print(f"Wrote {out}/ in {time.time() - started:.0f}s")


if __name__ == "__main__":
    main()
