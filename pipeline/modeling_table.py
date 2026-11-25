"""Build every feature table and the modeling table: one row per justice x case.

Writes to --out-root (local folder or S3 prefix):
- case_features            one row per case: pre-decision SCDB facts and argument-format flags
- justice_history          one row per justice x term: record in earlier terms only
- justice_issue_history    one row per justice x issue area x term
- justice_lc_history       one row per justice x lower-court direction x term
- court_history            one row per term: previous term's petitioner share
- prior_outcome_rates_*    one row per category x term: petitioner win rate in earlier terms
- argument_features        one row per justice x case: what the justice did at argument
- case_argument_features   one row per case: bench totals, lawyer airtime, data quality
- modeling_table           all of the above joined to the label, partitioned by term. Its columns are
                           exactly pipeline/feature_catalog.py; post-decision fields are refused.

Run after pipeline.labels and pipeline.utterances:
    python -m pipeline.modeling_table [--data-root data] [--out-root data/processed]
"""
from __future__ import annotations

from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.argument_features import case_argument_features, justice_argument_features, turns_in_context
from pipeline.case_features import build_case_features, build_justice_history, build_prior_outcome_rates
from pipeline.common import (assert_unique, base_arg_parser, get_spark, paths_from_args, read_justice_map,
                             read_scdb)
from pipeline.feature_catalog import FEATURES, check_columns


def _share(numerator, denominator):
    return F.when(denominator > 0, numerator / denominator)


def build_modeling_table(labels: DataFrame, case_features: DataFrame, justice_history: DataFrame,
                         justice_issue_history: DataFrame, justice_lc_history: DataFrame, court_history: DataFrame,
                         prior_outcome_rates: dict[str, DataFrame], justice_args: DataFrame, case_args: DataFrame) -> DataFrame:
    lower_court_sign = (F.when(F.col("lc_direction") == "conservative", 1)
                         .when(F.col("lc_direction") == "liberal", -1).otherwise(0))
    joined = (labels.select("case_id", "scdb_docket_id", "term", "scdb_justice", "convokit_id", "release",
                            "vote_petitioner", "label_status")
                    .join(case_features.drop("scdb_docket_id"), "case_id", "left")
                    .join(justice_history, ["scdb_justice", "term"], "left")
                    .join(justice_issue_history, ["scdb_justice", "issue_area", "term"], "left")
                    .join(justice_lc_history, ["scdb_justice", "lc_direction", "term"], "left")
                    .join(court_history, "term", "left")
                    .join(justice_args, ["case_id", "convokit_id"], "left")
                    .join(case_args, "case_id", "left")
                    .withColumn("justice_id", F.col("scdb_justice").cast("string"))
                    .withColumn("oyez_scrape_source", (F.col("release") != "original").cast("int"))
                    .withColumn("bench_talk_share", _share(F.col("words"), F.col("bench_words")))
                    .withColumn("others_word_share_to_petitioner",
                                _share(F.col("bench_words_to_petitioner") - F.col("words_to_petitioner"),
                                       F.col("bench_words_to_petitioner") + F.col("bench_words_to_respondent")
                                       - F.col("words_to_petitioner") - F.col("words_to_respondent")))
                    .withColumn("others_question_diff", F.col("bench_question_diff") - F.col("question_diff"))
                    .withColumn("others_interruption_diff", F.col("bench_interruption_diff") - F.col("interruption_diff"))
                    .withColumn("ideology_vs_lower_court", (F.col("justice_prior_liberal_share") - 0.5) * lower_court_sign))
    for dimension, rates in prior_outcome_rates.items():
        joined = joined.join(rates.withColumnRenamed("category", dimension), [dimension, "term"], "left")
    table = joined.select(*FEATURES)
    check_columns(table.columns)
    return table


def feature_auc(table: DataFrame, feature: str) -> float:
    scored = table.select(F.col(feature).cast("double").alias("score"),
                          F.col("vote_petitioner").cast("double").alias("label")).dropna()
    return BinaryClassificationEvaluator(rawPredictionCol="score", labelCol="label",
                                         metricName="areaUnderROC").evaluate(scored)


def main() -> None:
    args = base_arg_parser(__doc__.splitlines()[0]).parse_args()
    paths = paths_from_args(args)
    spark = get_spark("scotus-modeling-table")

    labels = spark.read.parquet(paths.out("vote_labels")).cache()
    case_map = spark.read.parquet(paths.out("case_map"))
    utterances = spark.read.parquet(paths.out("utterances"))
    scdb_cases = read_scdb(spark, paths.scdb_case, args.scdb_encoding)
    scdb_justice = read_scdb(spark, paths.scdb_justice, args.scdb_encoding)

    case_features = build_case_features(scdb_cases, case_map).cache()
    justice_history, justice_issue_history, justice_lc_history, court_history = build_justice_history(scdb_justice, read_justice_map(spark))
    prior_outcome_rates = build_prior_outcome_rates(scdb_cases)
    turns = turns_in_context(utterances).cache()
    justice_args = justice_argument_features(turns, labels).cache()
    case_args = case_argument_features(turns, justice_args).cache()
    table = build_modeling_table(labels, case_features, justice_history, justice_issue_history, justice_lc_history,
                                 court_history, prior_outcome_rates, justice_args, case_args).cache()

    n_labels, n_rows = labels.count(), table.count()
    if n_labels != n_rows:
        raise AssertionError(f"row count changed: {n_labels} labels -> {n_rows} modeling rows")
    assert_unique(table, ["case_id", "scdb_justice"], "modeling table")

    outputs = {"case_features": case_features, "justice_history": justice_history,
               "justice_issue_history": justice_issue_history, "justice_lc_history": justice_lc_history,
               "court_history": court_history, "argument_features": justice_args, "case_argument_features": case_args,
               **{f"prior_outcome_rates_{dimension}": rates for dimension, rates in prior_outcome_rates.items()}}
    for name, frame in outputs.items():
        frame.write.mode("overwrite").parquet(paths.out(name))
    table.write.mode("overwrite").partitionBy("term").parquet(paths.out("modeling_table"))

    valid = table.where("vote_petitioner IS NOT NULL")
    modern = valid.where("term >= 1980").cache()
    print(f"\n== modeling_table: {n_rows:,} rows, {len(table.columns)} columns; {valid.count():,} valid votes; "
          f"{modern.count():,} from 1980 on")
    print("== Missing share of key features (valid votes, 1980 on)")
    key_features = ["justice_prior_liberal_share", "ideology_vs_lower_court", "lc_direction", "word_share_to_petitioner",
                    "first_question_delay_diff_s", "lawyer_airtime_diff", "others_word_share_to_petitioner"]
    modern.select([F.round(F.avg(F.col(c).isNull().cast("double")), 3).alias(c) for c in key_features]).show(truncate=False)
    print("== Single-feature AUC vs vote for the petitioner (1980 on; 0.5 = no signal)")
    for feature in ["ideology_vs_lower_court", "justice_prior_petitioner_share_same_lc_direction",
                    "prior_petitioner_win_rate_case_source", "prior_petitioner_win_rate_petitioner_type", "petitioner_is_us",
                    "word_share_to_petitioner", "interruption_diff", "question_diff", "lawyer_airtime_diff",
                    "first_question_delay_diff_s", "others_word_share_to_petitioner", "leading_questions_diff"]:
        print(f"  {feature:36s} {feature_auc(modern, feature):.3f}")
    print(f"Wrote {', '.join(list(outputs) + ['modeling_table'])} under {paths.out_root}")


if __name__ == "__main__":
    main()
