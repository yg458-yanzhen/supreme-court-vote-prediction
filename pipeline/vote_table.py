"""Fix #3: build the justice-case table starting from votes, not from who spoke.

notebooks/01_eda.ipynb built its speaking table from justices who spoke and then attached
votes, which silently drops every justice who voted but said nothing (about 25% of valid
votes). Here the vote labels are the base: argument features are left-joined onto them,
missing features become 0, and is_silent marks justices with no utterances in the case.
Utterances from unidentified speakers (speaker_type 'U') can't be credited to a justice,
so they are counted per case instead of being dropped without a trace.

Run after pipeline.labels:  python -m pipeline.vote_table [--data-root data] [--out-root data/processed]
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.common import (assert_unique, base_arg_parser, get_spark, paths_from_args, read_utterances,
                             write_by_term)

JUSTICE_FEATURES = ["n_utterances", "n_words", "n_question_marks", "n_sessions_spoken"]
# Post-decision fields used to derive the label. They stay in vote_labels for auditing but
# are kept out of the modeling table so they can't be picked up as features by mistake.
LABEL_INGREDIENTS = ["party_winning", "majority", "scdb_vote_code"]


def add_text_counts(utterances: DataFrame) -> DataFrame:
    text = F.trim("text")
    return (utterances
            .withColumn("n_words", F.when(text == "", 0).otherwise(F.size(F.split(text, r"\s+"))))
            .withColumn("n_question_marks", F.length("text") - F.length(F.regexp_replace("text", r"\?", ""))))


def justice_case_features(utterances: DataFrame) -> DataFrame:
    """Speaking counts per (case, justice) from turns identified as a justice's."""
    return (add_text_counts(utterances).where(F.col("speaker_type") == "J")
            .groupBy("case_id", F.col("speaker").alias("convokit_id"))
            .agg(F.count("*").alias("n_utterances"),
                 F.sum("n_words").alias("n_words"),
                 F.sum("n_question_marks").alias("n_question_marks"),
                 F.countDistinct("conversation_id").alias("n_sessions_spoken")))


def case_speaker_coverage(utterances: DataFrame) -> DataFrame:
    """Per case: sessions, total utterances, and utterances with no identified speaker type."""
    return (utterances.groupBy("case_id")
            .agg(F.countDistinct("conversation_id").alias("case_n_sessions"),
                 F.count("*").alias("case_n_utterances"),
                 F.sum(F.when(F.col("speaker_type") == "U", 1).otherwise(0)).alias("case_n_unknown_speaker_utterances"))
            .withColumn("case_unknown_speaker_share",
                        F.round(F.col("case_n_unknown_speaker_utterances") / F.col("case_n_utterances"), 4)))


def build_justice_case_table(labels: DataFrame, utterances: DataFrame) -> DataFrame:
    table = (labels.drop(*LABEL_INGREDIENTS)
             .join(justice_case_features(utterances), ["case_id", "convokit_id"], "left")
             .join(case_speaker_coverage(utterances), "case_id", "left")
             .fillna(0, subset=JUSTICE_FEATURES)
             .withColumn("is_silent", F.col("n_utterances") == 0))
    assert_unique(table, ["case_id", "scdb_justice"], "justice-case table")
    return table


def speakers_without_labels(labels: DataFrame, utterances: DataFrame) -> DataFrame:
    """Justices who spoke in a case but have no SCDB vote row for it (recusals, ID mismatches)."""
    return justice_case_features(utterances).join(labels.select("case_id", "convokit_id"),
                                                  ["case_id", "convokit_id"], "left_anti")


def main() -> None:
    args = base_arg_parser(__doc__.splitlines()[0]).parse_args()
    paths = paths_from_args(args)
    spark = get_spark("scotus-vote-table")

    labels = spark.read.parquet(paths.out("vote_labels")).cache()
    utterances = read_utterances(spark, paths).cache()
    table = build_justice_case_table(labels, utterances).cache()

    n_labels, n_table = labels.count(), table.count()
    if n_labels != n_table:
        raise AssertionError(f"row count changed: {n_labels} labels -> {n_table} table rows")
    write_by_term(table, paths.out("justice_case"))

    valid = table.where("vote_petitioner IS NOT NULL")
    n_valid, n_silent = valid.count(), valid.where("is_silent").count()
    print(f"\n== Rows: {n_table} (same as label table); valid votes: {n_valid}")
    print(f"Valid votes from justices who never spoke in the case: {n_silent} ({n_silent / max(n_valid, 1):.1%})."
          " The old speaker-first join would have dropped these.")
    print("== Silent share of valid votes by term")
    (valid.groupBy("term").agg(F.count("*").alias("votes"), F.round(F.avg(F.col("is_silent").cast("int")), 3).alias("silent_share"))
     .orderBy("term").show(100, truncate=False))
    print("== Most silent justices (valid votes, no utterances)")
    (valid.groupBy("convokit_id").agg(F.count("*").alias("votes"), F.sum(F.col("is_silent").cast("int")).alias("silent"))
     .withColumn("silent_share", F.round(F.col("silent") / F.col("votes"), 3)).orderBy(F.desc("silent")).show(8, truncate=False))
    print("== Unknown-speaker utterances per case")
    (table.select("case_id", "case_n_unknown_speaker_utterances", "case_unknown_speaker_share").distinct()
     .agg(F.count("*").alias("cases"),
          F.sum(F.when(F.col("case_n_unknown_speaker_utterances") > 0, 1).otherwise(0)).alias("cases_with_unknown"),
          F.sum("case_n_unknown_speaker_utterances").alias("unknown_utterances"),
          F.max("case_unknown_speaker_share").alias("max_share")).show(truncate=False))
    orphans = speakers_without_labels(labels, utterances)
    print(f"== Justice speaking rows with no SCDB vote row: {orphans.count()}")
    orphans.groupBy("convokit_id").count().orderBy(F.desc("count")).show(10, truncate=False)
    print(f"Wrote {paths.out('justice_case')}")


if __name__ == "__main__":
    main()
