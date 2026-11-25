"""Fix #2: build vote labels from SCDB for every term, not from ConvoKit's votes_side.

The 2020-2023 extension sets win_side = -1 whenever the respondent won (partyWinning == 0
is treated as missing), which turns every vote in those cases into -1. SCDB itself is
correct and covers 1946-2023, so labels come from SCDB's justice-centered docket file:

    vote_petitioner = 1  if (partyWinning == 1 and majority == 2) or (partyWinning == 0 and majority == 1)
    vote_petitioner = 0  if (partyWinning == 1 and majority == 1) or (partyWinning == 0 and majority == 2)
    null otherwise, with label_status saying why.

majority: 2 = voted with the majority, 1 = dissent. partyWinning: 1 = petitioner won,
0 = respondent won, 2 = unclear. ConvoKit's own votes_side (1955-2019, from cases.jsonl)
is kept only as a cross-check.

Run:  python -m pipeline.labels [--data-root data] [--out-root data/processed]
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.common import (Paths, assert_unique, base_arg_parser, get_spark, paths_from_args,
                             read_justice_map, read_scdb, read_utterances)


def _int(col: str):
    return F.col(col).cast("double").cast("int")


def scdb_vote_labels(justice_votes: DataFrame, justice_map: DataFrame) -> DataFrame:
    """One row per (docketId, justice) with a petitioner-vote label and its status."""
    pw, maj, vote = _int("partyWinning"), _int("majority"), _int("vote")
    status = (F.when(maj.isNull(), "no_vote_recorded")
               .when(vote == 8, "equally_divided")
               .when(pw.isNull() | ~pw.isin(0, 1), "winner_unclear")
               .when(maj.isin(1, 2), "valid")
               .otherwise("other"))
    labels = justice_votes.select(
        _int("term").alias("term"),
        "caseId",
        "docketId",
        _int("justice").alias("scdb_justice"),
        pw.alias("party_winning"),
        maj.alias("majority"),
        vote.alias("scdb_vote_code"),
        status.alias("label_status"),
    ).withColumn(
        "vote_petitioner",
        F.when(F.col("label_status") == "valid",
               F.when((F.col("party_winning") == 1) == (F.col("majority") == 2), 1).otherwise(0)),
    )
    return labels.join(justice_map, "scdb_justice", "left")


def read_case_metadata(spark: SparkSession, paths: Paths) -> DataFrame:
    # An explicit schema avoids inferring one struct field per advocate name.
    schema = "id string, scdb_docket_id string, win_side double, votes_side map<string,double>"
    return spark.read.schema(schema).json(paths.case_metadata)


def build_case_map(utterances: DataFrame, case_meta: DataFrame, scdb_cases: DataFrame) -> DataFrame:
    """ConvoKit case_id -> SCDB docketId. Same rules as notebooks/02_scdb_eda.ipynb:
    explicit scdb_docket_id first, then an exact (term, docket) match when that key is unique in SCDB."""
    inventory = (utterances.select("release", "case_id").where(F.col("case_id").isNotNull()).distinct()
                 .withColumn("case_id_year", F.regexp_extract("case_id", r"^(\d{4})_", 1).cast("int"))
                 .withColumn("normalized_docket", F.lower(F.trim(F.regexp_extract("case_id", r"^\d{4}_(.+)$", 1)))))
    assert_unique(inventory, ["case_id"], "case inventory (a case_id appears in two releases)")

    explicit = (case_meta.select(F.col("id").alias("case_id"),
                                 F.nullif(F.trim("scdb_docket_id"), F.lit("")).alias("explicit_docket_id"))
                .where(F.col("explicit_docket_id").isNotNull()).distinct())
    ambiguous_ids = explicit.groupBy("case_id").count().where("count > 1").select("case_id")
    explicit = explicit.join(ambiguous_ids, "case_id", "left_anti")

    keys = scdb_cases.select(_int("term").alias("case_id_year"),
                             F.lower(F.trim("docket")).alias("normalized_docket"),
                             F.col("docketId").alias("fallback_docket_id"))
    unique_keys = (keys.groupBy("case_id_year", "normalized_docket").count().where("count = 1")
                   .drop("count").join(keys, ["case_id_year", "normalized_docket"]))

    scdb_dockets = scdb_cases.select(F.col("docketId").alias("scdb_docket_id"))
    mapped = (inventory.join(explicit, "case_id", "left")
              .join(unique_keys, ["case_id_year", "normalized_docket"], "left")
              .withColumn("candidate", F.coalesce("explicit_docket_id", "fallback_docket_id"))
              .join(scdb_dockets.withColumnRenamed("scdb_docket_id", "candidate").withColumn("in_scdb", F.lit(True)),
                    "candidate", "left"))
    method = (F.when(F.col("in_scdb").isNull(), "unmatched")
               .when(F.col("explicit_docket_id").isNotNull(), "explicit_metadata_id")
               .otherwise("exact_term_and_docket"))
    case_map = mapped.select(
        "release", "case_id", F.col("case_id_year").alias("term"),
        F.when(F.col("in_scdb"), F.col("candidate")).alias("scdb_docket_id"),
        method.alias("match_method"),
    )
    assert_unique(case_map, ["case_id"], "case map")
    shared = (case_map.where(F.col("scdb_docket_id").isNotNull())
              .groupBy("scdb_docket_id").count().where("count > 1").count())
    if shared:
        raise AssertionError(f"case map: {shared} SCDB dockets are claimed by more than one ConvoKit case")
    return case_map


def build_label_table(case_map: DataFrame, scdb_labels: DataFrame) -> DataFrame:
    """One row per (ConvoKit case, justice) for every matched case with a transcript."""
    labels = (case_map.where(F.col("scdb_docket_id").isNotNull())
              .join(scdb_labels.drop("term").withColumnRenamed("docketId", "scdb_docket_id"), "scdb_docket_id")
              .select("case_id", "release", "term", "scdb_docket_id", "caseId", "scdb_justice",
                      "scdb_justice_name", "convokit_id", "party_winning", "majority", "scdb_vote_code",
                      "label_status", "vote_petitioner"))
    unmapped = labels.where(F.col("convokit_id").isNull()).count()
    if unmapped:
        raise AssertionError(f"{unmapped} label rows have a justice missing from pipeline/justice_map.csv")
    assert_unique(labels, ["case_id", "scdb_justice"], "label table")
    return labels


def convokit_crosscheck(case_meta: DataFrame, labels: DataFrame) -> DataFrame:
    """Compare SCDB-derived labels with ConvoKit's original votes_side (1955-2019 only)."""
    ck = (case_meta.select(F.col("id").alias("case_id"), F.explode("votes_side").alias("convokit_id", "ck_vote"))
          .withColumn("ck_vote", F.col("ck_vote").cast("int")))
    joined = labels.join(ck, ["case_id", "convokit_id"], "inner")
    outcome = (F.when(F.col("vote_petitioner").isNotNull() & F.col("ck_vote").isin(0, 1),
                      F.when(F.col("vote_petitioner") == F.col("ck_vote"), "both valid, agree").otherwise("both valid, DISAGREE"))
                .when(F.col("vote_petitioner").isNotNull(), "SCDB valid, ConvoKit -1")
                .when(F.col("ck_vote").isin(0, 1), "ConvoKit valid, SCDB null")
                .otherwise("both missing"))
    return joined.groupBy(outcome.alias("comparison")).count().orderBy(F.desc("count"))


def main() -> None:
    args = base_arg_parser(__doc__.splitlines()[0]).parse_args()
    paths = paths_from_args(args)
    spark = get_spark("scotus-labels")

    utterances = read_utterances(spark, paths)
    case_meta = read_case_metadata(spark, paths)
    scdb_cases = read_scdb(spark, paths.scdb_case, args.scdb_encoding)
    scdb_justice = read_scdb(spark, paths.scdb_justice, args.scdb_encoding)

    case_map = build_case_map(utterances, case_meta, scdb_cases).cache()
    labels = build_label_table(case_map, scdb_vote_labels(scdb_justice, read_justice_map(spark))).cache()

    case_map.write.mode("overwrite").parquet(paths.out("case_map"))
    labels.write.mode("overwrite").partitionBy("term").parquet(paths.out("vote_labels"))

    print("\n== Case map: match method by release")
    case_map.groupBy("release").pivot("match_method").count().orderBy("release").show(truncate=False)
    print("== Label status")
    labels.groupBy("label_status").count().orderBy(F.desc("count")).show(truncate=False)
    print("== Valid labels by term (petitioner share)")
    (labels.where("vote_petitioner IS NOT NULL").groupBy("term")
     .agg(F.countDistinct("case_id").alias("cases"), F.count("*").alias("votes"),
          F.round(F.avg("vote_petitioner"), 3).alias("petitioner_share"))
     .orderBy("term").show(100, truncate=False))
    print("== Cross-check against ConvoKit votes_side (1955-2019)")
    convokit_crosscheck(case_meta, labels).show(truncate=False)
    print(f"Wrote {paths.out('case_map')} and {paths.out('vote_labels')}")


if __name__ == "__main__":
    main()
