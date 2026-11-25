"""Model A features: pre-decision case facts from SCDB, and each justice's record in earlier terms.

Only SCDB fields known before the decision are read (see pipeline/feature_catalog.py). Justice
history is built with windows that end at the *previous* term, so a justice's votes in the term
being predicted never feed their own features.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pipeline.labels import scdb_vote_labels

US_PARTY_CODE = 27  # verified: petitioner/respondent code for "United States v. ..." / "... v. United States"
TWO_MINUTE_RULE_START = "2019-10-01"
TURN_TAKING_START = "2020-05-04"
REMOTE_END = "2021-09-30"


def _int(column: str):
    return F.col(column).cast("double").cast("int")


def _category(column: str):
    return F.coalesce(F.col(column).cast("string"), F.lit("missing"))


def _flag(condition):
    return F.coalesce(condition.cast("int"), F.lit(0))


def _lc_direction():
    """Lower-court decision direction as a name (SCDB lcDispositionDirection 1/2/3)."""
    return (F.when(_int("lcDispositionDirection") == 1, "conservative")
             .when(_int("lcDispositionDirection") == 2, "liberal")
             .when(_int("lcDispositionDirection") == 3, "unspecified")
             .otherwise("missing"))


def build_case_features(scdb_cases: DataFrame, case_map: DataFrame) -> DataFrame:
    """One row per matched ConvoKit case with pre-decision SCDB facts and argument-format flags."""
    dockets_per_case = scdb_cases.groupBy("caseId").agg(F.count("*").alias("consolidated_dockets"))
    argued_on = F.to_date("dateArgument", "M/d/yyyy")
    facts = scdb_cases.join(dockets_per_case, "caseId").select(
        F.col("docketId").alias("scdb_docket_id"),
        _category("naturalCourt").alias("natural_court"),
        _category("petitioner").alias("petitioner_type"),
        _category("respondent").alias("respondent_type"),
        _flag(_int("petitioner") == US_PARTY_CODE).alias("petitioner_is_us"),
        _flag(_int("respondent") == US_PARTY_CODE).alias("respondent_is_us"),
        _category("jurisdiction").alias("jurisdiction"),
        _category("certReason").alias("cert_reason"),
        _category("caseOrigin").alias("case_origin"),
        _category("caseSource").alias("case_source"),
        _category("lcDisposition").alias("lc_disposition"),
        _lc_direction().alias("lc_direction"),
        _flag(_int("lcDisagreement") == 1).alias("lc_disagreement"),
        _flag(_int("threeJudgeFdc") == 1).alias("three_judge_court"),
        _flag(F.col("adminAction").isNotNull()).alias("admin_action_reviewed"),
        _flag(F.col("dateRearg").isNotNull()).alias("argued_twice"),
        F.month(argued_on).alias("argument_month"),
        F.col("consolidated_dockets").cast("int").alias("consolidated_dockets"),
        _category("issueArea").alias("issue_area"),
        _category("lawType").alias("law_type"),
        _flag(argued_on >= F.lit(TWO_MINUTE_RULE_START).cast("date")).alias("two_minute_rule"),
        _flag(argued_on >= F.lit(TURN_TAKING_START).cast("date")).alias("turn_taking_format"),
        _flag(argued_on.between(F.lit(TURN_TAKING_START).cast("date"), F.lit(REMOTE_END).cast("date"))).alias("remote_argument"),
    )
    return (case_map.where(F.col("scdb_docket_id").isNotNull())
                    .select("case_id", "scdb_docket_id")
                    .join(facts, "scdb_docket_id"))


def _expanding_before(partition_cols: list[str]):
    """All earlier rows (earlier terms) of the same partition, excluding the current term."""
    return Window.partitionBy(*partition_cols).orderBy("term").rowsBetween(Window.unboundedPreceding, -1)


def _share(numerator, denominator):
    return F.when(denominator > 0, numerator / denominator)


RECENT_TERMS = 3
SHRINKAGE_CASES = 20  # pseudo-cases pulling a rare category's win rate toward the Court-wide rate
PRIOR_RATE_DIMENSIONS = {  # feature suffix: SCDB column (pre-decision)
    "case_source": "caseSource",
    "petitioner_type": "petitioner",
    "respondent_type": "respondent",
    "cert_reason": "certReason",
    "issue_area": "issueArea",
}


def build_prior_outcome_rates(scdb_cases: DataFrame) -> dict[str, DataFrame]:
    """For each dimension: (category, term, prior_petitioner_win_rate_<dimension>).

    The rate uses only cases decided in earlier terms, shrunk toward the Court-wide rate of those
    earlier terms: (wins + 20 * court_rate) / (cases + 20). A leak-free, time-portable stand-in for
    raw codes with hundreds of categories."""
    decided = scdb_cases.where(_int("partyWinning").isin(0, 1)).withColumn("won", (_int("partyWinning") == 1).cast("int"))
    court = decided.groupBy(_int("term").alias("term")).agg(F.sum("won").alias("wins"), F.count("*").alias("cases"))
    court_before = Window.orderBy("term").rowsBetween(Window.unboundedPreceding, -1)
    court_rate = court.select("term", (F.sum("wins").over(court_before) / F.sum("cases").over(court_before)).alias("court_rate"))
    rates = {}
    for suffix, column in PRIOR_RATE_DIMENSIONS.items():
        per_term = decided.groupBy(_category(column).alias("category"), _int("term").alias("term")).agg(
            F.sum("won").alias("wins"), F.count("*").alias("cases"))
        before = _expanding_before(["category"])
        # every (category, term) the pipeline might ask for: categories x all terms, so a category
        # absent in a term still gets its history
        grid = per_term.select("category").distinct().crossJoin(court.select("term"))
        history = (grid.join(per_term, ["category", "term"], "left").fillna(0, subset=["wins", "cases"])
                       .select("category", "term", F.sum("wins").over(before).alias("prior_wins"),
                               F.sum("cases").over(before).alias("prior_cases"))
                       .join(court_rate, "term")
                       .select("category", "term",
                               ((F.coalesce("prior_wins", F.lit(0)) + SHRINKAGE_CASES * F.col("court_rate"))
                                / (F.coalesce("prior_cases", F.lit(0)) + SHRINKAGE_CASES)).alias(f"prior_petitioner_win_rate_{suffix}")))
        rates[suffix] = history
    return rates


def build_justice_history(scdb_justice: DataFrame, justice_map: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame, DataFrame]:
    """Returns (per justice x term, per justice x issue area x term, per justice x lower-court direction
    x term, per term) history tables."""
    votes = (scdb_vote_labels(scdb_justice, justice_map)
             .join(scdb_justice.select("docketId", _int("justice").alias("scdb_justice"),
                                       _int("direction").alias("direction"), _category("issueArea").alias("issue_area"),
                                       _lc_direction().alias("lc_direction")),
                   ["docketId", "scdb_justice"]))
    counts = [
        F.sum(F.when(F.col("direction") == 2, 1).otherwise(0)).alias("liberal_votes"),
        F.sum(F.when(F.col("direction").isin(1, 2), 1).otherwise(0)).alias("directional_votes"),
        F.sum(F.when(F.col("majority") == 2, 1).otherwise(0)).alias("majority_votes"),
        F.sum(F.when(F.col("majority").isin(1, 2), 1).otherwise(0)).alias("participating_votes"),
        F.sum(F.when(F.col("vote_petitioner") == 1, 1).otherwise(0)).alias("petitioner_votes"),
        F.sum(F.when(F.col("vote_petitioner").isNotNull(), 1).otherwise(0)).alias("labeled_votes"),
    ]

    per_term = votes.groupBy("scdb_justice", "term").agg(*counts)
    before = _expanding_before(["scdb_justice"])
    recent = Window.partitionBy("scdb_justice").orderBy("term").rowsBetween(-RECENT_TERMS, -1)
    prior = lambda column: F.coalesce(F.sum(column).over(before), F.lit(0))
    justice_history = per_term.select(
        "scdb_justice", "term",
        F.count("term").over(before).alias("justice_terms_served"),
        prior("participating_votes").alias("justice_prior_votes"),
        _share(prior("liberal_votes"), prior("directional_votes")).alias("justice_prior_liberal_share"),
        _share(F.sum("liberal_votes").over(recent), F.sum("directional_votes").over(recent)).alias("justice_recent_liberal_share"),
        _share(prior("petitioner_votes"), prior("labeled_votes")).alias("justice_prior_petitioner_share"),
        _share(prior("majority_votes"), prior("participating_votes")).alias("justice_prior_majority_share"),
    )

    per_lc_term = votes.groupBy("scdb_justice", "lc_direction", "term").agg(*counts)
    before_same_lc = _expanding_before(["scdb_justice", "lc_direction"])
    justice_lc_history = per_lc_term.select(
        "scdb_justice", "lc_direction", "term",
        _share(F.sum("petitioner_votes").over(before_same_lc), F.sum("labeled_votes").over(before_same_lc))
         .alias("justice_prior_petitioner_share_same_lc_direction"),
    )

    per_issue_term = votes.groupBy("scdb_justice", "issue_area", "term").agg(*counts)
    before_in_issue = _expanding_before(["scdb_justice", "issue_area"])
    justice_issue_history = per_issue_term.select(
        "scdb_justice", "issue_area", "term",
        _share(F.sum("liberal_votes").over(before_in_issue), F.sum("directional_votes").over(before_in_issue))
         .alias("justice_prior_liberal_share_in_issue_area"),
    )

    per_court_term = votes.groupBy("term").agg(
        _share(F.sum(F.when(F.col("vote_petitioner") == 1, 1).otherwise(0)),
               F.sum(F.when(F.col("vote_petitioner").isNotNull(), 1).otherwise(0))).alias("petitioner_share"))
    court_history = per_court_term.select(
        "term", F.lag("petitioner_share").over(Window.orderBy("term")).alias("court_prior_term_petitioner_share"))
    return justice_history, justice_issue_history, justice_lc_history, court_history
