"""Model B features: what each voting justice did during oral argument, plus the rest of the bench.

Spark port of notebooks/04_walkthrough.ipynb sections 4-5, built on processed/utterances:
- A `section` is one lawyer's time at the podium, so every justice turn knows which side it was aimed
  at: the side of that section's lawyer (1 petitioner, 0 respondent; amicus / unknown sections have none).
- The main argument is each side's first section in a session (the rebuttal comes later and is short).
- Interruption = speaker change where the previous turn ends in "--", the new turn doesn't resume with
  "--", has more than 2 words, and doesn't hand the floor back ("go ahead"). Timestamps can't be used.
- The Chief Justice's procedural lines ("We'll hear argument next...", "The case is submitted",
  "Justice Thomas?") are dropped from every justice feature: they sit in the petitioner's sections and
  would otherwise look like attention to the petitioner.
- Only justices who voted in the case count (future justices who argued as lawyers are tagged `J`).
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

PROCEDURAL_PATTERN = (r"(we'll hear argument|we will hear argument|hear argument (first|next|this|now)|case is submitted"
                      r"|thank you,? (counsel|mr\.?|ms\.?|mrs\.?|general)|you may proceed|whenever you're ready"
                      r"|for rebuttal|minutes? remaining|^\s*justice [a-z]+[.?]?\s*$)")
SHORT_HANDOFF_PATTERN = r"^\W*(thank you|justice [a-z]+)"
YIELD_PATTERN = r"^(no,?\s*)?(please\s*)?(go ahead|finish|continue)"
TEXT_MARKERS = {
    "hypotheticals": r"\b(suppose|hypothetical|imagine|what if)\b",
    "leading_questions": r"\b(isn't it|isn't that|aren't you|don't you|doesn't it|wouldn't you|wouldn't it)\b",
    "asks_to_concede": r"\bconced(e|es|ed|ing)\b",
    "laughter": r"\[(laughter|laughs|general ?laughter\.?)\]",
    "addressed_by_name": r"^\W*(mr|ms|mrs)\.? [a-z]",
}
COUNT_COLUMNS = ["turns", "words", "questions", "words_to_petitioner", "words_to_respondent",
                 "questions_to_petitioner", "questions_to_respondent", "interruptions_of_petitioner",
                 "interruptions_of_respondent", "interruptions_of_justices", "spoke_in_petitioner_section",
                 "spoke_in_respondent_section"] + [f"{m}_{side}" for m in TEXT_MARKERS for side in ("to_petitioner", "to_respondent")]


def _count_if(condition):
    return F.sum(F.when(condition, 1).otherwise(0)).cast("long")


def _sum_if(column: str, condition):
    return F.sum(F.when(condition, F.col(column)).otherwise(0)).cast("long")


def _share(numerator, denominator):
    return F.when(denominator > 0, numerator / denominator)


def section_sides(utterances: DataFrame) -> DataFrame:
    """conversation_id, section, section_side ('petitioner' / 'respondent') from the section's lawyer."""
    lawyer_turns = utterances.where((F.col("speaker_type") == "A") & F.col("side").isin(0, 1))
    by_side = lawyer_turns.groupBy("conversation_id", "section", "side").count()
    most_common = Window.partitionBy("conversation_id", "section").orderBy(F.desc("count"), F.asc("side"))
    return (by_side.withColumn("rank", F.row_number().over(most_common)).where("rank = 1")
                   .select("conversation_id", "section",
                           F.when(F.col("side") == 1, "petitioner").otherwise("respondent").alias("section_side")))


def turns_in_context(utterances: DataFrame) -> DataFrame:
    """Every turn with its section's side, main-argument flag, previous speaker, and filters."""
    sides = section_sides(utterances)
    main_sections = (sides.groupBy("conversation_id", "section_side").agg(F.min("section").alias("section"))
                          .select("conversation_id", "section", F.lit(True).alias("is_main_argument")))
    in_order = Window.partitionBy("conversation_id").orderBy("section", "turn")
    in_section = Window.partitionBy("conversation_id", "section")
    lowercase_text = F.lower("text")
    # Text is only needed for a few yes/no flags, so they're computed here and the text is dropped:
    # that keeps the cached turn table small (1.78M turns of full text don't fit a default heap).
    needed = utterances.select("case_id", "conversation_id", "section", "turn", "speaker", "speaker_type", "side",
                               "n_words", "n_question_marks", "ends_with_dash", "starts_with_dash", "start_s",
                               "duration_s", "n_bad_segments", lowercase_text.alias("lowercase_text"))
    return (needed.join(sides, ["conversation_id", "section"], "left")
                      .join(main_sections, ["conversation_id", "section"], "left")
                      .withColumn("is_main_argument", F.coalesce("is_main_argument", F.lit(False)))
                      .withColumn("previous_speaker", F.lag("speaker").over(in_order))
                      .withColumn("previous_speaker_type", F.lag("speaker_type").over(in_order))
                      .withColumn("previous_was_cut_off", F.lag("ends_with_dash").over(in_order))
                      .withColumn("section_start_s", F.min("start_s").over(in_section))
                      .withColumn("yields_floor", F.substring("lowercase_text", 1, 30).rlike(YIELD_PATTERN))
                      .withColumn("is_interruption", F.coalesce(
                          (F.col("speaker") != F.col("previous_speaker")) & F.col("previous_was_cut_off")
                          & ~F.col("starts_with_dash") & (F.col("n_words") > 2) & ~F.col("yields_floor"), F.lit(False)))
                      .withColumn("is_procedural", (F.col("speaker_type") == "J") & (
                          F.col("lowercase_text").rlike(PROCEDURAL_PATTERN)
                          | ((F.col("n_words") <= 8) & F.col("lowercase_text").rlike(SHORT_HANDOFF_PATTERN))))
                      .select("*", *[F.col("lowercase_text").rlike(pattern).alias(f"has_{name}") for name, pattern in TEXT_MARKERS.items()])
                      .drop("lowercase_text"))


def justice_argument_features(turns: DataFrame, voters: DataFrame) -> DataFrame:
    """One row per (case_id, convokit_id) in `voters`, including justices who never spoke."""
    to_petitioner = F.col("section_side") == "petitioner"
    to_respondent = F.col("section_side") == "respondent"
    cut_off_lawyer = F.col("is_interruption") & (F.col("previous_speaker_type") == "A")
    bench_turns = (turns.where((F.col("speaker_type") == "J") & ~F.col("is_procedural"))
                        .join(voters.select("case_id", F.col("convokit_id").alias("speaker")).distinct(), ["case_id", "speaker"]))

    marker_counts = []
    for name in TEXT_MARKERS:
        has_marker = F.col(f"has_{name}")
        marker_counts += [_count_if(has_marker & to_petitioner).alias(f"{name}_to_petitioner"),
                          _count_if(has_marker & to_respondent).alias(f"{name}_to_respondent")]
    talk = bench_turns.groupBy("case_id", "speaker").agg(
        F.count("*").alias("turns"),
        F.sum("n_words").cast("long").alias("words"),
        F.sum("n_question_marks").cast("long").alias("questions"),
        _sum_if("n_words", to_petitioner).alias("words_to_petitioner"),
        _sum_if("n_words", to_respondent).alias("words_to_respondent"),
        _sum_if("n_question_marks", to_petitioner).alias("questions_to_petitioner"),
        _sum_if("n_question_marks", to_respondent).alias("questions_to_respondent"),
        _count_if(cut_off_lawyer & to_petitioner).alias("interruptions_of_petitioner"),
        _count_if(cut_off_lawyer & to_respondent).alias("interruptions_of_respondent"),
        _count_if(F.col("is_interruption") & (F.col("previous_speaker_type") == "J")).alias("interruptions_of_justices"),
        _count_if(to_petitioner).alias("spoke_in_petitioner_section"),
        _count_if(to_respondent).alias("spoke_in_respondent_section"),
        *marker_counts,
    )
    delays = (bench_turns.where(F.col("is_main_argument") & F.col("section_side").isNotNull())
                         .groupBy("case_id", "speaker", "conversation_id", "section_side")
                         .agg((F.min("start_s") - F.min("section_start_s")).alias("delay_s"))
                         .groupBy("case_id", "speaker").agg(
                             F.avg(F.when(to_petitioner, F.col("delay_s"))).alias("first_question_delay_petitioner_s"),
                             F.avg(F.when(to_respondent, F.col("delay_s"))).alias("first_question_delay_respondent_s")))

    features = (voters.select("case_id", "convokit_id").distinct()
                      .join(talk.withColumnRenamed("speaker", "convokit_id"), ["case_id", "convokit_id"], "left")
                      .join(delays.withColumnRenamed("speaker", "convokit_id"), ["case_id", "convokit_id"], "left")
                      .fillna(0, subset=COUNT_COLUMNS))
    marker_diffs = [(F.col(f"{m}_to_petitioner") - F.col(f"{m}_to_respondent")).alias(f"{m}_diff") for m in TEXT_MARKERS]
    return features.select(
        "case_id", "convokit_id", *COUNT_COLUMNS,
        "first_question_delay_petitioner_s", "first_question_delay_respondent_s",
        (F.col("turns") == 0).cast("int").alias("is_silent"),
        ((F.col("spoke_in_petitioner_section") > 0) & (F.col("spoke_in_respondent_section") > 0)).cast("int").alias("spoke_to_both_sides"),
        _share(F.col("words_to_petitioner"), F.col("words_to_petitioner") + F.col("words_to_respondent")).alias("word_share_to_petitioner"),
        (F.col("questions_to_petitioner") - F.col("questions_to_respondent")).alias("question_diff"),
        _share(F.col("questions_to_petitioner"), F.col("questions_to_petitioner") + F.col("questions_to_respondent")).alias("question_share_to_petitioner"),
        (F.col("interruptions_of_petitioner") - F.col("interruptions_of_respondent")).alias("interruption_diff"),
        (F.col("first_question_delay_petitioner_s") - F.col("first_question_delay_respondent_s")).alias("first_question_delay_diff_s"),
        _share(100 * F.col("questions"), F.col("words")).alias("questions_per_100_words"),
        _share(F.col("words"), F.col("turns")).alias("words_per_turn"),
        *marker_diffs,
    )


def case_argument_features(turns: DataFrame, justice_features: DataFrame) -> DataFrame:
    """One row per case: bench totals (for 'rest of the bench' features), lawyer airtime, data quality."""
    bench = justice_features.groupBy("case_id").agg(
        F.sum("words").alias("bench_words"),
        F.max("words").alias("top_justice_words"),
        F.sum((F.col("words") > 0).cast("int")).alias("n_justices_spoke"),
        F.sum("words_to_petitioner").alias("bench_words_to_petitioner"),
        F.sum("words_to_respondent").alias("bench_words_to_respondent"),
        F.sum("question_diff").alias("bench_question_diff"),
        F.sum("interruption_diff").alias("bench_interruption_diff"),
    )
    kept = turns.where(~F.col("is_procedural"))
    airtime = (kept.where(F.col("is_main_argument") & F.col("section_side").isNotNull())
                   .groupBy("case_id", "conversation_id", "section", "section_side")
                   .agg(_share(F.sum(F.when(F.col("speaker_type") == "A", F.col("n_words")).otherwise(0)),
                               F.sum("n_words")).alias("lawyer_word_share"))
                   .groupBy("case_id").agg(
                       F.avg(F.when(F.col("section_side") == "petitioner", F.col("lawyer_word_share"))).alias("lawyer_airtime_petitioner"),
                       F.avg(F.when(F.col("section_side") == "respondent", F.col("lawyer_word_share"))).alias("lawyer_airtime_respondent")))
    is_lawyer = F.col("speaker_type") == "A"
    quality = turns.groupBy("case_id").agg(
        F.avg((F.col("speaker_type") == "U").cast("double")).alias("inaudible_share"),
        _share(_count_if(is_lawyer & ~F.coalesce(F.col("side").isin(0, 1, 2), F.lit(False))), _count_if(is_lawyer)).alias("unknown_side_share"),
        F.avg((F.col("n_bad_segments") > 0).cast("double")).alias("broken_timestamp_share"),
        _share(_count_if((F.col("speaker_type") == "J") & F.col("section_side").isNotNull()),
               _count_if(F.col("speaker_type") == "J")).alias("known_side_share"),
        (F.sum("duration_s") / 60).alias("argument_minutes"),
    )
    return (bench.join(airtime, "case_id", "left").join(quality, "case_id", "left")
                 .withColumn("lawyer_airtime_diff", F.col("lawyer_airtime_petitioner") - F.col("lawyer_airtime_respondent"))
                 .withColumn("top_justice_share", _share(F.col("top_justice_words"), F.col("bench_words"))))
