"""Save every utterance from both releases (1955-2023) as one clean Parquet table.

Spark does the heavy parsing once, and the EDA (Polars locally, Spark on the cluster)
reads the result. Per utterance:
- order inside its session: `section` and `turn`, parsed from IDs like `13127__0_005`
- `n_words`, `n_question_marks`
- `ends_with_dash` / `starts_with_dash`: the transcript's cut-off markers ("--"), used for
  interruptions. Timestamp overlap is useless here: in both sources every turn starts at
  exactly the previous turn's stop time.
- `duration_s`: talk time summed over segments with stop > start. About 60 utterances per
  term have a final segment that ends at 0.0, which would otherwise subtract an hour.

Run:  python -m pipeline.utterances [--data-root data] [--out-root data/processed]
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.common import base_arg_parser, get_spark, paths_from_args, read_utterances
from pipeline.vote_table import add_text_counts

_ID_ORDER = r"__(\d+)_(\d+)$"


def clean_utterances(utterances: DataFrame) -> DataFrame:
    segment_lengths = F.zip_with("start_times", "stop_times", lambda start, stop: stop - start)
    trimmed = F.trim("text")
    return (add_text_counts(utterances)
            .withColumn("term", F.regexp_extract("case_id", r"^(\d{4})_", 1).cast("int"))
            .withColumn("section", F.regexp_extract("utterance_id", _ID_ORDER, 1).cast("int"))
            .withColumn("turn", F.regexp_extract("utterance_id", _ID_ORDER, 2).cast("int"))
            .withColumn("ends_with_dash", trimmed.rlike("(--|—)$"))
            .withColumn("starts_with_dash", trimmed.rlike("^(--|—)"))
            .withColumn("start_s", F.element_at("start_times", 1))
            .withColumn("stop_s", F.element_at("stop_times", -1))
            .withColumn("duration_s", F.aggregate(F.filter(segment_lengths, lambda d: d > 0),
                                                  F.lit(0.0), lambda acc, d: acc + d))
            .withColumn("n_bad_segments", F.size(F.filter(segment_lengths, lambda d: d <= 0)))
            .select("release", "term", "case_id", "conversation_id", "section", "turn", "utterance_id",
                    "speaker", "speaker_type", "side", "text", "n_words", "n_question_marks",
                    "ends_with_dash", "starts_with_dash", "start_s", "stop_s", "duration_s", "n_bad_segments"))


def main() -> None:
    args = base_arg_parser(__doc__.splitlines()[0]).parse_args()
    paths = paths_from_args(args)
    spark = get_spark("scotus-utterances")
    table = clean_utterances(read_utterances(spark, paths)).cache()
    # one file per term (see common.write_by_term), sorted so each session's turns are stored in order
    (table.repartition("term").sortWithinPartitions("conversation_id", "section", "turn")
     .write.mode("overwrite").partitionBy("term").parquet(paths.out("utterances")))
    print("\n== Utterances by release")
    (table.groupBy("release").agg(F.count("*").alias("utterances"), F.countDistinct("case_id").alias("cases"),
                                  F.countDistinct("conversation_id").alias("sessions"),
                                  F.sum("n_bad_segments").alias("bad_segments_dropped"))
     .orderBy("release").show(truncate=False))
    print(f"Wrote {paths.out('utterances')}")


if __name__ == "__main__":
    main()
