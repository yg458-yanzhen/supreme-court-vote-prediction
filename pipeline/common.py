"""Shared Spark session, data paths, raw readers, and checks.

Paths work for a local folder (default ``data/``, laid out as in the README) or an
S3 prefix such as ``s3a://dsan6000-supreme-court-yg458/raw``.
"""
from __future__ import annotations

import argparse
import csv
import io
import os
import pkgutil
import sys
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

REPO_ROOT = Path(__file__).resolve().parent.parent

# The original ConvoKit release covers terms 1955-2019; the Oyez-scraped extension
# adds 2020-2023. The extension's own 2019 folder is skipped so 2019 is not counted twice.
EXTENSION_YEARS = (2020, 2021, 2022, 2023)


@dataclass(frozen=True)
class Paths:
    data_root: str
    out_root: str

    def _join(self, *parts: str) -> str:
        return "/".join([self.data_root.rstrip("/"), *parts])

    @property
    def scdb_justice(self) -> str:
        return self._join("scdb", "SCDB_2024_01_justiceCentered_Docket.csv")

    @property
    def scdb_case(self) -> str:
        return self._join("scdb", "SCDB_2024_01_caseCentered_Docket.csv")

    @property
    def case_metadata(self) -> str:
        return self._join("supplemental", "case-metadata", "cases.jsonl")

    @property
    def original_utterances(self) -> str:
        return self._join("supreme-corpus", "utterances.jsonl")

    def extension_utterances(self, year: int) -> str:
        return self._join("supplemental", f"supreme-{year}", "utterances.jsonl")

    def out(self, name: str) -> str:
        return "/".join([self.out_root.rstrip("/"), name])


def base_arg_parser(description: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--data-root", default=str(REPO_ROOT / "data"),
                        help="Folder or s3a:// prefix holding scdb/, supreme-corpus/, supplemental/")
    parser.add_argument("--out-root", default=None,
                        help="Where Parquet outputs go (default: <data-root>/processed)")
    parser.add_argument("--scdb-encoding", default="UTF-8",
                        help="SCDB CSV encoding. The official 2024_01 files are UTF-8.")
    return parser


def paths_from_args(args: argparse.Namespace) -> Paths:
    out_root = args.out_root or "/".join([args.data_root.rstrip("/"), "processed"])
    return Paths(data_root=args.data_root, out_root=out_root)


def use_current_python_for_local_workers() -> None:
    """Run as `python -m ...` (no spark-submit), Spark starts workers with whatever `python3`
    is on PATH, which may be a different version than this venv. spark-submit sets
    PYSPARK_GATEWAY_PORT and the cluster's own Python config, so it is left alone."""
    if "PYSPARK_GATEWAY_PORT" not in os.environ:
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


# Same SQL behavior on Spark 3.5 (laptops) and Spark 4.x (the class cluster). Spark 4 turns ANSI mode on
# by default, which makes casting an empty SCDB cell ('') to a number an error instead of null.
SPARK_SQL_SETTINGS = {"spark.sql.session.timeZone": "UTC", "spark.sql.ansi.enabled": "false"}


def get_spark(app_name: str) -> SparkSession:
    use_current_python_for_local_workers()
    builder = SparkSession.builder.appName(app_name)
    for key, value in SPARK_SQL_SETTINGS.items():
        builder = builder.config(key, value)
    if "PYSPARK_GATEWAY_PORT" not in os.environ:
        # Launched with `python -m` on a laptop: the default 1 GB driver heap is too small for the
        # full corpus. On a cluster, spark-submit / the cluster config sets memory instead.
        builder = builder.config("spark.driver.memory", os.environ.get("SCOTUS_DRIVER_MEMORY", "6g"))
    spark = builder.getOrCreate()
    if spark.sparkContext.master.startswith("local"):
        spark.conf.set("spark.sql.shuffle.partitions", "8")
    return spark


def read_scdb(spark: SparkSession, path: str, encoding: str) -> DataFrame:
    return (spark.read.option("header", True).option("encoding", encoding)
            .option("multiLine", True).option("escape", '"').csv(path))


def read_justice_map(spark: SparkSession) -> DataFrame:
    """SCDB justice code -> ConvoKit speaker ID, from pipeline/justice_map.csv.

    Read with pkgutil so it also works when the package is shipped to a cluster as a
    zip (spark-submit --py-files pipeline.zip), where there is no repo folder on disk."""
    text = pkgutil.get_data("pipeline", "justice_map.csv").decode("utf-8")
    rows = [(int(r["scdb_justice"]), r["scdb_justice_name"], r["convokit_id"]) for r in csv.DictReader(io.StringIO(text))]
    schema = "scdb_justice int, scdb_justice_name string, convokit_id string"
    return spark.createDataFrame(rows, schema)


# Reading every meta field as a string lets one schema cover both releases: the original
# stores start_times as JSON arrays and side as numbers, the extension stores them as
# strings like "[0.155]" and "1". Spark returns the raw JSON text for non-string values.
_UTTERANCE_SCHEMA = T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("conversation_id", T.StringType()),
    T.StructField("speaker", T.StringType()),
    T.StructField("text", T.StringType()),
    T.StructField("meta", T.StructType([
        T.StructField("case_id", T.StringType()),
        T.StructField("speaker_type", T.StringType()),
        T.StructField("side", T.StringType()),
        T.StructField("start_times", T.StringType()),
        T.StructField("stop_times", T.StringType()),
    ])),
])


def read_utterances(spark: SparkSession, paths: Paths, extension_years=EXTENSION_YEARS) -> DataFrame:
    """Both releases in one normalized table.

    speaker_type: 'J', 'A', or 'U' (the original uses null for unknown, the extension 'U').
    side: int or null (the extension uses '' for none).
    """
    sources = [("original", paths.original_utterances)]
    sources += [(f"extension-{y}", paths.extension_utterances(y)) for y in extension_years]
    frames = [spark.read.schema(_UTTERANCE_SCHEMA).json(p).withColumn("release", F.lit(name)) for name, p in sources]
    raw = frames[0]
    for frame in frames[1:]:
        raw = raw.unionByName(frame)
    speaker_type = F.col("meta.speaker_type")
    return raw.select(
        "release",
        F.col("id").alias("utterance_id"),
        "conversation_id",
        F.col("meta.case_id").alias("case_id"),
        "speaker",
        F.when(speaker_type.isin("J", "A"), speaker_type).otherwise(F.lit("U")).alias("speaker_type"),
        F.when(F.trim(F.col("meta.side")) == "", None)
         .otherwise(F.col("meta.side").cast("double").cast("int")).alias("side"),
        F.coalesce(F.col("text"), F.lit("")).alias("text"),
        F.from_json("meta.start_times", "array<double>").alias("start_times"),
        F.from_json("meta.stop_times", "array<double>").alias("stop_times"),
    )


def write_by_term(df: DataFrame, path: str) -> None:
    """Write a table partitioned by term with ONE file per term.

    Without the repartition, each of Spark's shuffle partitions writes its own file into every term
    folder (up to 200 x 69 files). On S3 each file's commit is a copy, done one at a time, so a
    13,000-file write spent 30+ minutes committing on the class cluster."""
    df.repartition("term").write.mode("overwrite").partitionBy("term").parquet(path)


def write_small(df: DataFrame, path: str) -> None:
    """Write a small table (a few MB) as a single file, for the same reason as write_by_term."""
    df.coalesce(1).write.mode("overwrite").parquet(path)


def assert_unique(df: DataFrame, cols: list[str], name: str) -> None:
    dupes = df.groupBy(*cols).count().filter("count > 1").count()
    if dupes:
        raise AssertionError(f"{name}: {dupes} duplicate keys on {cols}")
