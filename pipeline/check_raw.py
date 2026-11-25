"""Check the raw input files before running the pipeline: right place, right size, right encoding.

Every expected value below was measured on the official sources on 2026-11-23:
SCDB 2024 Release 01 (scdb.la.psu.edu), ConvoKit's supreme-corpus and cases.jsonl
(Cornell), and the 2020-2023 extension (github.com/jeeyonkang/Supreme-Court-Dataset-Extended).
Prints one PASS/FAIL line per check and exits with status 1 if anything fails.

Run:  python -m pipeline.check_raw --data-root data
      spark-submit --py-files pipeline.zip pipeline/check_raw.py --data-root s3://BUCKET/raw
"""
from __future__ import annotations

import sys

from pyspark.sql import functions as F

from pipeline.common import EXTENSION_YEARS, base_arg_parser, get_spark, paths_from_args, read_scdb

EXPECTED_SCDB = {
    "case": {"rows": 10_783, "columns": 53},
    "justice": {"rows": 96_577, "columns": 61},
}
SCDB_REQUIRED_COLUMNS = {"term", "docket", "docketId", "caseId", "justice", "partyWinning", "majority", "vote"}
EXPECTED_LINES = {
    "case_metadata": 7_748,
    "original": 1_700_789,
    2020: 13_602,
    2021: 18_041,
    2022: 20_427,
    2023: 22_856,
}


def main() -> None:
    args = base_arg_parser(__doc__.splitlines()[0]).parse_args()
    paths = paths_from_args(args)
    spark = get_spark("scotus-check-raw")
    spark.sparkContext.setLogLevel("ERROR")
    results: list[tuple[str, object, object, bool]] = []

    def check(name: str, expected, actual) -> None:
        results.append((name, expected, actual, expected == actual))

    def nonempty_lines(path: str) -> int:
        return spark.read.text(path).where(F.length(F.trim("value")) > 0).count()

    for kind, path in (("case", paths.scdb_case), ("justice", paths.scdb_justice)):
        # spark.read.text keeps raw bytes without validating them, so decode them explicitly:
        # invalid UTF-8 (e.g. a cp1252 re-encode) turns into U+FFFD. The official files have none.
        decoded = F.decode(F.col("value").cast("binary"), "UTF-8")
        bad = spark.read.text(path).where(decoded.contains("�")).count()
        check(f"SCDB {kind}: lines with non-UTF-8 bytes", 0, bad)
        df = read_scdb(spark, path, args.scdb_encoding)
        check(f"SCDB {kind}: rows", EXPECTED_SCDB[kind]["rows"], df.count())
        check(f"SCDB {kind}: columns", EXPECTED_SCDB[kind]["columns"], len(df.columns))
        missing = sorted(SCDB_REQUIRED_COLUMNS - set(df.columns)) if kind == "justice" else \
            sorted({"term", "docket", "docketId"} - set(df.columns))
        check(f"SCDB {kind}: required columns missing", [], missing)

    check("cases.jsonl: lines", EXPECTED_LINES["case_metadata"], nonempty_lines(paths.case_metadata))
    with_id = (spark.read.schema("id string, scdb_docket_id string").json(paths.case_metadata)
               .where(F.col("scdb_docket_id").isNotNull() & (F.col("scdb_docket_id") != "")).count())
    check("cases.jsonl: cases with scdb_docket_id", 7_693, with_id)

    sources = [("original release utterances.jsonl", paths.original_utterances, EXPECTED_LINES["original"])]
    sources += [(f"extension {y} utterances.jsonl", paths.extension_utterances(y), EXPECTED_LINES[y]) for y in EXTENSION_YEARS]
    for name, path, expected in sources:
        check(f"{name}: lines", expected, nonempty_lines(path))
        no_case = (spark.read.schema("meta struct<case_id: string>").json(path)
                   .where(F.col("meta.case_id").isNull()).count())
        check(f"{name}: rows without a case_id (corrupt JSON)", 0, no_case)

    width = max(len(r[0]) for r in results)
    for name, expected, actual, ok in results:
        print(f"{'PASS' if ok else 'FAIL'}  {name:<{width}}  expected={expected}  actual={actual}")
    failed = sum(not r[3] for r in results)
    print(f"\n{len(results) - failed}/{len(results)} checks passed")
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
