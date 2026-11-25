"""Small hand-built cases for the label rule (fix #2) and the vote-first join (fix #3).

Run:  python -m pytest tests -q
"""
import json

import pytest
from pyspark.sql import SparkSession

from pipeline.common import SPARK_SQL_SETTINGS, Paths, read_justice_map, read_utterances, use_current_python_for_local_workers
from pipeline.labels import build_case_map, build_label_table, scdb_vote_labels
from pipeline.utterances import clean_utterances
from pipeline.vote_table import build_justice_case_table


@pytest.fixture(scope="session")
def spark():
    use_current_python_for_local_workers()
    session = (SparkSession.builder.master("local[2]").appName("tests")
               .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    for key, value in SPARK_SQL_SETTINGS.items():
        session.conf.set(key, value)
    yield session
    session.stop()


def _scdb_justice_rows(spark, rows):
    cols = "term string, caseId string, docketId string, justice string, partyWinning string, majority string, vote string"
    return spark.createDataFrame(rows, cols)


def test_label_rule_covers_respondent_wins(spark):
    rows = [
        # partyWinning, majority -> expected vote_petitioner
        ("2020", "2020-001", "2020-001-01", "111", "1", "2", "1"),   # petitioner won, in majority -> 1
        ("2020", "2020-001", "2020-001-01", "108", "1", "1", "2"),   # petitioner won, dissent -> 0
        ("2020", "2020-002", "2020-002-01", "111", "0", "2", "1"),   # respondent won, in majority -> 0
        ("2020", "2020-002", "2020-002-01", "108", "0", "1", "2"),   # respondent won, dissent -> 1
        ("2020", "2020-003", "2020-003-01", "111", "2", "2", "1"),   # winner unclear -> null
        ("2020", "2020-004", "2020-004-01", "111", "1", "", ""),     # did not participate -> null
        ("2020", "2020-005", "2020-005-01", "111", "1", "2", "8"),   # equally divided -> null
    ]
    out = {(r.docketId, r.scdb_justice): (r.vote_petitioner, r.label_status)
           for r in scdb_vote_labels(_scdb_justice_rows(spark, rows), read_justice_map(spark)).collect()}
    assert out[("2020-001-01", 111)] == (1, "valid")
    assert out[("2020-001-01", 108)] == (0, "valid")
    # These two are the cases the extension's partyWinning == 0 bug turned into -1.
    assert out[("2020-002-01", 111)] == (0, "valid")
    assert out[("2020-002-01", 108)] == (1, "valid")
    assert out[("2020-003-01", 111)] == (None, "winner_unclear")
    assert out[("2020-004-01", 111)] == (None, "no_vote_recorded")
    assert out[("2020-005-01", 111)] == (None, "equally_divided")


def _write_jsonl(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in rows))


def test_silent_justice_kept_and_unknown_speakers_counted(spark, tmp_path):
    # Original-release format: arrays and numeric side; null speaker_type for unknown.
    _write_jsonl(tmp_path / "supreme-corpus" / "utterances.jsonl", [
        {"id": "1__0_000", "conversation_id": "1", "speaker": "j__john_g_roberts_jr", "text": "Why is that? And why?",
         "meta": {"case_id": "2019_18-1", "speaker_type": "J", "side": None, "start_times": [0.0], "stop_times": [2.0]}},
        {"id": "1__0_001", "conversation_id": "1", "speaker": "someone", "text": "Inaudible remark?",
         "meta": {"case_id": "2019_18-1", "speaker_type": None, "side": None, "start_times": [2.0], "stop_times": [3.0]}},
    ])
    # Extension format: everything stringified, '' for no side, 'U' for unknown.
    _write_jsonl(tmp_path / "supplemental" / "supreme-2020" / "utterances.jsonl", [
        {"id": "2__1_001", "conversation_id": "2", "speaker": "advocate_x", "text": "May it please the Court.",
         "meta": {"case_id": "2020_19-9", "speaker_type": "A", "side": "1", "start_times": "[0.1]", "stop_times": "[4.0]"}},
    ])
    paths = Paths(data_root=str(tmp_path), out_root=str(tmp_path / "out"))
    utts = read_utterances(spark, paths, extension_years=(2020,))
    assert {r.speaker_type for r in utts.collect()} == {"J", "U", "A"}
    assert [r.start_times for r in utts.where("release = 'extension-2020'").collect()] == [[0.1]]

    scdb_cases = spark.createDataFrame([("2019", "18-1", "2019-001-01"), ("2020", "19-9", "2020-001-01")],
                                       "term string, docket string, docketId string")
    case_meta = spark.createDataFrame([], "id string, scdb_docket_id string, win_side double, votes_side map<string,double>")
    case_map = build_case_map(utts, case_meta, scdb_cases)
    assert {r.case_id: r.match_method for r in case_map.collect()} == {
        "2019_18-1": "exact_term_and_docket", "2020_19-9": "exact_term_and_docket"}

    justice_rows = _scdb_justice_rows(spark, [
        ("2019", "2019-001", "2019-001-01", "111", "1", "2", "1"),  # Roberts spoke
        ("2019", "2019-001", "2019-001-01", "108", "1", "1", "2"),  # Thomas silent
        ("2020", "2020-001", "2020-001-01", "108", "0", "1", "2"),  # respondent win, Thomas dissents -> 1
    ])
    labels = build_label_table(case_map, scdb_vote_labels(justice_rows, read_justice_map(spark)))
    table = {(r.case_id, r.convokit_id): r for r in build_justice_case_table(labels, utts).collect()}

    assert len(table) == 3, "every vote row survives, including justices who never spoke"
    roberts = table[("2019_18-1", "j__john_g_roberts_jr")]
    assert (roberts.n_utterances, roberts.n_words, roberts.n_question_marks, roberts.is_silent) == (1, 5, 2, False)
    thomas = table[("2019_18-1", "j__clarence_thomas")]
    assert (thomas.n_utterances, thomas.is_silent, thomas.vote_petitioner) == (0, True, 0)
    assert thomas.case_n_unknown_speaker_utterances == 1
    assert table[("2020_19-9", "j__clarence_thomas")].vote_petitioner == 1


def test_clean_utterances_order_dashes_and_durations(spark, tmp_path):
    _write_jsonl(tmp_path / "supreme-corpus" / "utterances.jsonl", [
        {"id": "7__2_014", "conversation_id": "7", "speaker": "advocate_a", "text": "That is one --",
         "meta": {"case_id": "2019_18-1", "speaker_type": "A", "side": 1,
                  # second segment ends at 0.0: the broken end-of-section timestamp
                  "start_times": [10.0, 3755.4], "stop_times": [12.5, 0.0]}},
        {"id": "7__2_015", "conversation_id": "7", "speaker": "j__elena_kagan", "text": "-- but why?",
         "meta": {"case_id": "2019_18-1", "speaker_type": "J", "side": None,
                  "start_times": [12.5], "stop_times": [14.0]}},
    ])
    for y in (2020,):
        _write_jsonl(tmp_path / "supplemental" / f"supreme-{y}" / "utterances.jsonl", [])
    paths = Paths(data_root=str(tmp_path), out_root=str(tmp_path / "out"))
    rows = {r.utterance_id: r for r in clean_utterances(read_utterances(spark, paths, extension_years=(2020,))).collect()}
    lawyer, justice = rows["7__2_014"], rows["7__2_015"]
    assert (lawyer.term, lawyer.section, lawyer.turn) == (2019, 2, 14)
    assert lawyer.ends_with_dash and not lawyer.starts_with_dash
    assert justice.starts_with_dash and justice.n_question_marks == 1
    assert lawyer.duration_s == pytest.approx(2.5) and lawyer.n_bad_segments == 1
    assert justice.duration_s == pytest.approx(1.5) and justice.n_bad_segments == 0
