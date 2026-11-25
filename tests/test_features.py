"""Feature pipeline checks: no leakage into justice history, argument features on a hand-worked
transcript, and the modeling-table column guard.

Run:  python -m pytest tests -q
"""
import json

import pytest
from pyspark.sql import SparkSession

from pipeline.argument_features import case_argument_features, justice_argument_features, turns_in_context
from pipeline.case_features import build_justice_history, build_prior_outcome_rates
from pipeline.common import SPARK_SQL_SETTINGS, Paths, read_justice_map, read_utterances, use_current_python_for_local_workers
from pipeline.feature_catalog import FEATURES, check_columns
from pipeline.utterances import clean_utterances


@pytest.fixture(scope="module")
def spark():
    use_current_python_for_local_workers()
    session = (SparkSession.builder.master("local[2]").appName("feature-tests")
               .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    for key, value in SPARK_SQL_SETTINGS.items():
        session.conf.set(key, value)
    yield session


def test_justice_history_only_uses_earlier_terms(spark):
    cols = ("term string, caseId string, docketId string, justice string, partyWinning string, majority string, "
            "vote string, direction string, issueArea string, lcDispositionDirection string")
    rows = [
        # term 2000: justice 111 votes liberal twice, for the petitioner both times (lower court conservative)
        ("2000", "2000-001", "2000-001-01", "111", "1", "2", "1", "2", "1", "1"),
        ("2000", "2000-002", "2000-002-01", "111", "1", "2", "1", "2", "1", "1"),
        # term 2001: conservative twice, for the respondent both times
        ("2001", "2001-001", "2001-001-01", "111", "0", "2", "1", "1", "1", "1"),
        ("2001", "2001-002", "2001-002-01", "111", "0", "2", "1", "1", "1", "1"),
    ]
    history, issue_history, lc_history, court_history = build_justice_history(spark.createDataFrame(rows, cols), read_justice_map(spark))
    by_term = {r.term: r for r in history.collect()}
    assert by_term[2000].justice_terms_served == 0 and by_term[2000].justice_prior_liberal_share is None
    # 2001 sees only 2000: all liberal, all for the petitioner; nothing from 2001's own conservative votes
    assert by_term[2001].justice_terms_served == 1 and by_term[2001].justice_prior_votes == 2
    assert by_term[2001].justice_prior_liberal_share == 1.0
    assert by_term[2001].justice_prior_petitioner_share == 1.0
    assert {r.term: r.justice_prior_liberal_share_in_issue_area for r in issue_history.collect()} == {2000: None, 2001: 1.0}
    assert {r.term: r.court_prior_term_petitioner_share for r in court_history.collect()} == {2000: None, 2001: 1.0}
    assert {r.term: r.justice_prior_petitioner_share_same_lc_direction for r in lc_history.collect()} == {2000: None, 2001: 1.0}
    assert {r.term: r.justice_recent_liberal_share for r in history.collect()} == {2000: None, 2001: 1.0}


def test_prior_win_rates_use_earlier_terms_and_shrink(spark):
    cols = "term string, caseSource string, petitioner string, respondent string, certReason string, issueArea string, partyWinning string"
    rows = [("2000", "X", "1", "1", "1", "1", "1"), ("2000", "X", "1", "1", "1", "1", "1"),   # source X: petitioner won twice
            ("2000", "Y", "1", "1", "1", "1", "0"), ("2000", "Y", "1", "1", "1", "1", "0"),   # source Y: lost twice
            ("2001", "X", "1", "1", "1", "1", "0"), ("2001", "X", "1", "1", "1", "1", "0")]   # 2001 must not leak in
    rates = {(r.category, r.term): r.prior_petitioner_win_rate_case_source
             for r in build_prior_outcome_rates(spark.createDataFrame(rows, cols))["case_source"].collect()}
    # 2001 sees only 2000: Court-wide rate 0.5, shrunk with 20 pseudo-cases
    assert rates[("X", 2001)] == pytest.approx((2 + 20 * 0.5) / (2 + 20))
    assert rates[("Y", 2001)] == pytest.approx((0 + 20 * 0.5) / (2 + 20))
    assert rates[("X", 2000)] is None


def _utterance(conversation, section, turn, speaker, speaker_type, side, text):
    return {"id": f"{conversation}__{section}_{turn:03d}", "conversation_id": conversation, "speaker": speaker, "text": text,
            "meta": {"case_id": "2019_18-1", "speaker_type": speaker_type, "side": side,
                     "start_times": [float(10 * section + turn)], "stop_times": [float(10 * section + turn + 1)]}}


def test_argument_features_on_a_hand_worked_transcript(spark, tmp_path):
    turns = [
        _utterance("1", 0, 0, "j__john_g_roberts_jr", "J", None, "We'll hear argument this morning in Case 18-1."),
        _utterance("1", 0, 1, "pet_lawyer", "A", 1, "Mr. Chief Justice, may it please the Court: the statute is clear --"),
        _utterance("1", 0, 2, "j__elena_kagan", "J", None, "Suppose the statute says otherwise, what then?"),
        _utterance("1", 0, 3, "pet_lawyer", "A", 1, "Then we would still win, Your Honor."),
        _utterance("1", 1, 0, "resp_lawyer", "A", 0, "May it please the Court, the answer is no."),
        _utterance("1", 1, 1, "j__elena_kagan", "J", None, "Isn't it true that you lose?"),
    ]
    path = tmp_path / "supreme-corpus" / "utterances.jsonl"
    path.parent.mkdir(parents=True)
    path.write_text("".join(json.dumps(t) + "\n" for t in turns))
    (tmp_path / "supplemental" / "supreme-2020").mkdir(parents=True)
    (tmp_path / "supplemental" / "supreme-2020" / "utterances.jsonl").write_text("")
    utterances = clean_utterances(read_utterances(spark, Paths(str(tmp_path), str(tmp_path / "out")), extension_years=(2020,)))

    voters = spark.createDataFrame([("2019_18-1", j) for j in ("j__elena_kagan", "j__john_g_roberts_jr", "j__clarence_thomas")],
                                   "case_id string, convokit_id string")
    context = turns_in_context(utterances)
    features = {r.convokit_id: r for r in justice_argument_features(context, voters).collect()}

    kagan = features["j__elena_kagan"]
    assert (kagan.turns, kagan.words_to_petitioner, kagan.words_to_respondent) == (2, 7, 6)
    assert (kagan.question_diff, kagan.interruptions_of_petitioner, kagan.interruption_diff) == (0, 1, 1)
    assert (kagan.hypotheticals_diff, kagan.leading_questions_diff, kagan.spoke_to_both_sides) == (1, -1, 1)
    assert kagan.word_share_to_petitioner == pytest.approx(7 / 13)
    # The Chief's procedural opener is not attention to the petitioner; Thomas never spoke
    assert features["j__john_g_roberts_jr"].is_silent == 1 and features["j__john_g_roberts_jr"].words == 0
    assert features["j__clarence_thomas"].is_silent == 1

    case = case_argument_features(context, justice_argument_features(context, voters)).collect()[0]
    assert case.n_justices_spoke == 1
    # petitioner main argument: lawyer said 13 + 7 words ('--' counts as a token), Kagan 7; procedural opener excluded
    assert case.lawyer_airtime_petitioner == pytest.approx(20 / 27)
    assert case.lawyer_airtime_respondent == pytest.approx(9 / 15)


def test_column_guard_refuses_post_decision_and_unlisted_columns():
    check_columns(list(FEATURES))
    with pytest.raises(AssertionError, match="post-decision"):
        check_columns(list(FEATURES) + ["partyWinning"])
    with pytest.raises(AssertionError, match="missing from"):
        check_columns(list(FEATURES) + ["mystery_feature"])
