"""The contract for the modeling table: every column, which model may use it, and what it means.

Groups:
- "id"      : keys and bookkeeping, never a feature
- "label"   : the target (vote_petitioner) and its provenance
- "A"       : case facts and justice history, known before oral argument (Model A and C)
- "B"       : oral argument behavior (Model B and C)
- "context" : argument format and data-quality flags, known before the decision (any model)

`opinion_coded=True` marks SCDB fields coded from the opinion (issue area, law type). They describe
the case, are allowed as features, and must be listed as a limitation in the report.

`portable=False` marks columns that can't carry over to later terms: Court periods and justices that
start after the training years, and raw codes with hundreds of rare categories. They stay in the table
for analysis, but the default model column lists (MODEL_A/B/C_COLUMNS) leave them out; the
prior_petitioner_win_rate_* features carry the same information in a form that does carry over.

`build_modeling_table` refuses to write if a column is missing from this catalog or if any
post-decision SCDB field appears (BANNED_SCDB_COLUMNS).
"""
from __future__ import annotations

from dataclasses import dataclass

# SCDB fields only known after the decision. Never allowed in the modeling table.
BANNED_SCDB_COLUMNS = {
    "dateDecision", "decisionType", "decisionDirection", "decisionDirectionDissent", "caseDisposition",
    "caseDispositionUnusual", "partyWinning", "precedentAlteration", "declarationUncon", "voteUnclear",
    "authorityDecision1", "authorityDecision2", "majOpinWriter", "majOpinAssigner", "splitVote", "majVotes",
    "minVotes", "usCite", "sctCite", "ledCite", "lexisCite",
    # justice-centered outcome fields
    "vote", "opinion", "direction", "majority", "firstAgreement", "secondAgreement",
    # our own label-provenance columns that are outcomes
    "party_winning", "scdb_vote_code",
}


@dataclass(frozen=True)
class Feature:
    group: str
    kind: str  # "numeric", "binary", "categorical", "key"
    description: str
    opinion_coded: bool = False
    portable: bool = True


def _f(group, kind, description, opinion_coded=False, portable=True):
    return Feature(group, kind, description, opinion_coded, portable)


FEATURES: dict[str, Feature] = {
    # ---- ids and label -------------------------------------------------------------------------
    "case_id": _f("id", "key", "ConvoKit case id, term_docket. Group by this for case-level splits and bootstraps"),
    "scdb_docket_id": _f("id", "key", "SCDB docketId"),
    "term": _f("id", "key", "Supreme Court term. Split train/test on this"),
    "scdb_justice": _f("id", "key", "SCDB justice code"),
    "convokit_id": _f("id", "key", "ConvoKit speaker id of the justice"),
    "release": _f("id", "key", "Transcript source: original (ConvoKit 1955-2019) or extension-YYYY (Oyez 2020-2023)"),
    "vote_petitioner": _f("label", "binary", "1 = voted for the petitioner, 0 = for the respondent, null = no usable label"),
    "label_status": _f("label", "categorical", "valid / winner_unclear / no_vote_recorded / equally_divided"),

    # ---- A: case facts (SCDB, pre-decision) ----------------------------------------------------
    "natural_court": _f("A", "categorical", "SCDB naturalCourt: period with a stable set of justices", portable=False),
    "petitioner_type": _f("A", "categorical", "SCDB petitioner party code", portable=False),
    "respondent_type": _f("A", "categorical", "SCDB respondent party code", portable=False),
    "petitioner_is_us": _f("A", "binary", "Petitioner is the United States (SCDB party code 27)"),
    "respondent_is_us": _f("A", "binary", "Respondent is the United States (SCDB party code 27)"),
    "jurisdiction": _f("A", "categorical", "SCDB jurisdiction: how the case reached the Court (cert, appeal, ...)"),
    "cert_reason": _f("A", "categorical", "SCDB certReason: the reason the Court gave for taking the case"),
    "case_origin": _f("A", "categorical", "SCDB caseOrigin: court where the case started", portable=False),
    "case_source": _f("A", "categorical", "SCDB caseSource: court whose decision is under review", portable=False),
    "lc_disposition": _f("A", "categorical", "SCDB lcDisposition: what the lower court did", portable=False),
    "lc_direction": _f("A", "categorical", "Lower-court decision direction: conservative / liberal / unspecified / missing"),
    "lc_disagreement": _f("A", "binary", "A judge dissented in the lower court"),
    "three_judge_court": _f("A", "binary", "Came from a three-judge district court"),
    "admin_action_reviewed": _f("A", "binary", "An administrative agency action preceded the case"),
    "argued_twice": _f("A", "binary", "The case was reargued (SCDB dateRearg present)"),
    "argument_month": _f("A", "numeric", "Calendar month of the (first) oral argument"),
    "consolidated_dockets": _f("A", "numeric", "Number of SCDB dockets decided together with this one"),
    "issue_area": _f("A", "categorical", "SCDB issueArea", opinion_coded=True),
    "law_type": _f("A", "categorical", "SCDB lawType", opinion_coded=True),

    # ---- A: justice history (earlier terms only) -----------------------------------------------
    "justice_id": _f("A", "categorical", "SCDB justice code as a category", portable=False),
    "justice_terms_served": _f("A", "numeric", "Terms this justice had already voted in"),
    "justice_prior_votes": _f("A", "numeric", "Votes this justice cast in earlier terms"),
    "justice_prior_liberal_share": _f("A", "numeric", "Share of liberal votes in earlier terms (SCDB direction)"),
    "justice_prior_liberal_share_in_issue_area": _f("A", "numeric", "Same, within this case's issue area", opinion_coded=True),
    "justice_recent_liberal_share": _f("A", "numeric", "Share of liberal votes in the justice's previous 3 terms"),
    "justice_prior_petitioner_share": _f("A", "numeric", "Share of votes for the petitioner in earlier terms"),
    "justice_prior_petitioner_share_same_lc_direction": _f("A", "numeric", "Same, only in earlier cases whose lower court ruled in the same direction as this one"),
    "justice_prior_majority_share": _f("A", "numeric", "Share of votes with the majority in earlier terms"),
    "court_prior_term_petitioner_share": _f("A", "numeric", "Share of all justices' votes for the petitioner in the previous term"),
    "prior_petitioner_win_rate_case_source": _f("A", "numeric", "Petitioner win rate in earlier terms for cases from the same lower court (shrunk toward the Court-wide rate)"),
    "prior_petitioner_win_rate_petitioner_type": _f("A", "numeric", "Same, for the same kind of petitioner"),
    "prior_petitioner_win_rate_respondent_type": _f("A", "numeric", "Same, for the same kind of respondent"),
    "prior_petitioner_win_rate_cert_reason": _f("A", "numeric", "Same, for the same reason the Court took the case"),
    "prior_petitioner_win_rate_issue_area": _f("A", "numeric", "Same, for the same issue area", opinion_coded=True),
    "ideology_vs_lower_court": _f("A", "numeric", "(prior liberal share - 0.5) x (+1 if the lower court ruled conservative, -1 if liberal, 0 otherwise)"),

    # ---- context: format and data quality ------------------------------------------------------
    "two_minute_rule": _f("context", "binary", "Argued on/after 2019-10-01: lawyers get 2 uninterrupted minutes"),
    "turn_taking_format": _f("context", "binary", "Argued on/after 2020-05-04: justices also question in order of seniority"),
    "remote_argument": _f("context", "binary", "Argued by phone (2020-05-04 to 2021-09-30)"),
    "oyez_scrape_source": _f("context", "binary", "Transcript from the 2020-2023 Oyez scrape rather than ConvoKit"),
    "inaudible_share": _f("context", "numeric", "Share of the case's turns with no identified speaker (<INAUDIBLE>)"),
    "unknown_side_share": _f("context", "numeric", "Share of lawyer turns with an unknown side"),
    "broken_timestamp_share": _f("context", "numeric", "Share of turns with a broken timestamp segment"),
    "known_side_share": _f("context", "numeric", "Share of justice turns in a section with a known side"),

    # ---- B: this justice's argument behavior ---------------------------------------------------
    "is_silent": _f("B", "binary", "The justice said nothing (procedural lines excluded)"),
    "spoke_to_both_sides": _f("B", "binary", "The justice spoke during both a petitioner and a respondent section"),
    "turns": _f("B", "numeric", "Justice turns in the case"),
    "words": _f("B", "numeric", "Justice words in the case"),
    "questions": _f("B", "numeric", "Question marks in the justice's turns"),
    "bench_talk_share": _f("B", "numeric", "This justice's words / all voting justices' words in the case"),
    "words_to_petitioner": _f("B", "numeric", "Words during petitioner sections"),
    "words_to_respondent": _f("B", "numeric", "Words during respondent sections"),
    "word_share_to_petitioner": _f("B", "numeric", "words_to_petitioner / (to petitioner + to respondent)"),
    "questions_to_petitioner": _f("B", "numeric", "Question marks during petitioner sections"),
    "questions_to_respondent": _f("B", "numeric", "Question marks during respondent sections"),
    "question_diff": _f("B", "numeric", "questions_to_petitioner - questions_to_respondent"),
    "question_share_to_petitioner": _f("B", "numeric", "Share of question marks aimed at the petitioner"),
    "interruptions_of_petitioner": _f("B", "numeric", "Times the justice cut off the petitioner's lawyer (filtered '--' rule)"),
    "interruptions_of_respondent": _f("B", "numeric", "Times the justice cut off the respondent's lawyer"),
    "interruption_diff": _f("B", "numeric", "interruptions_of_petitioner - interruptions_of_respondent"),
    "interruptions_of_justices": _f("B", "numeric", "Times the justice cut off another justice"),
    "first_question_delay_petitioner_s": _f("B", "numeric", "Seconds into the petitioner's main argument before the justice first spoke"),
    "first_question_delay_respondent_s": _f("B", "numeric", "Same for the respondent's main argument"),
    "first_question_delay_diff_s": _f("B", "numeric", "Petitioner delay - respondent delay"),
    "questions_per_100_words": _f("B", "numeric", "Question density"),
    "words_per_turn": _f("B", "numeric", "Average justice turn length"),
    "hypotheticals_diff": _f("B", "numeric", "Turns with suppose/hypothetical/imagine/what if: to petitioner - to respondent"),
    "leading_questions_diff": _f("B", "numeric", "Turns with isn't it/don't you/...: to petitioner - to respondent"),
    "asks_to_concede_diff": _f("B", "numeric", "Turns with concede: to petitioner - to respondent"),
    "laughter_diff": _f("B", "numeric", "Turns with a [Laughter] tag: to petitioner - to respondent"),
    "addressed_by_name_diff": _f("B", "numeric", "Turns opening with Mr./Ms./Mrs. <name>: to petitioner - to respondent"),

    # ---- B: the rest of the bench and the case ------------------------------------------------
    "others_word_share_to_petitioner": _f("B", "numeric", "word_share_to_petitioner of all other voting justices combined"),
    "others_question_diff": _f("B", "numeric", "question_diff summed over the other voting justices"),
    "others_interruption_diff": _f("B", "numeric", "interruption_diff summed over the other voting justices"),
    "lawyer_airtime_petitioner": _f("B", "numeric", "Lawyer's share of words in the petitioner's main argument"),
    "lawyer_airtime_respondent": _f("B", "numeric", "Same for the respondent's main argument"),
    "lawyer_airtime_diff": _f("B", "numeric", "Petitioner airtime - respondent airtime"),
    "n_justices_spoke": _f("B", "numeric", "Voting justices who said anything"),
    "top_justice_share": _f("B", "numeric", "The most talkative justice's share of bench words"),
    "bench_words": _f("B", "numeric", "Words spoken by all voting justices"),
    "argument_minutes": _f("B", "numeric", "Total talk time in the case's sessions, in minutes"),
}


def columns_in_group(*groups: str, portable_only: bool = True) -> list[str]:
    return [name for name, feature in FEATURES.items()
            if feature.group in groups and (feature.portable or not portable_only)]


MODEL_A_COLUMNS = columns_in_group("A", "context")
MODEL_B_COLUMNS = columns_in_group("B", "context")
MODEL_C_COLUMNS = columns_in_group("A", "B", "context")


def check_columns(columns: list[str]) -> None:
    """Raise if a column isn't in the catalog or is a post-decision field."""
    banned = sorted(set(columns) & BANNED_SCDB_COLUMNS)
    if banned:
        raise AssertionError(f"post-decision columns in the modeling table: {banned}")
    unknown = sorted(set(columns) - set(FEATURES))
    if unknown:
        raise AssertionError(f"columns missing from pipeline/feature_catalog.py: {unknown}")
    missing = sorted(set(FEATURES) - set(columns))
    if missing:
        raise AssertionError(f"catalog columns not produced: {missing}")
