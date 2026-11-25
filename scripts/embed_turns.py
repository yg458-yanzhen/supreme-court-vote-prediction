"""Embed justice turns and each case's opening argument with a small sentence model.

Writes normalized 384-dimension vectors (all-MiniLM-L6-v2) to data/processed/embeddings/:
- justice_turns.parquet: one row per justice turn from --first-term on with at least 3 words
  (bracketed tags like [Laughter] removed). Keyed by utterance_id.
- case_openings.parquet: one row per case, the first ~200 words of the first lawyer's argument in the
  case's first session, with the boilerplate "Mr. Chief Justice, and may it please the Court" removed.

Runs locally (Apple MPS or CPU). On the cluster the same encode step can run as a Spark pandas UDF.
Run after `python -m pipeline.utterances`:  python scripts/embed_turns.py
"""
from __future__ import annotations

import argparse
import time
from pathlib import Path

import polars as pl
import torch
from sentence_transformers import SentenceTransformer

MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
REPO_ROOT = Path(__file__).resolve().parent.parent
TAG_PATTERN = r"\[[^\]]*\]"
OPENING_BOILERPLATE = r"(?i)^.{0,120}?may it please the court[\s:,.]*"


def justice_turn_texts(utterances: pl.LazyFrame, first_term: int) -> pl.DataFrame:
    return (utterances.filter((pl.col("speaker_type") == "J") & (pl.col("term") >= first_term) & (pl.col("n_words") >= 3))
                      .select("utterance_id", text=pl.col("text").str.replace_all(TAG_PATTERN, " ").str.strip_chars())
                      .filter(pl.col("text").str.len_chars() > 0)
                      .collect())


def case_opening_texts(utterances: pl.LazyFrame, opening_words: int) -> pl.DataFrame:
    first_session = utterances.group_by("case_id").agg(pl.col("conversation_id").cast(pl.Int64).min().alias("first_session"))
    lawyer_turns = (utterances.filter(pl.col("speaker_type") == "A")
                              .with_columns(session=pl.col("conversation_id").cast(pl.Int64))
                              .join(first_session, left_on=["case_id", "session"], right_on=["case_id", "first_session"]))
    opening_section = lawyer_turns.group_by("case_id").agg(pl.col("section").min().alias("opening_section"))
    return (lawyer_turns.join(opening_section, left_on=["case_id", "section"], right_on=["case_id", "opening_section"])
                        .sort("case_id", "turn")
                        .group_by("case_id", maintain_order=True).agg(pl.col("text").str.join(" "))
                        .with_columns(text=pl.col("text").str.replace_all(TAG_PATTERN, " ")
                                                         .str.replace(OPENING_BOILERPLATE, "")
                                                         .str.split(" ").list.head(opening_words).list.join(" ")
                                                         .str.strip_chars())
                        .filter(pl.col("text").str.len_chars() > 0)
                        .collect())


def embed(model: SentenceTransformer, frame: pl.DataFrame, batch_size: int, label: str) -> pl.DataFrame:
    started = time.time()
    vectors = model.encode(frame["text"].to_list(), batch_size=batch_size, normalize_embeddings=True,
                           convert_to_numpy=True, show_progress_bar=True)
    print(f"{label}: {len(frame):,} texts in {time.time() - started:.0f}s")
    return frame.drop("text").with_columns(embedding=pl.Series(vectors.astype("float32")))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--processed", default=str(REPO_ROOT / "data" / "processed"))
    parser.add_argument("--first-term", type=int, default=1980)
    parser.add_argument("--opening-words", type=int, default=200)
    parser.add_argument("--batch-size", type=int, default=256)
    args = parser.parse_args()

    processed = Path(args.processed)
    out_dir = processed / "embeddings"
    out_dir.mkdir(parents=True, exist_ok=True)
    utterances = pl.scan_parquet(processed / "utterances" / "**" / "*.parquet", hive_partitioning=True)

    device = "mps" if torch.backends.mps.is_available() else "cpu"
    model = SentenceTransformer(MODEL_NAME, device=device)
    print(f"Model {MODEL_NAME} on {device}")

    embed(model, case_opening_texts(utterances, args.opening_words), args.batch_size, "case openings") \
        .write_parquet(out_dir / "case_openings.parquet")
    embed(model, justice_turn_texts(utterances, args.first_term), args.batch_size, "justice turns") \
        .write_parquet(out_dir / "justice_turns.parquet")
    print(f"Wrote {out_dir}")


if __name__ == "__main__":
    main()
