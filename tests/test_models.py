"""Checks for the model-evaluation helpers: AUC with ties, the questioned-more rule,
the case-level bootstrap, and the train/test split guard.

Run:  python -m pytest tests -q
"""
import numpy as np
import pytest
from pyspark.sql import SparkSession

from pipeline.common import SPARK_SQL_SETTINGS, use_current_python_for_local_workers
from pipeline.train_models import auc_numpy, bootstrap_by_case, questioned_more_rule, temporal_split


def test_auc_handles_ties_and_extremes():
    y = np.array([0, 0, 1, 1])
    assert auc_numpy(y, np.array([0.1, 0.2, 0.8, 0.9])) == 1.0
    assert auc_numpy(y, np.array([0.9, 0.8, 0.2, 0.1])) == 0.0
    assert auc_numpy(y, np.array([0.5, 0.5, 0.5, 0.5])) == 0.5
    # one tie across classes: pairs (neg, pos) = 4, wins 3, tie 1 -> (3 + 0.5) / 4
    assert auc_numpy(y, np.array([0.1, 0.6, 0.6, 0.9])) == pytest.approx(3.5 / 4)


def test_questioned_more_side_loses_rule():
    # more questions to the petitioner -> predict a vote against the petitioner (0); ties -> petitioner
    assert questioned_more_rule(np.array([5, -3, 0])).tolist() == [0, 1, 1]


def test_bootstrap_by_case_is_zero_for_identical_models_and_counts_cases():
    rng = np.random.default_rng(1)
    case_ids = np.repeat(np.arange(30), 9)
    y = rng.integers(0, 2, len(case_ids))
    p = rng.random(len(case_ids))
    result = bootstrap_by_case(case_ids, y, p, p.copy(), n_draws=50)
    assert result["cases"] == 30 and result["votes"] == 270
    for metric in ("accuracy_gain", "auc_gain"):
        assert result[metric]["estimate"] == 0 and result[metric]["ci_low"] == 0 and result[metric]["ci_high"] == 0
    better = bootstrap_by_case(case_ids, y, p, y.astype(float), n_draws=50)  # perfect model vs random
    assert better["accuracy_gain"]["ci_low"] > 0 and better["auc_gain"]["ci_low"] > 0


def test_temporal_split_refuses_a_case_in_both_sets():
    use_current_python_for_local_workers()
    spark = SparkSession.builder.master("local[1]").appName("model-tests").getOrCreate()
    for key, value in SPARK_SQL_SETTINGS.items():
        spark.conf.set(key, value)
    clean = spark.createDataFrame([("2009_1", 2009), ("2010_1", 2010)], "case_id string, term int")
    train, test = temporal_split(clean, 2009, 2010)
    assert (train.count(), test.count()) == (1, 1)
    leaky = spark.createDataFrame([("x", 2009), ("x", 2010)], "case_id string, term int")
    with pytest.raises(AssertionError, match="both train and test"):
        temporal_split(leaky, 2009, 2010)
