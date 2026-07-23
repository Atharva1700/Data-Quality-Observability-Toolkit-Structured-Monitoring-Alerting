import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src import metrics
from src.pipeline import _extract, _validate, run_pipeline_once


def test_extract_returns_requested_batch_size():
    rows = _extract("test_dataset", batch_size=50)
    assert len(rows) == 50


def test_validate_null_rate_is_between_0_and_1():
    rows = _extract("test_dataset", batch_size=200)
    null_rate = _validate(rows)
    assert 0.0 <= null_rate <= 1.0


def test_run_pipeline_once_updates_metrics():
    dataset = "test_dataset_metrics"
    run_pipeline_once(dataset)

    freshness = metrics.dataset_last_success_timestamp.labels(dataset=dataset)
    null_rate = metrics.dataset_null_rate_ratio.labels(dataset=dataset)
    row_count = metrics.dataset_row_count.labels(dataset=dataset)

    assert freshness._value.get() > 0
    assert 0.0 <= null_rate._value.get() <= 1.0
    assert row_count._value.get() > 0
