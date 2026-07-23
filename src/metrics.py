"""
Prometheus metric definitions for the data quality observability toolkit.

Metrics exposed (all labeled by `dataset` so Grafana panels/alerts can be
sliced per dataset):

  - dq_dataset_last_success_timestamp_seconds (Gauge)
      Unix timestamp of the last successful update for a dataset. This is
      the basis for freshness / "silently stopped updating" alerts.

  - dq_dataset_null_rate_ratio (Gauge)
      Fraction (0-1) of null/missing values observed in the dataset's
      key columns during the most recent run.

  - dq_dataset_row_count (Gauge)
      Row count of the dataset as of the most recent run.

  - dq_pipeline_run_total (Counter)
      Count of pipeline runs, labeled by dataset and status
      (success|failure).

  - dq_pipeline_stage_duration_seconds (Histogram)
      Duration of each pipeline stage, labeled by dataset and stage.
"""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

DATASET_LABEL = "dataset"

dataset_last_success_timestamp = Gauge(
    "dq_dataset_last_success_timestamp_seconds",
    "Unix timestamp of the last successful update for a dataset",
    [DATASET_LABEL],
)

dataset_null_rate_ratio = Gauge(
    "dq_dataset_null_rate_ratio",
    "Fraction (0-1) of null/missing values in key columns, most recent run",
    [DATASET_LABEL],
)

dataset_row_count = Gauge(
    "dq_dataset_row_count",
    "Row count of the dataset as of the most recent run",
    [DATASET_LABEL],
)

pipeline_run_total = Counter(
    "dq_pipeline_run_total",
    "Count of pipeline runs by dataset and status",
    [DATASET_LABEL, "status"],
)

pipeline_stage_duration_seconds = Histogram(
    "dq_pipeline_stage_duration_seconds",
    "Duration of each pipeline stage in seconds",
    [DATASET_LABEL, "stage"],
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60),
)


def record_success(dataset: str, null_rate: float, row_count: int, timestamp: float) -> None:
    """Convenience helper to update all quality gauges after a successful run."""
    dataset_last_success_timestamp.labels(dataset=dataset).set(timestamp)
    dataset_null_rate_ratio.labels(dataset=dataset).set(null_rate)
    dataset_row_count.labels(dataset=dataset).set(row_count)
    pipeline_run_total.labels(dataset=dataset, status="success").inc()


def record_failure(dataset: str) -> None:
    pipeline_run_total.labels(dataset=dataset, status="failure").inc()
