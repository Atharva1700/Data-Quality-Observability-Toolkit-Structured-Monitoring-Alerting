"""
A small, self-contained pipeline simulation used to demonstrate the
observability toolkit end-to-end without requiring a real warehouse/lake.

Each run:
  1. extract   - pulls a batch of "rows" for a dataset
  2. validate  - computes the null rate across key columns
  3. transform - applies a trivial transform
  4. load      - "writes" the result and updates freshness/row-count metrics

Swap `_extract`, `_transform`, and `_load` for real connectors (a
warehouse client, an S3 reader, a dbt invocation, etc.) to point this at a
real pipeline while keeping the logging/metrics instrumentation as-is.
"""

from __future__ import annotations

import random
import time
from dataclasses import dataclass
from typing import List, Optional

from . import metrics
from .logging_utils import PipelineRunContext, get_logger

logger = get_logger("data_quality.pipeline")


@dataclass
class Row:
    id: int
    value: Optional[float]
    category: Optional[str]


def _extract(dataset: str, batch_size: int = 500) -> List[Row]:
    """Simulates pulling raw rows, occasionally injecting nulls/missing data."""
    time.sleep(random.uniform(0.05, 0.2))
    rows = []
    for i in range(batch_size):
        value = None if random.random() < 0.03 else random.uniform(0, 100)
        category = None if random.random() < 0.02 else random.choice(["a", "b", "c"])
        rows.append(Row(id=i, value=value, category=category))
    return rows


def _validate(rows: List[Row]) -> float:
    """Returns the null rate across key columns (value, category)."""
    time.sleep(random.uniform(0.02, 0.1))
    total_fields = len(rows) * 2
    null_fields = sum(1 for r in rows if r.value is None) + sum(
        1 for r in rows if r.category is None
    )
    return null_fields / total_fields if total_fields else 0.0


def _transform(rows: List[Row]) -> List[Row]:
    time.sleep(random.uniform(0.02, 0.1))
    return [r for r in rows]


def _load(dataset: str, rows: List[Row]) -> int:
    time.sleep(random.uniform(0.02, 0.1))
    return len(rows)


def run_pipeline_once(dataset: str) -> None:
    """
    Runs one end-to-end pipeline pass for a single dataset, emitting
    structured logs per stage and updating Prometheus metrics on completion.
    """
    ctx = PipelineRunContext(pipeline_name=f"{dataset}_pipeline", logger=logger).start()
    try:
        with ctx.stage("extract", dataset=dataset):
            rows = _extract(dataset)

        with ctx.stage("validate", dataset=dataset):
            null_rate = _validate(rows)

        with ctx.stage("transform", dataset=dataset):
            rows = _transform(rows)

        with ctx.stage("load", dataset=dataset):
            row_count = _load(dataset, rows)

        metrics.record_success(
            dataset=dataset,
            null_rate=null_rate,
            row_count=row_count,
            timestamp=time.time(),
        )
        ctx.finish(status="success")

    except Exception:
        metrics.record_failure(dataset=dataset)
        ctx.finish(status="failure")
        # swallow here so the exporter loop keeps running other datasets;
        # a real pipeline would likely re-raise or route to a DLQ.
