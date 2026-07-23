"""
Entry point for the data quality observability toolkit.

Starts a Prometheus metrics HTTP server on :8000 and runs the simulated
pipeline for each configured dataset on a fixed interval, so Prometheus can
scrape freshness / null-rate / row-count metrics continuously.
"""

from __future__ import annotations

import os
import time

from prometheus_client import start_http_server

from .logging_utils import get_logger
from .pipeline import run_pipeline_once

logger = get_logger("data_quality.exporter")

DATASETS = os.environ.get("DQ_DATASETS", "orders,users,inventory").split(",")
RUN_INTERVAL_SECONDS = int(os.environ.get("DQ_RUN_INTERVAL_SECONDS", "30"))
METRICS_PORT = int(os.environ.get("DQ_METRICS_PORT", "8000"))


def main() -> None:
    start_http_server(METRICS_PORT)
    logger.info(
        "exporter_started",
        extra={
            "event": "exporter_started",
            "metrics_port": METRICS_PORT,
            "datasets": DATASETS,
            "run_interval_seconds": RUN_INTERVAL_SECONDS,
        },
    )

    while True:
        for dataset in DATASETS:
            dataset = dataset.strip()
            if not dataset:
                continue
            run_pipeline_once(dataset)
        time.sleep(RUN_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()
