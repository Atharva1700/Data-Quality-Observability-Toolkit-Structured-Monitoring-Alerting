"""
Structured JSON logging for the data quality observability toolkit.

Every log line is a single JSON object so it can be ingested directly by
Loki / ELK / CloudWatch / etc. All log lines emitted during a pipeline run
share a `run_id`, and each stage adds its own `stage` field, so a single
run can be traced end-to-end by filtering on `run_id` in your log backend.
"""

from __future__ import annotations

import json
import logging
import sys
import time
import uuid
from contextlib import contextmanager
from typing import Any, Iterator, Optional


class JSONFormatter(logging.Formatter):
    """Renders each LogRecord as a single-line JSON object."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        # Merge in any structured context passed via `extra={...}`
        for key, value in record.__dict__.items():
            if key in (
                "name", "msg", "args", "levelname", "levelno", "pathname",
                "filename", "module", "exc_info", "exc_text", "stack_info",
                "lineno", "funcName", "created", "msecs", "relativeCreated",
                "thread", "threadName", "processName", "process", "message",
            ):
                continue
            payload[key] = value

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=str)


def get_logger(name: str = "data_quality") -> logging.Logger:
    """Returns a logger configured to emit structured JSON to stdout."""
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JSONFormatter())
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


class PipelineRunContext:
    """
    Tracks a single pipeline run (identified by `run_id`) across multiple
    stages, logging structured start/end/error events for each stage so the
    full run can be reconstructed later by filtering logs on `run_id`.
    """

    def __init__(self, pipeline_name: str, logger: Optional[logging.Logger] = None):
        self.pipeline_name = pipeline_name
        self.run_id = str(uuid.uuid4())
        self.logger = logger or get_logger()
        self._run_started_at: Optional[float] = None

    def start(self) -> "PipelineRunContext":
        self._run_started_at = time.time()
        self.logger.info(
            "pipeline_run_started",
            extra={"run_id": self.run_id, "pipeline": self.pipeline_name, "event": "run_started"},
        )
        return self

    def finish(self, status: str = "success") -> None:
        duration = time.time() - (self._run_started_at or time.time())
        self.logger.info(
            "pipeline_run_finished",
            extra={
                "run_id": self.run_id,
                "pipeline": self.pipeline_name,
                "event": "run_finished",
                "status": status,
                "duration_seconds": round(duration, 4),
            },
        )

    @contextmanager
    def stage(self, stage_name: str, **context: Any) -> Iterator[None]:
        """
        Context manager wrapping a single pipeline stage. Emits structured
        `stage_started` / `stage_completed` / `stage_failed` events, all tagged
        with the shared `run_id` so a single run traces across every stage.
        """
        started_at = time.time()
        base_extra = {
            "run_id": self.run_id,
            "pipeline": self.pipeline_name,
            "stage": stage_name,
            **context,
        }
        self.logger.info("stage_started", extra={**base_extra, "event": "stage_started"})
        try:
            yield
        except Exception as exc:
            duration = time.time() - started_at
            self.logger.error(
                "stage_failed",
                extra={
                    **base_extra,
                    "event": "stage_failed",
                    "duration_seconds": round(duration, 4),
                    "error": str(exc),
                },
                exc_info=True,
            )
            raise
        else:
            duration = time.time() - started_at
            self.logger.info(
                "stage_completed",
                extra={
                    **base_extra,
                    "event": "stage_completed",
                    "duration_seconds": round(duration, 4),
                },
            )
