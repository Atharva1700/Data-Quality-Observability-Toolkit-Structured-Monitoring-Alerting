# Data Quality + Observability Toolkit

A standalone toolkit for monitoring **data quality** and **pipeline
health**, complementary to application/infra monitoring: structured
tracing of a single pipeline run across stages, Prometheus metrics on
data freshness and null rates per dataset, Grafana dashboards, and
alerting rules that flag when a dataset silently stops updating.

## Why this exists

Standard production monitoring (APM, uptime checks, infra metrics) tells
you whether *services* are healthy. It usually says nothing about whether
the *data* flowing through those services is fresh, complete, or even
still arriving. This toolkit closes that gap:

- **Structured JSON logging** — every pipeline run gets a `run_id`; every
  stage (`extract` → `validate` → `transform` → `load`) logs
  `stage_started` / `stage_completed` / `stage_failed` events tagged with
  that `run_id`, so a single run can be reconstructed end-to-end from log
  search (Loki, ELK, CloudWatch Logs Insights, etc.) with one filter.
- **Prometheus metrics** — per-dataset gauges for freshness
  (`dq_dataset_last_success_timestamp_seconds`), null rate
  (`dq_dataset_null_rate_ratio`), and row count
  (`dq_dataset_row_count`), plus run counters and stage-duration
  histograms.
- **Grafana dashboard** — freshness, null rate %, row count, run
  success/failure rate, and stage duration p95, all sliced per dataset.
- **Alerting rules** — fires when a dataset hasn't had a successful run
  in 5 minutes (warning) or 30 minutes (page), when null rate crosses
  10%/30% thresholds, when a load produces zero rows, or when a pipeline
  fails repeatedly in a short window.

## Architecture

```
┌─────────────┐     JSON logs      ┌──────────────────┐
│  pipeline.py │ ─────────────────▶│  stdout / log     │
│ (extract →   │                    │  aggregator        │
│  validate →  │                    └──────────────────┘
│  transform → │
│  load)       │     metrics        ┌─────────────┐    scrape    ┌────────────┐
│              │ ──────────────────▶│ prometheus_ │◀────────────│ Prometheus │
└─────────────┘   client (:8000)    │ client HTTP │              └─────┬──────┘
                                     │ endpoint    │                    │
                                     └─────────────┘           alerts.yml│ dashboards
                                                                          ▼
                                                                    ┌────────────┐
                                                                    │  Grafana   │
                                                                    └────────────┘
```

## Repo layout

```
.
├── src/
│   ├── logging_utils.py   # JSONFormatter + PipelineRunContext (structured tracing)
│   ├── metrics.py         # Prometheus metric definitions
│   ├── pipeline.py        # simulated extract/validate/transform/load pipeline
│   └── exporter.py        # starts metrics HTTP server + run loop
├── prometheus/
│   ├── prometheus.yml     # scrape config
│   └── alerts.yml         # alerting rules
├── grafana/
│   ├── provisioning/      # auto-provisioned datasource + dashboard
│   └── dashboards/        # dashboard JSON
├── tests/
│   └── test_pipeline.py
├── Dockerfile
├── docker-compose.yml
└── .github/workflows/ci.yml
```

## Running locally

```bash
docker compose up --build
```

- Metrics: http://localhost:8000/metrics
- Prometheus: http://localhost:9090 (Status → Rules to see alert rules)
- Grafana: http://localhost:3000 (admin/admin) — dashboard auto-loads
  under the "Data Quality" folder

By default three simulated datasets (`orders`, `users`, `inventory`) run
every 30 seconds. Configure via env vars on the `dq-exporter` service:

| Variable                  | Default                     | Purpose                          |
|---------------------------|------------------------------|-----------------------------------|
| `DQ_DATASETS`             | `orders,users,inventory`     | Comma-separated dataset names     |
| `DQ_RUN_INTERVAL_SECONDS` | `30`                          | Seconds between pipeline runs     |
| `DQ_METRICS_PORT`         | `8000`                        | Prometheus metrics port           |

## Running tests

```bash
pip install -r requirements.txt
pytest -v
```

## Adapting to a real pipeline

Swap the bodies of `_extract`, `_transform`, and `_load` in
`src/pipeline.py` for real connectors (warehouse client, S3/GCS reader,
dbt invocation, etc.). Keep the `PipelineRunContext.stage(...)` wrapper
and `metrics.record_success` / `record_failure` calls as-is — that's the
instrumentation layer, independent of what the pipeline actually does.

## License

MIT
