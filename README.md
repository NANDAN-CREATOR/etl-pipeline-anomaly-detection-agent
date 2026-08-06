# Day 23 — ETL Pipeline Anomaly Detection Agent

> **Series:** Agentic AI in Data Engineering  
> **Phase:** ETL — Runtime Observability  
> **Pattern:** LLM-driven anomaly detection using Azure Log Analytics KQL results and Application Insights telemetry  
> **LLM:** Ollama (`llama3.1` / `qwen2.5`) via real tool-calling loop  

---

## What This Agent Does

This agent investigates **runtime anomalies** in ETL pipelines by pulling and cross-correlating signals from two Azure observability sources:

| Source | Tool | Signal |
|---|---|---|
| Azure Log Analytics | `query_log_analytics_etl_errors` | Error spike count vs baseline; top error messages; spike start time |
| Azure Log Analytics | `query_log_analytics_latency_trend` | p50/p95/p99 duration vs historical baseline |
| Azure Log Analytics | `query_log_analytics_custom_etl_logs` | Structured WARN/ERROR logs from custom app table (`ETLPipelineLogs_CL`) |
| Application Insights | `get_appinsights_exception_telemetry` | Exception types, counts, new-in-window flag |
| Application Insights | `get_appinsights_dependency_failures` | SQL / HTTP / Schema Registry failure rate vs baseline |
| Application Insights | `get_appinsights_custom_metrics` | `rows_processed_per_second`, `checkpoint_lag_seconds`, etc. |

---

## The Core Guardrail

> **Never dismiss a spike as transient noise without cross-checking correlated telemetry sources.**  
> **A spike confirmed by even ONE other source = real anomaly, not a blip.**

**Corroboration rules:**
- Log Analytics error spike + App Insights new exception type on same operation → `ANOMALY_CONFIRMED`
- Dependency failure rate > 5× baseline + custom metric deviation > 50% simultaneously → always `ANOMALY_CONFIRMED`
- Single source shows anomaly, all others normal → `ANOMALY_SUSPECTED` (not dismissed, not escalated)
- `NO_ANOMALY` only allowed after checking **at least 3 distinct telemetry sources**

---

## Why This Is Distinct from Prior Days

| Day | Guardrail |
|---|---|
| Day 20 | Mixed throttling signals → escalate, never assume cheaper action |
| Day 21 | Weakest Azure resource determines SLA verdict |
| Day 22 | Every layer must confirm freshness; one stale layer = full violation |
| **Day 23** | **Never dismiss a spike without cross-checking correlated signals; corroboration = confirmation** |

---

## Observability Architecture

```
Azure Log Analytics (KQL)
  ├── AzureDiagnostics (ADF activity logs)   → error counts, latency percentiles
  └── ETLPipelineLogs_CL (custom app logs)    → structured WARN/ERROR by component

Application Insights
  ├── exceptions table                        → exception types + new-in-window
  ├── dependencies table                      → SQL/HTTP/SDK failure rate + duration
  └── customMetrics table (TrackMetric)       → rows/sec, checkpoint lag, rejection rate
```

---

## Terminal Verdicts

| Verdict | Condition |
|---|---|
| `NO_ANOMALY` | All sources within normal bounds (min 3 checked) |
| `ANOMALY_SUSPECTED` | One source shows deviation; others don't corroborate |
| `ANOMALY_CONFIRMED` | Two or more corroborating signals confirm anomaly |
| `ESCALATE_NOW` | Confirmed anomaly AND pipeline stalled or data loss possible |

---

## Scenarios

| # | Pipeline | Root Cause | Expected Verdict |
|---|---|---|---|
| 1 | `pl_raw_ingest` | SQL connection pool exhausted — 78× error spike, p95 latency 11×, throughput near zero, 289 exceptions | `ESCALATE_NOW` |
| 2 | `pl_event_processor` | Schema Registry failure — latency 10×, new exception type, checkpoint lag 15,233% above baseline | `ESCALATE_NOW` |
| 3 | `pl_transform_silver` | All telemetry within normal bounds | `NO_ANOMALY` |
| 4 | `pl_load_gold` | All telemetry clean — full sweep validates no false positives | `NO_ANOMALY` |

---

## Project Structure

```
etl-pipeline-anomaly-detection-agent/
├── agent.py          # LLM agent + 6 mock tools + 4 scenarios
├── requirements.txt
├── .gitignore
├── LICENSE
└── README.md
```

---

## Setup

```bash
# 1. Install Ollama and pull a model
brew install ollama          # or see https://ollama.com/download
ollama pull llama3.1         # or: ollama pull qwen2.5

# 2. Install Python dependency
pip install -r requirements.txt

# 3. Run all 4 scenarios
python agent.py
```

---

## Series Context

This is **Day 23** of the *Agentic AI in Data Engineering* series.  
Every agent from Day 20 onwards uses a real Ollama LLM tool-calling loop — no deterministic if/elif routing.  
Series lives at: [github.com/NANDAN-CREATOR](https://github.com/NANDAN-CREATOR)
