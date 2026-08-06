"""Day 23 — ETL Pipeline Anomaly Detection Agent

Pattern  : LLM-driven anomaly detection using Azure Log Analytics KQL query
           results and Application Insights telemetry signals.
Guardrail: Never dismiss a spike as transient noise without cross-checking all
           correlated telemetry sources. A spike confirmed by even ONE other
           source is a real anomaly — not a blip. Correlation = confirmation.
LLM      : Ollama (llama3.1 / qwen2.5) via tool-calling loop
Scope    : ETL pipeline runtime behaviour — error rates, latency, dependency
           failures, custom metric deviations, and exception traces.

Azure observability sources
----------------------------
  - Azure Log Analytics  : KQL query results (ADF activity logs, custom ETL logs)
  - Application Insights : Exception telemetry, dependency calls, custom events,
                           live metrics (request rate, failure rate, server response time)
"""

import json
import ollama


# ---------------------------------------------------------------------------
# MOCK TOOL IMPLEMENTATIONS
# (replace with real azure-monitor-query SDK calls in production)
# ---------------------------------------------------------------------------

def query_log_analytics_etl_errors(workspace_id: str, pipeline_name: str, lookback_minutes: int) -> dict:
    """Run a KQL query against Log Analytics to get ETL error counts and top error messages.

    Simulates:
        AzureDiagnostics
        | where ResourceType == 'FACTORIES/PIPELINES'
        | where OperationName contains <pipeline_name>
        | where Level == 'Error'
        | summarize ErrorCount=count(), TopErrors=make_set(Message, 5) by bin(TimeGenerated, 5m)
    """
    MOCK = {
        ("ws-etl-prod-001", "pl_raw_ingest", 30): {
            "workspace_id": "ws-etl-prod-001",
            "pipeline": "pl_raw_ingest",
            "lookback_minutes": 30,
            "total_errors": 312,
            "baseline_errors_per_30min": 4,
            "error_rate_multiplier": 78.0,
            "top_errors": [
                "SqlException: Timeout expired waiting for connection pool",
                "IOException: Remote host forcibly closed the connection",
                "NullReferenceException: Object reference not set in Transform step",
            ],
            "first_spike_at": "2026-08-06T05:44:00Z",
            "spike_duration_minutes": 22,
        },
        ("ws-etl-prod-001", "pl_transform_silver", 30): {
            "workspace_id": "ws-etl-prod-001",
            "pipeline": "pl_transform_silver",
            "lookback_minutes": 30,
            "total_errors": 2,
            "baseline_errors_per_30min": 3,
            "error_rate_multiplier": 0.67,
            "top_errors": [],
            "first_spike_at": None,
            "spike_duration_minutes": 0,
        },
        ("ws-etl-prod-001", "pl_load_gold", 30): {
            "workspace_id": "ws-etl-prod-001",
            "pipeline": "pl_load_gold",
            "lookback_minutes": 30,
            "total_errors": 0,
            "baseline_errors_per_30min": 1,
            "error_rate_multiplier": 0.0,
            "top_errors": [],
            "first_spike_at": None,
            "spike_duration_minutes": 0,
        },
        ("ws-etl-prod-001", "pl_event_processor", 30): {
            "workspace_id": "ws-etl-prod-001",
            "pipeline": "pl_event_processor",
            "lookback_minutes": 30,
            "total_errors": 18,
            "baseline_errors_per_30min": 2,
            "error_rate_multiplier": 9.0,
            "top_errors": [
                "DeserializationException: Unexpected field 'event_version' in payload",
                "SchemaRegistryException: Schema version 4.1 not registered",
            ],
            "first_spike_at": "2026-08-06T06:10:00Z",
            "spike_duration_minutes": 14,
        },
    }
    return MOCK.get(
        (workspace_id, pipeline_name, lookback_minutes),
        {"error": f"No Log Analytics data for {workspace_id}/{pipeline_name}"},
    )


def query_log_analytics_latency_trend(workspace_id: str, pipeline_name: str, lookback_minutes: int) -> dict:
    """Query Log Analytics for pipeline activity duration percentiles over the lookback window.

    Simulates:
        AzureDiagnostics
        | where OperationName contains <pipeline_name>
        | summarize p50=percentile(DurationMs,50), p95=percentile(DurationMs,95),
                    p99=percentile(DurationMs,99) by bin(TimeGenerated,5m)
    """
    MOCK = {
        ("ws-etl-prod-001", "pl_raw_ingest", 30): {
            "pipeline": "pl_raw_ingest",
            "p50_ms_current": 14800,
            "p50_ms_baseline": 1200,
            "p95_ms_current": 38500,
            "p95_ms_baseline": 3400,
            "p99_ms_current": 61200,
            "p99_ms_baseline": 5800,
            "latency_anomaly": True,
            "regression_factor_p95": 11.3,
        },
        ("ws-etl-prod-001", "pl_transform_silver", 30): {
            "pipeline": "pl_transform_silver",
            "p50_ms_current": 980,
            "p50_ms_baseline": 900,
            "p95_ms_current": 2100,
            "p95_ms_baseline": 2000,
            "p99_ms_current": 3200,
            "p99_ms_baseline": 3100,
            "latency_anomaly": False,
            "regression_factor_p95": 1.05,
        },
        ("ws-etl-prod-001", "pl_load_gold", 30): {
            "pipeline": "pl_load_gold",
            "p50_ms_current": 820,
            "p50_ms_baseline": 800,
            "p95_ms_current": 1950,
            "p95_ms_baseline": 1900,
            "p99_ms_current": 2900,
            "p99_ms_baseline": 2800,
            "latency_anomaly": False,
            "regression_factor_p95": 1.03,
        },
        ("ws-etl-prod-001", "pl_event_processor", 30): {
            "pipeline": "pl_event_processor",
            "p50_ms_current": 3400,
            "p50_ms_baseline": 420,
            "p95_ms_current": 9800,
            "p95_ms_baseline": 980,
            "p99_ms_current": 18200,
            "p99_ms_baseline": 1600,
            "latency_anomaly": True,
            "regression_factor_p95": 10.0,
        },
    }
    return MOCK.get(
        (workspace_id, pipeline_name, lookback_minutes),
        {"error": f"No latency data for {workspace_id}/{pipeline_name}"},
    )


def get_appinsights_exception_telemetry(app_name: str, operation_name: str, lookback_minutes: int) -> dict:
    """Fetch Application Insights exception telemetry for a specific ETL operation.

    Simulates querying the 'exceptions' table in App Insights:
        exceptions
        | where operation_Name == <operation_name>
        | where timestamp > ago(<lookback>m)
        | summarize Count=count() by type, outerMessage
    """
    MOCK = {
        ("appins-etl-prod", "RawIngestActivity", 30): {
            "app": "appins-etl-prod",
            "operation": "RawIngestActivity",
            "total_exceptions": 289,
            "exception_types": [
                {"type": "System.Data.SqlClient.SqlException", "count": 241, "sample_message": "Connection pool exhausted after 30s timeout"},
                {"type": "System.IO.IOException",              "count": 38,  "sample_message": "Unable to read data from transport connection"},
                {"type": "System.NullReferenceException",      "count": 10,  "sample_message": "Value was null at TransformStep.Execute()"},
            ],
            "first_exception_at": "2026-08-06T05:44:12Z",
            "exceptions_new_in_last_window": True,
        },
        ("appins-etl-prod", "TransformSilverActivity", 30): {
            "app": "appins-etl-prod",
            "operation": "TransformSilverActivity",
            "total_exceptions": 1,
            "exception_types": [
                {"type": "System.ArgumentException", "count": 1, "sample_message": "Invalid date format in column 'event_date'"},
            ],
            "first_exception_at": "2026-08-06T06:50:00Z",
            "exceptions_new_in_last_window": False,
        },
        ("appins-etl-prod", "LoadGoldActivity", 30): {
            "app": "appins-etl-prod",
            "operation": "LoadGoldActivity",
            "total_exceptions": 0,
            "exception_types": [],
            "first_exception_at": None,
            "exceptions_new_in_last_window": False,
        },
        ("appins-etl-prod", "EventProcessorActivity", 30): {
            "app": "appins-etl-prod",
            "operation": "EventProcessorActivity",
            "total_exceptions": 21,
            "exception_types": [
                {"type": "Newtonsoft.Json.JsonReaderException", "count": 14, "sample_message": "Unexpected token 'event_version' at path root"},
                {"type": "SchemaRegistry.SchemaNotFoundException", "count": 7, "sample_message": "Schema v4.1 not found in registry"},
            ],
            "first_exception_at": "2026-08-06T06:10:05Z",
            "exceptions_new_in_last_window": True,
        },
    }
    return MOCK.get(
        (app_name, operation_name, lookback_minutes),
        {"error": f"No App Insights exception data for {app_name}/{operation_name}"},
    )


def get_appinsights_dependency_failures(app_name: str, dependency_type: str, lookback_minutes: int) -> dict:
    """Fetch Application Insights dependency call failure rates for external calls made by the ETL.

    Simulates querying the 'dependencies' table:
        dependencies
        | where type == <dependency_type>
        | where timestamp > ago(<lookback>m)
        | summarize FailureRate=countif(success==false)*100.0/count(),
                    AvgDurationMs=avg(duration)
    """
    MOCK = {
        ("appins-etl-prod", "SQL", 30): {
            "app": "appins-etl-prod",
            "dependency_type": "SQL",
            "total_calls": 1840,
            "failed_calls": 376,
            "failure_rate_pct": 20.4,
            "baseline_failure_rate_pct": 0.3,
            "avg_duration_ms": 28400,
            "baseline_avg_duration_ms": 320,
            "anomaly": True,
        },
        ("appins-etl-prod", "HTTP", 30): {
            "app": "appins-etl-prod",
            "dependency_type": "HTTP",
            "total_calls": 220,
            "failed_calls": 3,
            "failure_rate_pct": 1.4,
            "baseline_failure_rate_pct": 1.0,
            "avg_duration_ms": 410,
            "baseline_avg_duration_ms": 390,
            "anomaly": False,
        },
        ("appins-etl-prod", "Azure SDK", 30): {
            "app": "appins-etl-prod",
            "dependency_type": "Azure SDK",
            "total_calls": 540,
            "failed_calls": 0,
            "failure_rate_pct": 0.0,
            "baseline_failure_rate_pct": 0.1,
            "avg_duration_ms": 180,
            "baseline_avg_duration_ms": 200,
            "anomaly": False,
        },
        ("appins-etl-prod", "Schema Registry", 30): {
            "app": "appins-etl-prod",
            "dependency_type": "Schema Registry",
            "total_calls": 98,
            "failed_calls": 21,
            "failure_rate_pct": 21.4,
            "baseline_failure_rate_pct": 0.0,
            "avg_duration_ms": 3200,
            "baseline_avg_duration_ms": 45,
            "anomaly": True,
        },
    }
    return MOCK.get(
        (app_name, dependency_type, lookback_minutes),
        {"error": f"No dependency data for {app_name}/{dependency_type}"},
    )


def get_appinsights_custom_metrics(app_name: str, metric_name: str, lookback_minutes: int) -> dict:
    """Fetch a custom metric tracked via Application Insights TrackMetric() in the ETL application.

    Common ETL custom metrics:
      - rows_processed_per_second
      - transform_rejection_rate_pct
      - checkpoint_lag_seconds
      - batch_size_variance_pct
    """
    MOCK = {
        ("appins-etl-prod", "rows_processed_per_second", 30): {
            "metric": "rows_processed_per_second",
            "current_avg": 38,
            "baseline_avg": 4200,
            "min_last_window": 0,
            "max_last_window": 210,
            "anomaly": True,
            "deviation_pct": -99.1,
            "note": "Throughput near zero — consistent with SQL connection pool exhaustion",
        },
        ("appins-etl-prod", "transform_rejection_rate_pct", 30): {
            "metric": "transform_rejection_rate_pct",
            "current_avg": 0.4,
            "baseline_avg": 0.5,
            "min_last_window": 0.1,
            "max_last_window": 0.8,
            "anomaly": False,
            "deviation_pct": -20.0,
            "note": "Within normal bounds",
        },
        ("appins-etl-prod", "checkpoint_lag_seconds", 30): {
            "metric": "checkpoint_lag_seconds",
            "current_avg": 1840,
            "baseline_avg": 12,
            "min_last_window": 420,
            "max_last_window": 3600,
            "anomaly": True,
            "deviation_pct": 15233.0,
            "note": "Checkpoint lag exploding — consumer stalled, likely schema mismatch",
        },
        ("appins-etl-prod", "batch_size_variance_pct", 30): {
            "metric": "batch_size_variance_pct",
            "current_avg": 2.1,
            "baseline_avg": 2.4,
            "min_last_window": 1.8,
            "max_last_window": 2.9,
            "anomaly": False,
            "deviation_pct": -12.5,
            "note": "Within normal bounds",
        },
    }
    return MOCK.get(
        (app_name, metric_name, lookback_minutes),
        {"error": f"No custom metric data for {app_name}/{metric_name}"},
    )


def query_log_analytics_custom_etl_logs(workspace_id: str, log_table: str, lookback_minutes: int) -> dict:
    """Query a custom ETL log table in Log Analytics for application-written structured logs.

    Simulates querying a custom table like:
        ETLPipelineLogs_CL
        | where TimeGenerated > ago(<lookback>m)
        | where Level_s in ('ERROR','WARN')
        | summarize Count=count() by Component_s, Level_s, Message_s
    """
    MOCK = {
        ("ws-etl-prod-001", "ETLPipelineLogs_CL", 30): {
            "workspace_id": "ws-etl-prod-001",
            "table": "ETLPipelineLogs_CL",
            "total_warn_error_logs": 408,
            "baseline_warn_error_per_30min": 6,
            "top_log_entries": [
                {"component": "ConnectionPoolManager", "level": "ERROR", "count": 241, "message": "Pool exhausted: no available connections after 30s"},
                {"component": "RawIngestWorker",      "level": "ERROR", "count": 58,  "message": "Batch failed after 3 retries — aborting chunk"},
                {"component": "SchemaValidator",      "level": "WARN",  "count": 62,  "message": "Unknown field 'event_version' — skipping column"},
                {"component": "CheckpointWriter",     "level": "WARN",  "count": 47,  "message": "Checkpoint write delayed >60s — consumer may be stalled"},
            ],
            "anomaly": True,
            "rate_multiplier": 68.0,
        },
        ("ws-etl-prod-001", "ETLPipelineLogs_CL", 5): {
            "workspace_id": "ws-etl-prod-001",
            "table": "ETLPipelineLogs_CL",
            "total_warn_error_logs": 1,
            "baseline_warn_error_per_30min": 6,
            "top_log_entries": [],
            "anomaly": False,
            "rate_multiplier": 1.0,
        },
    }
    return MOCK.get(
        (workspace_id, log_table, lookback_minutes),
        {"error": f"No custom log data for {workspace_id}/{log_table}"},
    )


# ---------------------------------------------------------------------------
# TOOL REGISTRY
# ---------------------------------------------------------------------------

TOOL_FUNCTIONS = {
    "query_log_analytics_etl_errors":      query_log_analytics_etl_errors,
    "query_log_analytics_latency_trend":   query_log_analytics_latency_trend,
    "get_appinsights_exception_telemetry": get_appinsights_exception_telemetry,
    "get_appinsights_dependency_failures": get_appinsights_dependency_failures,
    "get_appinsights_custom_metrics":      get_appinsights_custom_metrics,
    "query_log_analytics_custom_etl_logs": query_log_analytics_custom_etl_logs,
}

TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "query_log_analytics_etl_errors",
            "description": (
                "Run a KQL-based query against Azure Log Analytics to retrieve ETL pipeline "
                "error counts, top error messages, and the time the error spike began. "
                "Compares current error rate against the 30-min baseline."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "workspace_id":       {"type": "string", "description": "Log Analytics workspace ID"},
                    "pipeline_name":      {"type": "string", "description": "ETL pipeline name"},
                    "lookback_minutes":   {"type": "integer", "description": "Lookback window in minutes (e.g. 30)"},
                },
                "required": ["workspace_id", "pipeline_name", "lookback_minutes"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "query_log_analytics_latency_trend",
            "description": (
                "Query Azure Log Analytics for ETL pipeline activity duration percentiles "
                "(p50, p95, p99) over the lookback window vs historical baseline. "
                "Detects latency regressions with a regression_factor_p95 multiplier."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "workspace_id":     {"type": "string", "description": "Log Analytics workspace ID"},
                    "pipeline_name":    {"type": "string", "description": "ETL pipeline name"},
                    "lookback_minutes": {"type": "integer", "description": "Lookback window in minutes"},
                },
                "required": ["workspace_id", "pipeline_name", "lookback_minutes"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_appinsights_exception_telemetry",
            "description": (
                "Fetch Application Insights exception telemetry for a specific ETL operation. "
                "Returns total exception count, breakdown by exception type with sample messages, "
                "and whether new exception types appeared in the current window."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "app_name":         {"type": "string", "description": "Application Insights resource name"},
                    "operation_name":   {"type": "string", "description": "App Insights operation_Name value"},
                    "lookback_minutes": {"type": "integer", "description": "Lookback window in minutes"},
                },
                "required": ["app_name", "operation_name", "lookback_minutes"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_appinsights_dependency_failures",
            "description": (
                "Fetch Application Insights dependency call failure rates and average duration "
                "for a specific dependency type (SQL, HTTP, Azure SDK, Schema Registry, etc.) "
                "made by the ETL application. Compares against baseline failure rate."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "app_name":         {"type": "string", "description": "Application Insights resource name"},
                    "dependency_type":  {"type": "string", "description": "Dependency type (e.g. SQL, HTTP, Schema Registry)"},
                    "lookback_minutes": {"type": "integer", "description": "Lookback window in minutes"},
                },
                "required": ["app_name", "dependency_type", "lookback_minutes"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_appinsights_custom_metrics",
            "description": (
                "Fetch a custom metric tracked via Application Insights TrackMetric() in the ETL "
                "application code. Common metrics: rows_processed_per_second, "
                "transform_rejection_rate_pct, checkpoint_lag_seconds, batch_size_variance_pct. "
                "Returns current average vs baseline and anomaly flag."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "app_name":         {"type": "string", "description": "Application Insights resource name"},
                    "metric_name":      {"type": "string", "description": "Custom metric name"},
                    "lookback_minutes": {"type": "integer", "description": "Lookback window in minutes"},
                },
                "required": ["app_name", "metric_name", "lookback_minutes"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "query_log_analytics_custom_etl_logs",
            "description": (
                "Query a custom ETL application log table in Log Analytics "
                "(e.g. ETLPipelineLogs_CL) for structured WARN/ERROR entries written by "
                "the ETL application. Returns top log messages by component and severity, "
                "total count vs baseline, and an anomaly flag."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "workspace_id":     {"type": "string", "description": "Log Analytics workspace ID"},
                    "log_table":        {"type": "string", "description": "Custom log table name (e.g. ETLPipelineLogs_CL)"},
                    "lookback_minutes": {"type": "integer", "description": "Lookback window in minutes"},
                },
                "required": ["workspace_id", "log_table", "lookback_minutes"],
            },
        },
    },
]


# ---------------------------------------------------------------------------
# SYSTEM PROMPT
# ---------------------------------------------------------------------------

SYSTEM_PROMPT = """
You are an ETL Pipeline Anomaly Detection Agent. You investigate anomalies in
running ETL pipelines using Azure Log Analytics KQL query results and Application
Insights telemetry — the two primary observability sources.

AVAILABLE TOOLS

Azure Log Analytics tools (KQL-backed):
  1. query_log_analytics_etl_errors      -> error counts, top messages, spike start time
  2. query_log_analytics_latency_trend   -> p50/p95/p99 durations vs baseline
  3. query_log_analytics_custom_etl_logs -> structured app logs (WARN/ERROR) from custom table

Application Insights tools:
  4. get_appinsights_exception_telemetry  -> exception types, counts, new-in-window flag
  5. get_appinsights_dependency_failures  -> SQL/HTTP/SDK dependency failure rate vs baseline
  6. get_appinsights_custom_metrics       -> custom TrackMetric() values (throughput, lag, etc.)

INVESTIGATION APPROACH
1. Start with Log Analytics error query — is there a spike above baseline?
2. Check Log Analytics latency trend — is p95 regressed beyond normal variance?
3. Pull App Insights exceptions — are new exception types appearing?
4. Check App Insights dependency failures — is an external call (SQL/Schema Registry) failing?
5. Check App Insights custom metrics — do throughput or lag metrics confirm the anomaly?
6. Query the custom ETL log table — what do application-written structured logs say?
7. Only after cross-checking, issue a verdict.

CORROBORATION GUARDRAIL  —  CORE RULE
NEVER dismiss a telemetry spike as transient noise based on a single source alone.
A spike must be actively ruled out by checking correlated sources:
  - If Log Analytics shows error spike AND App Insights confirms a new exception type
    on the same operation — that is a CONFIRMED ANOMALY, not a blip.
  - If only one source shows an anomaly and all others are within normal range,
    classify as ANOMALY_SUSPECTED and investigate further before escalating.
  - If a dependency failure rate exceeds 5× baseline AND a custom metric deviates
    >50% from baseline simultaneously — that is always ANOMALY_CONFIRMED.
  - Never declare NO_ANOMALY without checking at least 3 distinct telemetry sources.

TERMINAL VERDICTS (pick exactly one)
  NO_ANOMALY         : All telemetry sources within normal bounds (after ≥3 sources checked).
  ANOMALY_SUSPECTED  : One source shows deviation; others don’t clearly corroborate;
                       recommend increasing monitoring frequency.
  ANOMALY_CONFIRMED  : Two or more corroborating signals confirm the anomaly.
                       Identify the ROOT CAUSE signal and pipeline component.
  ESCALATE_NOW       : Anomaly is confirmed AND throughput/checkpoint metrics show
                       pipeline is operationally stalled or data loss is possible.

OUTPUT FORMAT
End with exactly this block:

VERDICT: <NO_ANOMALY | ANOMALY_SUSPECTED | ANOMALY_CONFIRMED | ESCALATE_NOW>
PIPELINE: <pipeline name>
ROOT_CAUSE_SIGNAL: <the telemetry source + metric that first indicated the anomaly>
ROOT_CAUSE_COMPONENT: <pipeline component or dependency type>
CONFIDENCE: <HIGH | MEDIUM | LOW>
CORROBORATING_SIGNALS:
  - <source>: <specific value vs baseline>
  - <source>: <specific value vs baseline>
REASON: <one paragraph citing exact metric values, error counts, and how the
         corroboration guardrail was applied>
REMEDIATION: <concrete immediate steps to resolve the anomaly>
"""


# ---------------------------------------------------------------------------
# AGENTIC LOOP
# ---------------------------------------------------------------------------

MAX_STEPS = 20


def run_agent(scenario_label: str, user_message: str, model: str = "llama3.1") -> None:
    print(f"\n{'='*72}")
    print(f" ETL Pipeline Anomaly Detection Agent — Day 23")
    print(f" Scenario : {scenario_label}")
    print(f" Model    : {model}")
    print(f"{'='*72}\n")

    messages = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user",   "content": user_message},
    ]

    for step in range(1, MAX_STEPS + 1):
        response = ollama.chat(
            model=model,
            messages=messages,
            tools=TOOLS,
        )

        msg = response["message"]
        tool_calls = msg.get("tool_calls") or []

        if not tool_calls:
            print(f"[Step {step}] Final answer:\n")
            print(msg["content"])
            break

        messages.append({
            "role": "assistant",
            "content": msg.get("content", ""),
            "tool_calls": tool_calls,
        })

        for tc in tool_calls:
            fn_name = tc["function"]["name"]
            fn_args = tc["function"].get("arguments", {})
            if isinstance(fn_args, str):
                fn_args = json.loads(fn_args)

            print(f"[Step {step}] Tool → {fn_name}({fn_args})")

            result = (
                TOOL_FUNCTIONS[fn_name](**fn_args)
                if fn_name in TOOL_FUNCTIONS
                else {"error": f"Unknown tool: {fn_name}"}
            )

            print(f"           Result: {json.dumps(result, indent=2)}\n")
            messages.append({"role": "tool", "content": json.dumps(result)})

    else:
        print("[AGENT] Max steps reached — auto-escalating.")
        print("VERDICT: ESCALATE_NOW")
        print("REASON: Agent reached max investigation steps without a conclusive verdict.")


# ---------------------------------------------------------------------------
# SCENARIOS
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    MODEL = "llama3.1"   # or: qwen2.5

    SCENARIOS = [
        (
            # Scenario 1: SQL connection pool exhaustion — error spike 78x + latency 11x + exceptions + dependency failure
            "pl_raw_ingest | SQL connection pool exhaustion — full corroboration",
            (
                "Investigate anomalies in pipeline 'pl_raw_ingest'. "
                "Log Analytics workspace: 'ws-etl-prod-001', lookback: 30 minutes. "
                "App Insights app: 'appins-etl-prod', operation: 'RawIngestActivity'. "
                "Check SQL dependency failures and the custom metric 'rows_processed_per_second'. "
                "Also query custom log table 'ETLPipelineLogs_CL'. "
                "Apply the corroboration guardrail — do not dismiss any spike without cross-checking."
            ),
        ),
        (
            # Scenario 2: Schema registry failure on event processor — latency 10x + new exception types + dep failure
            "pl_event_processor | Schema Registry failure — new exception type + checkpoint lag",
            (
                "Investigate anomalies in pipeline 'pl_event_processor'. "
                "Log Analytics workspace: 'ws-etl-prod-001', lookback: 30 minutes. "
                "App Insights app: 'appins-etl-prod', operation: 'EventProcessorActivity'. "
                "Check Schema Registry dependency failures and the custom metric 'checkpoint_lag_seconds'. "
                "Apply the corroboration guardrail strictly."
            ),
        ),
        (
            # Scenario 3: pl_transform_silver — all telemetry healthy — NO_ANOMALY expected
            "pl_transform_silver | all telemetry within normal bounds",
            (
                "Investigate anomalies in pipeline 'pl_transform_silver'. "
                "Log Analytics workspace: 'ws-etl-prod-001', lookback: 30 minutes. "
                "App Insights app: 'appins-etl-prod', operation: 'TransformSilverActivity'. "
                "Check HTTP dependency failures and custom metric 'transform_rejection_rate_pct'. "
                "Apply the corroboration guardrail — check at least 3 sources before declaring NO_ANOMALY."
            ),
        ),
        (
            # Scenario 4: pl_load_gold — all clean — verify full sweep produces NO_ANOMALY
            "pl_load_gold | clean pipeline — full telemetry sweep",
            (
                "Investigate anomalies in pipeline 'pl_load_gold'. "
                "Log Analytics workspace: 'ws-etl-prod-001', lookback: 30 minutes. "
                "App Insights app: 'appins-etl-prod', operation: 'LoadGoldActivity'. "
                "Check Azure SDK dependency failures and custom metric 'batch_size_variance_pct'. "
                "Apply the corroboration guardrail — must check at least 3 sources before NO_ANOMALY."
            ),
        ),
    ]

    for label, user_msg in SCENARIOS:
        run_agent(label, user_msg, model=MODEL)
        print("\n" + "-" * 72 + "\n")
