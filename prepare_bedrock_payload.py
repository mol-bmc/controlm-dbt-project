"""
prepare_bedrock_payload.py

Job A in the Flight Analytics pipeline. Runs as a Control-M Python job
on the GCP-side agent, downstream of `dbt test` success.

Reads three curated mart slices from BigQuery, assembles a structured
input payload for the Bedrock Agent, and writes it to GCS. From there
the Control-M MFT plug-in moves the payload across to S3, where the
Bedrock Agent plug-in picks it up.

Pipeline position:
    [dbt build/test]
        -> THIS JOB (BigQuery -> GCS)
            -> [MFT plug-in: GCS -> S3]
                -> [Bedrock Agent plug-in]
                    -> [MFT plug-in: S3 -> GCS]
                        -> [response_to_bigquery.py]
                            -> [QuickSight refresh]
                                -> [Email]

Exit codes (consumed by Control-M):
    0 - payload written to GCS successfully
    2 - recoverable error (transient GCP failure, retry safe)
    3 - fatal data error (empty marts, schema drift) - DO NOT retry

Runtime dependencies:
    google-cloud-bigquery, google-cloud-storage, db-dtypes, pandas

Auth on the GCP agent:
    GOOGLE_APPLICATION_CREDENTIALS points at a service-account JSON
    with BigQuery Data Viewer + GCS storage.objectCreator on the target
    bucket. No AWS credentials required — MFT handles the cross-cloud
    handoff using its own connection profile.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any

import pandas as pd
from google.cloud import bigquery, storage
from google.cloud.exceptions import GoogleCloudError

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DEFAULT_PROJECT    = "<gcp-project-id>"
DEFAULT_DATASET    = "dba_dataset"
DEFAULT_GCS_BUCKET = "<gcs-bucket-name>"
DEFAULT_GCS_PREFIX = "payloads"
TOP_N              = 50  # rows per mart, matches the upstream curated dbt queries

logger = logging.getLogger("prepare_bedrock_payload")


# ---------------------------------------------------------------------------
# BigQuery reads
# ---------------------------------------------------------------------------

def _fq(project: str, dataset: str, table: str) -> str:
    return f"`{project}.{dataset}.{table}`"


def read_mart_slices(
    client: bigquery.Client, project: str, dataset: str, top_n: int
) -> dict[str, pd.DataFrame]:
    """Read all three curated mart slices exposed for AI consumption."""
    queries = {
        "route_performance": f"""
            SELECT *
            FROM {_fq(project, dataset, 'mart_route_performance')}
            ORDER BY avg_arrival_delay DESC
            LIMIT {top_n}
        """,
        "airport_congestion": f"""
            SELECT *
            FROM {_fq(project, dataset, 'mart_airport_congestion')}
            ORDER BY congestion_score DESC
            LIMIT {top_n}
        """,
        "delay_cascade": f"""
            SELECT *
            FROM {_fq(project, dataset, 'mart_delay_cascade')}
            ORDER BY route_risk_score DESC
            LIMIT {top_n}
        """,
    }

    slices: dict[str, pd.DataFrame] = {}
    for name, sql in queries.items():
        df = client.query(sql).result().to_dataframe()
        if df.empty:
            raise RuntimeError(f"mart_{name} returned 0 rows - dbt run incomplete?")
        logger.info("Loaded mart_%s: %d rows", name, len(df))
        slices[name] = df
    return slices


def read_baseline(
    client: bigquery.Client, project: str, dataset: str
) -> dict[str, Any]:
    """Fleet-wide aggregates so Bedrock can phrase findings as relative to baseline."""
    sql = f"""
        SELECT
            SUM(total_flights)       AS total_flights,
            AVG(avg_departure_delay) AS fleet_avg_departure_delay,
            AVG(avg_arrival_delay)   AS fleet_avg_arrival_delay,
            SUM(cancelled_flights)   AS total_cancellations,
            SAFE_DIVIDE(
                SUM(cancelled_flights),
                NULLIF(SUM(total_flights), 0)
            ) AS fleet_cancellation_pct
        FROM {_fq(project, dataset, 'mart_route_performance')}
    """
    row = next(iter(client.query(sql).result()))
    return {k: (float(v) if isinstance(v, (int, float)) else v) for k, v in row.items()}


# ---------------------------------------------------------------------------
# Payload assembly
# ---------------------------------------------------------------------------

def build_payload(
    slices: dict[str, pd.DataFrame],
    baseline: dict[str, Any],
    report_date: str,
) -> dict[str, Any]:
    """
    Assemble the structured input that the Bedrock Agent will consume.

    Shape mirrors what worked in Phase 3: a top-level dict (not a stringified
    JSON) with named slices plus baseline context. The Bedrock Agent's prompt
    template references these keys directly.
    """
    return {
        "report_date": report_date,
        "baseline":    baseline,
        "instructions": {
            "task":     "agent_hotspot_analysis",
            "audience": "COO executive briefing",
            "focus":    "cross-mart patterns: airports appearing in multiple slices, airline-route concentrations, geographic clusters",
            "length":   "200-300 word executive summary plus structured findings",
            "severity_scale": ["normal", "elevated", "critical"],
        },
        "slices": {
            name: df.to_dict(orient="records")
            for name, df in slices.items()
        },
    }


# ---------------------------------------------------------------------------
# GCS write
# ---------------------------------------------------------------------------

def write_payload_to_gcs(
    payload: dict[str, Any],
    *,
    bucket: str,
    prefix: str,
    report_date: str,
) -> str:
    """Persist the payload to GCS where the MFT plug-in will pick it up."""
    blob_name = f"{prefix}/{report_date}/input.json"
    client    = storage.Client()
    blob      = client.bucket(bucket).blob(blob_name)
    blob.upload_from_string(
        json.dumps(payload, default=str),
        content_type="application/json",
    )
    uri = f"gs://{bucket}/{blob_name}"
    logger.info("Wrote payload to %s", uri)
    return uri


# ---------------------------------------------------------------------------
# Main / CLI
# ---------------------------------------------------------------------------

def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Assemble Bedrock Agent input from BigQuery marts.")
    p.add_argument("--project",     default=DEFAULT_PROJECT)
    p.add_argument("--dataset",     default=DEFAULT_DATASET)
    p.add_argument("--gcs-bucket",  default=DEFAULT_GCS_BUCKET)
    p.add_argument("--gcs-prefix",  default=DEFAULT_GCS_PREFIX)
    p.add_argument("--top-n",       default=TOP_N, type=int)
    p.add_argument(
        "--report-date",
        default=datetime.now(timezone.utc).date().isoformat(),
        help="ISO date for the payload (default: today UTC)",
    )
    p.add_argument(
        "--dry-run",
        action="store_true",
        help="Build the payload and print a sample to stdout; skip the GCS write",
    )
    p.add_argument("--log-level", default="INFO")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=args.log_level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    # 1) BigQuery reads
    try:
        bq = bigquery.Client(project=args.project)
        slices   = read_mart_slices(bq, args.project, args.dataset, args.top_n)
        baseline = read_baseline(bq, args.project, args.dataset)
    except GoogleCloudError as e:
        logger.error("BigQuery read failed: %s", e)
        return 2
    except RuntimeError as e:
        logger.error("Data validation failed: %s", e)
        return 3

    # 2) Assemble payload
    payload = build_payload(slices, baseline, args.report_date)

    if args.dry_run:
        # Truncate slices for readable dry-run output
        preview = {
            **payload,
            "slices": {
                k: f"<{len(v)} rows>" for k, v in payload["slices"].items()
            },
        }
        print(json.dumps(preview, indent=2, default=str))
        return 0

    # 3) Write to GCS
    try:
        uri = write_payload_to_gcs(
            payload,
            bucket      = args.gcs_bucket,
            prefix      = args.gcs_prefix,
            report_date = args.report_date,
        )
    except GoogleCloudError as e:
        logger.error("GCS write failed: %s", e)
        return 2

    logger.info("Done. Payload at %s, ready for MFT handoff to S3.", uri)
    return 0


if __name__ == "__main__":
    sys.exit(main())