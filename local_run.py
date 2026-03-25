"""Local test runner — fetches real Azure data and prints it, no Spark/Iceberg needed.

Azure credentials (tenant_id, client_id, client_secret) are fetched from
AWS Secrets Manager. Make sure you have valid AWS credentials configured
(e.g., via AWS_PROFILE or environment variables).

Configure SUBSCRIPTION_IDS below, then just run:
    python local_run.py
"""

import argparse
import json
import logging
import os

import pandas as pd

from bronze.config.job_params import JobParams
from bronze.services.base import AzureServiceRunner
from bronze.services.registry import get_service_definition
import bronze.services  # noqa: F401 — triggers registration

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s — %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("local_run")

# Silence noisy libraries
logging.getLogger("azure").setLevel(logging.WARNING)
logging.getLogger("azure.identity").setLevel(logging.WARNING)
logging.getLogger("azure.core").setLevel(logging.WARNING)
logging.getLogger("msal").setLevel(logging.WARNING)
logging.getLogger("urllib3").setLevel(logging.WARNING)
logging.getLogger("botocore").setLevel(logging.WARNING)
logging.getLogger("boto3").setLevel(logging.WARNING)

# ---------------------------------------------------------------------------
# Configure your subscription IDs here
# ---------------------------------------------------------------------------
SUBSCRIPTION_IDS = [
    "02d431a9-f0b4-4c39-aa57-345300a5fb09",
    "f54772c4-b594-4cd7-8698-fd8e8579b6f5",
    "93fcf901-800c-4112-a56c-32fb40fc907f",
    "d9be0993-f75d-4b07-9ef2-72007a77f742",
    "69fc3885-7797-4f0b-922a-2d6565cb8bed",
    "f685d077-fb1f-4a25-82a2-bb00ca9f24a0",
    "9796af92-5b6c-4bc4-ac0d-ae6130ecbd7c",
    "4ca40676-9641-42d0-abce-2c9930876d68",
    "f18d779f-3856-427b-bed2-8acde42c1d9f",
]


def build_params(subscription_id: str, args) -> JobParams:
    """Build JobParams for a single subscription."""
    return JobParams(
        job_name="local-test",
        window_days=args.window_days,
        active_services=[s.strip().upper() for s in args.services.split(",")],
        subscription_id=subscription_id,
        client_id=args.client_id,
        additional_client_id=getattr(args, "additional_client_id", ""),
        iceberg_catalog="local",
        iceberg_database="local",
        s3_bucket="local",
    )


def print_table(name: str, records: list, max_rows: int) -> None:
    """Pretty-print records as a pandas DataFrame."""
    if not records:
        print(f"\n{'='*60}")
        print(f"  {name}: (empty — 0 records)")
        print(f"{'='*60}")
        return

    df = pd.DataFrame(records)
    print(f"\n{'='*60}")
    print(f"  {name}: {len(records)} records, {len(df.columns)} columns")
    print(f"{'='*60}")
    print(f"  Columns: {list(df.columns)}")
    print()
    with pd.option_context("display.max_columns", None, "display.width", 200, "display.max_colwidth", 40):
        print(df.head(max_rows).to_string(index=False))
    if len(records) > max_rows:
        print(f"  ... and {len(records) - max_rows} more rows")
    print()


def main():
    parser = argparse.ArgumentParser(description="Local test runner for Azure bronze ingestion")
    parser.add_argument("--services", default="Azure Data Factory v2", help="Comma-separated service names (default: VM)")
    parser.add_argument("--window-days", type=int, default=3, help="Metrics lookback days (default: 7)")
    parser.add_argument("--max-resources", type=int, default=0, help="Limit metrics fetch to first N resources (0=all)")
    parser.add_argument("--max-rows", type=int, default=20, help="Max rows to display per table (default: 20)")
    parser.add_argument("--client-id", default="local-test", help="Client ID for metadata stamping")
    parser.add_argument("--additional-client-id", default="", help="Optional second client_id to duplicate data under")
    parser.add_argument("--json", action="store_true", help="Output raw JSON instead of tables")
    parser.add_argument("--csv", nargs="?", const="output", default=None,
                        help="Save tables as CSV files in the given directory (default: output/)")
    args = parser.parse_args()

    for subscription_id in SUBSCRIPTION_IDS:
        print(f"\n{'#'*60}")
        print(f"  Subscription: {subscription_id}")
        print(f"{'#'*60}")

        params = build_params(subscription_id, args)

        for service_name in params.active_services:
            definition = get_service_definition(service_name)
            if definition is None:
                logger.error("Unknown service '%s'. Available: %s",
                             service_name,
                             ", ".join(__import__("bronze.services.registry", fromlist=["list_registered_services"]).list_registered_services()))
                continue

            logger.info("Fetching %s data (window=%d days)...", service_name, params.window_days)

            runner = AzureServiceRunner(
                spark=None, params=params, definition=definition, dry_run=True
            )
            results = runner.run()

            # If max_resources is set, truncate metrics to only cover those resources
            if args.max_resources > 0 and definition.metrics:
                resource_table = definition.resource_fetchers[0].table_config.table_name
                metrics_table = definition.metrics.table_config.table_name
                if resource_table in results and metrics_table in results:
                    limited_ids = {
                        r.get(definition.metrics.resource_id_field)
                        for r in results[resource_table][: args.max_resources]
                    }
                    results[metrics_table] = [
                        m for m in results[metrics_table]
                        if m.get("resource_id") in limited_ids
                    ]

            if args.csv:
                os.makedirs(args.csv, exist_ok=True)
                for table_name, records in results.items():
                    if not records:
                        continue
                    filepath = os.path.join(args.csv, f"{table_name}.csv")
                    pd.DataFrame(records).to_csv(filepath, index=False)
                    logger.info("Saved %d records → %s", len(records), filepath)
            elif args.json:
                print(json.dumps(results, indent=2, default=str))
            else:
                for table_name, records in results.items():
                    print_table(table_name, records, args.max_rows)


if __name__ == "__main__":
    main()
