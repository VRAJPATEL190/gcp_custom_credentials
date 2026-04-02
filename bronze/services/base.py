import logging
from dataclasses import dataclass
from typing import Callable, Optional

from bronze.auth.azure_auth import get_azure_credential
from bronze.config.job_params import JobParams
from bronze.config.table_config import TableConfig
from bronze.core.iceberg import delete_from_iceberg, save_to_iceberg, write_to_iceberg
from bronze.core.metadata import stamp_metadata
from bronze.utils.metrics import fetch_metrics

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ResourceFetcher:
    """Declares how to fetch one type of resource from Azure SDK."""

    sdk_client_class: type
    list_method: str  # dot-path, e.g. "virtual_machines.list_all"
    field_mapping: dict  # azure_attr dot-path → output field name
    table_config: TableConfig
    fallback_list_method: Optional[str] = None  # per-RG fallback
    filter_fn: Optional[Callable] = None


@dataclass(frozen=True)
class MetricSpec:
    """Declares a single metric to fetch from Azure Monitor.

    aggregation: passed directly to Azure Monitor (e.g. Average, Maximum, Minimum, Total, Count)
    interval: Azure Monitor granularity (e.g. PT1H, PT5M, P1D)
    """

    metric_name: str
    unit: str = ""  # e.g. "Percent", "Bytes", "Count"
    aggregation: str = "Average"  # e.g. "Average", "Maximum", "Minimum", "Total", "Count"
    interval: str = "PT1H"  # Azure Monitor interval, e.g. "PT1H", "PT5M", "P1D"


@dataclass(frozen=True)
class MetricDefinition:
    """Declares what metrics to collect for a service's primary resources."""

    metric_specs: list  # list of MetricSpec
    resource_id_field: str  # field name in fetched records holding the Azure resource ID
    table_config: TableConfig
    daily_percentile: float = 0.90  # percentile for PT5M hourly aggregation (0.0–1.0)


@dataclass(frozen=True)
class ServiceDefinition:
    """Complete declaration of an Azure service — pure config, no logic."""

    name: str  # e.g. "VM"
    namespace: str  # e.g. "Microsoft.Compute/virtualMachines"
    resource_fetchers: list  # list of ResourceFetcher
    metrics: Optional[MetricDefinition] = None


# ---------------------------------------------------------------------------
# Shared daily metrics table configs — all services write to these
# ---------------------------------------------------------------------------

_DAILY_METRICS_SCHEMA = {
    "account_id": "string",
    "aggregation_type": "string",
    "client_id": "string",
    "cloud_name": "string",
    "date": "string",
    "ingestion_timestamp": "string",
    "job_runtime_utc": "timestamp",
    "metric_date": "string",
    "metric_name": "string",
    "metric_unit": "string",
    "metric_value": "double",
    "namespace": "string",
    "region": "string",
    "resource_id": "string",
    "resource_name": "string",
    "service_name": "string",
    "unit": "string",
    "year_month": "string",
}

DAILY_METRICS_TABLE = TableConfig(
    table_name="bronze_azure_metrics",
    s3_path_suffix="azure/metrics_daily",
    key_columns=("client_id", "account_id", "resource_id", "metric_date", "metric_name", "aggregation_type"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema=_DAILY_METRICS_SCHEMA,
)

DAILY_METRICS_TABLE_V2 = TableConfig(
    table_name="bronze_azure_daily_metrics",
    s3_path_suffix="azure/daily_metrics",
    key_columns=("client_id", "account_id", "resource_id", "metric_date", "metric_name", "aggregation_type"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema=_DAILY_METRICS_SCHEMA,
)


def _resolve_attr(obj, dot_path: str):
    """Navigate a dot-separated attribute path on an object.

    Handles both object attributes and dict keys at each level.
    Returns None if any segment is missing.
    """
    current = obj
    for segment in dot_path.split("."):
        if current is None:
            return None
        if isinstance(current, dict):
            current = current.get(segment)
        else:
            current = getattr(current, segment, None)
    return current


def _resolve_method(obj, dot_path: str):
    """Navigate a dot-separated path to reach a callable method on an SDK client."""
    current = obj
    for segment in dot_path.split("."):
        current = getattr(current, segment)
    return current


class AzureServiceRunner:
    """Executes a ServiceDefinition: fetches resources, metrics, saves to Iceberg.

    This is the single class that does ALL the work. Services are just config.
    """

    def __init__(self, spark, params: JobParams, definition: ServiceDefinition, dry_run: bool = False):
        self.spark = spark
        self.params = params
        self.definition = definition
        self.dry_run = dry_run
        self.credential = get_azure_credential()

    def run(self) -> dict:
        """Run the service. Returns a dict of fetched data keyed by table name.

        In dry_run mode, skips Iceberg saves and just returns the data.
        """
        logger.info("Running service: %s", self.definition.name)

        results = {}
        primary_resources = []
        for i, fetcher in enumerate(self.definition.resource_fetchers):
            resources = self._fetch_resources(fetcher)
            results[fetcher.table_config.table_name] = resources
            if not self.dry_run:
                save_to_iceberg(self.spark, resources, fetcher.table_config, self.params)
            if i == 0:
                primary_resources = resources

        if self.definition.metrics and primary_resources:
            metrics = self._fetch_all_metrics(primary_resources)
            results[self.definition.metrics.table_config.table_name] = metrics
            if not self.dry_run:
                save_to_iceberg(
                    self.spark, metrics, self.definition.metrics.table_config, self.params
                )
                self._save_daily_metrics()

        logger.info("Completed service: %s", self.definition.name)
        return results

    def _fetch_resources(self, fetcher: ResourceFetcher) -> list:
        """Fetch resources using the SDK client and method declared in the fetcher config."""
        client = fetcher.sdk_client_class(
            self.credential, self.params.subscription_id
        )

        list_fn = _resolve_method(client, fetcher.list_method)
        raw_items = list(list_fn())

        # Fallback: if primary list returns nothing and a fallback is configured,
        # iterate over resource groups
        if not raw_items and fetcher.fallback_list_method:
                logger.info(
                    "Primary list returned 0 results for %s, trying per-RG fallback.",
                    fetcher.list_method,
                )
                raw_items = self._fetch_via_resource_groups(client, fetcher)

        from datetime import datetime, timezone

        job_runtime_utc = datetime.now(timezone.utc)

        import json

        records = []
        for item in raw_items:
            record = {}
            for azure_path, output_field in fetcher.field_mapping.items():
                value = _resolve_attr(item, azure_path)
                if isinstance(value, (dict, list)):
                    value = json.dumps(value)
                elif value is not None and type(value) not in (str, int, float, bool):
                    print(f"Coercing value of type {type(value)}, Value: {value} to str for field {output_field}")
                    # Azure SDK enums (e.g. SkuName, ZoneRedundancy, PublicNetworkAccess)
                    # subclass str or int, so isinstance(value, str) returns True for them —
                    # but razorvine (Spark's JVM-side unpickler) still sees them as Python
                    # class objects and fails to reconstruct them on executors.
                    # Using type(value) exact-match (not isinstance) catches these subclasses
                    # and coerces them to plain built-in str/int/float/bool primitives that
                    # razorvine can safely round-trip.
                    value = str(value)
                record[output_field] = value
            stamp_metadata(record, self.params)
            record["service_name"] = self.definition.name
            record["job_runtime_utc"] = job_runtime_utc

            # Extract resource_group from Azure resource ID
            resource_id = record.get("resource_id", "")
            if resource_id and "/resourceGroups/" in resource_id:
                record["resource_group"] = resource_id.split("/resourceGroups/")[1].split("/")[0]

            if fetcher.filter_fn and not fetcher.filter_fn(record):
                continue
            records.append(record)

        logger.info(
            "Fetched %d records via %s", len(records), fetcher.list_method
        )
        return records

    def _fetch_via_resource_groups(self, client, fetcher: ResourceFetcher) -> list:
        """Fallback: list resources per resource group when list_all returns nothing."""
        from azure.mgmt.resource import ResourceManagementClient

        resource_client = ResourceManagementClient(
            self.credential, self.params.subscription_id
        )
        all_items = []
        fallback_fn_name = fetcher.fallback_list_method

        for rg in resource_client.resource_groups.list():
            try:
                list_fn = _resolve_method(client, fallback_fn_name)
                items = list(list_fn(rg.name))
                all_items.extend(items)
            except Exception:
                logger.warning(
                    "Failed to list resources in RG %s via %s",
                    rg.name,
                    fallback_fn_name,
                    exc_info=True,
                )
        return all_items

    def _fetch_all_metrics(self, primary_resources: list) -> list:
        """Fetch metrics for all primary resources using parallel threads."""
        from concurrent.futures import ThreadPoolExecutor, as_completed
        from datetime import datetime, timezone

        from azure.mgmt.monitor import MonitorManagementClient

        metrics_def = self.definition.metrics
        monitor_client = MonitorManagementClient(
            self.credential, self.params.subscription_id
        )

        job_runtime_utc = datetime.now(timezone.utc)

        # Build a lookup from metric_name → unit
        unit_by_metric = {}
        for spec in metrics_def.metric_specs:
            if spec.metric_name not in unit_by_metric:
                unit_by_metric[spec.metric_name] = spec.unit

        def _fetch_one(resource: dict) -> list:
            resource_id = resource.get(metrics_def.resource_id_field)
            if not resource_id:
                return []

            resource_name = resource.get("resource_name", "")
            region = resource.get("region", "")

            rows = fetch_metrics(
                monitor_client=monitor_client,
                resource_id=resource_id,
                metric_specs=metrics_def.metric_specs,
                window_days=self.params.window_days,
            )
            for row in rows:
                stamp_metadata(row, self.params)
                row["resource_id"] = resource_id
                row["resource_name"] = resource_name
                row["service_name"] = self.definition.name
                row["namespace"] = self.definition.namespace
                row["region"] = region
                row["unit"] = unit_by_metric.get(row["metric_name"], "")
                row["metric_unit"] = row["unit"]
                row["date"] = row["timestamp"]  # full hourly timestamp from Azure Monitor
                row["metric_date"] = row["timestamp"][:10]  # YYYY-MM-DD
                row["job_runtime_utc"] = job_runtime_utc
                row.pop("timestamp", None)
            return rows

        all_metrics = []
        max_workers = min(20, len(primary_resources))
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(_fetch_one, resource): resource
                for resource in primary_resources
            }
            for future in as_completed(futures):
                try:
                    all_metrics.extend(future.result())
                except Exception:
                    resource = futures[future]
                    logger.warning(
                        "Failed to fetch metrics for resource %s",
                        resource.get("resource_id", "unknown"),
                        exc_info=True,
                    )

        logger.info(
            "Fetched %d metric rows for %d resources",
            len(all_metrics),
            len(primary_resources),
        )
        return all_metrics

    def _save_daily_metrics(self) -> None:
        """Aggregate raw metrics from bronze_azure_metrics_v2 to daily values
        and write to bronze_azure_metrics and bronze_azure_daily_metrics.

        Queries the Iceberg table (not in-memory data) so that accumulated data
        from all previous runs is included.

        PT5M/PT1H metrics: PERCENTILE_APPROX per hour -> AVG of hourly values per day.
        P1D metrics: use metric_value directly (already daily).
        Uses a rolling DELETE + INSERT pattern per service, scoped to window_days.
        """
        from datetime import datetime, timezone

        from pyspark.sql import functions as F

        metrics_def = self.definition.metrics
        source_table = metrics_def.table_config
        full_source = f"{self.params.iceberg_catalog}.{self.params.iceberg_database}.{source_table.table_name}"
        service_name = self.definition.name
        percentile = metrics_def.daily_percentile
        window_days = self.params.window_days

        if not self.spark.catalog.tableExists(full_source):
            logger.warning("Source metrics table %s does not exist, skipping daily aggregation.", full_source)
            return

        # Split metric specs into sub-daily (PT5M/PT1H) vs daily (P1D)
        sub_daily_metrics = []
        p1d_metrics = []
        for spec in metrics_def.metric_specs:
            if spec.interval == "P1D":
                p1d_metrics.append(spec)
            else:
                sub_daily_metrics.append(spec)

        date_filter = f"CAST(metric_date AS DATE) >= DATE_SUB(CURRENT_DATE(), {window_days})"
        daily_queries = []

        # --- Sub-daily path (PT5M/PT1H): hourly percentile -> daily AVG ---
        if sub_daily_metrics:
            sub_daily_names = ", ".join(f"'{s.metric_name}'" for s in sub_daily_metrics)

            hourly_query = f"""
            SELECT resource_id, metric_name, metric_date,
                AVG(hourly_value) as daily_avg_value
            FROM (
                SELECT resource_id, metric_name, metric_date,
                    HOUR(CAST(date AS TIMESTAMP)) as hr,
                    PERCENTILE_APPROX(metric_value, {percentile}) as hourly_value
                FROM {full_source}
                WHERE service_name = '{service_name}'
                  AND {date_filter}
                  AND metric_name IN ({sub_daily_names})
                  AND LOWER(aggregation_type) = 'average'
                GROUP BY resource_id, metric_name, metric_date, HOUR(CAST(date AS TIMESTAMP))
            ) hourly_agg
            GROUP BY resource_id, metric_name, metric_date
            """
            daily_queries.append(hourly_query)

        # --- P1D path: already daily, use metric_value directly ---
        if p1d_metrics:
            p1d_clauses = []
            for spec in p1d_metrics:
                p1d_clauses.append(
                    f"(metric_name = '{spec.metric_name}' AND LOWER(aggregation_type) = '{spec.aggregation.lower()}')"
                )
            p1d_filter = " OR ".join(p1d_clauses)

            p1d_query = f"""
            SELECT resource_id, metric_name, metric_date,
                metric_value as daily_avg_value
            FROM {full_source}
            WHERE service_name = '{service_name}'
              AND {date_filter}
              AND ({p1d_filter})
            """
            daily_queries.append(p1d_query)

        if not daily_queries:
            logger.info("No metrics to aggregate for service %s", service_name)
            return

        combined_query = " UNION ALL ".join(daily_queries)
        daily_df = self.spark.sql(combined_query)

        now_ts = datetime.now(timezone.utc)
        now_str = now_ts.strftime("%Y-%m-%d %H:%M:%S")

        # Build aggregation_type CASE expression from metric specs
        agg_type_map = {spec.metric_name: spec.aggregation for spec in metrics_def.metric_specs}
        agg_cases = " ".join(
            f"WHEN metric_name = '{m}' THEN '{a}'" for m, a in agg_type_map.items()
        )
        agg_type_expr = f"CASE {agg_cases} ELSE 'Average' END" if agg_cases else "'Average'"

        # Enrich with resource_name and region from the raw metrics table
        resource_lookup = self.spark.sql(f"""
            SELECT DISTINCT resource_id, resource_name, region
            FROM {full_source}
            WHERE service_name = '{service_name}'
              AND {date_filter}
        """)

        daily_df = (
            daily_df
            .join(resource_lookup, on="resource_id", how="left")
            .withColumn("client_id", F.lit(self.params.client_id))
            .withColumn("account_id", F.lit(self.params.subscription_id))
            .withColumn("service_name", F.lit(service_name))
            .withColumn("namespace", F.lit(self.definition.namespace))
            .withColumn("date", F.col("metric_date"))
            .withColumn("metric_value", F.col("daily_avg_value"))
            .withColumn("unit", F.lit(""))
            .withColumn("cloud_name", F.lit("azure"))
            .withColumn("year_month", F.date_format(F.to_date(F.col("metric_date")), "yyyy-MM"))
            .withColumn("ingestion_timestamp", F.lit(now_str))
            .withColumn("job_runtime_utc", F.lit(now_ts))
            .withColumn("metric_unit", F.lit(""))
            .withColumn("aggregation_type", F.expr(agg_type_expr))
            .select(*_DAILY_METRICS_SCHEMA.keys())
        )

        daily_df.cache()
        row_count = daily_df.count()
        logger.info("[DAILY_METRICS] Aggregated %d daily metric rows for service %s", row_count, service_name)

        if row_count == 0:
            daily_df.unpersist()
            return

        # Write for primary client_id, and additional_client_id if set
        client_ids = [self.params.client_id]
        if self.params.additional_client_id:
            client_ids.append(self.params.additional_client_id)

        for cid in client_ids:
            client_df = daily_df.withColumn("client_id", F.lit(cid))
            where_clause = (
                f"client_id = '{cid}' AND service_name = '{service_name}'"
                f" AND CAST(metric_date AS DATE) >= DATE_SUB(CURRENT_DATE(), {window_days})"
            )

            for table_config in (DAILY_METRICS_TABLE, DAILY_METRICS_TABLE_V2):
                delete_from_iceberg(self.spark, table_config, self.params, where_clause)
                write_to_iceberg(self.spark, client_df, table_config, self.params)
                logger.info("[DAILY_METRICS] Saved to %s for client_id=%s", table_config.table_name, cid)

        daily_df.unpersist()
