import logging
from dataclasses import dataclass
from typing import Callable, Optional

from bronze.auth.azure_auth import get_azure_credential
from bronze.config.job_params import JobParams
from bronze.config.table_config import TableConfig
from bronze.core.iceberg import save_to_iceberg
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


@dataclass(frozen=True)
class ServiceDefinition:
    """Complete declaration of an Azure service — pure config, no logic."""

    name: str  # e.g. "VM"
    namespace: str  # e.g. "Microsoft.Compute/virtualMachines"
    resource_fetchers: list  # list of ResourceFetcher
    metrics: Optional[MetricDefinition] = None
    post_processor: Optional[Callable] = None  # optional post-processing callback(spark, params, fetched_data)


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


class _DelegatingResource:
    """Wrap child + parent to expose parent fields via `factory.*` paths."""

    def __init__(self, child, parent):
        self._child = child
        self._parent = parent

    def __getattr__(self, name):
        if name == "factory":
            return self._parent
        if hasattr(self._child, name):
            return getattr(self._child, name)
        if hasattr(self._parent, name):
            return getattr(self._parent, name)
        raise AttributeError(f"{name} not found in child or parent")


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

        # Run post-processor if defined (e.g., create views, enrichments)
        if self.definition.post_processor and not self.dry_run:
            self.definition.post_processor(self.spark, self.params, results)

        logger.info("Completed service: %s", self.definition.name)
        return results

    def _fetch_resources(self, fetcher: ResourceFetcher) -> list:
        """Fetch resources using the SDK client and method declared in the fetcher config."""
        client = fetcher.sdk_client_class(
            self.credential, self.params.subscription_id
        )

        # Special case: integration runtimes are nested under each factory
        if fetcher.list_method == "integration_runtimes.list_by_factory":
            raw_items = []
            for factory in list(client.factories.list()):
                factory_id = _resolve_attr(factory, "id") or ""
                factory_name = _resolve_attr(factory, "name") or ""
                resource_group = ""
                if "/resourceGroups/" in factory_id:
                    resource_group = factory_id.split("/resourceGroups/")[1].split("/")[0]

                try:
                    ir_list = list(client.integration_runtimes.list_by_factory(resource_group, factory_name))
                except Exception:
                    logger.warning(
                        "Failed to list integration runtimes for factory %s/%s",
                        resource_group,
                        factory_name,
                        exc_info=True,
                    )
                    continue

                # Wrap IR record with reference to factory for field mapping
                parent_meta = type("FactoryMeta", (), {})()
                setattr(parent_meta, "id", factory_id)
                setattr(parent_meta, "name", factory_name)
                setattr(parent_meta, "resource_group", resource_group)

                for ir in ir_list:
                    raw_items.append(_DelegatingResource(ir, parent_meta))
        else:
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


