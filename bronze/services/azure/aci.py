"""Azure Container Instances (ACI) service definition.

Fetches Container Groups and their Azure Monitor metrics.
"""

import json
from azure.mgmt.containerinstance import ContainerInstanceManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition
import bronze.utils.metrics as metrics_utils

# ---------------------------------------------------------------------------
# Proxy classes to handle serialization issues in base.py without modifying it.
# ---------------------------------------------------------------------------

class ContainerListProxy:
    """Iterable wrapper that isn't a 'list' to bypass json.dumps in base.py."""
    def __init__(self, containers):
        self._containers = containers
    def __iter__(self):
        return iter(self._containers)

class ContainerGroupProxy:
    """Wraps SDK items to prevent 'containers' from being seen as a list by base.py."""
    def __init__(self, item):
        self._item = item
        # Wrap containers so base.py doesn't see it as a 'list' type
        self.containers = ContainerListProxy(item.containers)
    def __getattr__(self, name):
        return getattr(self._item, name)

class ACISDKProxy:
    """Wraps the ACI client to yield Proxied items."""
    def __init__(self, credential, subscription_id):
        self.client = ContainerInstanceManagementClient(credential, subscription_id)
        # Proxy container_groups.list calls to self.list
        self.container_groups = self
    def list(self, *args, **kwargs):
        for item in self.client.container_groups.list(*args, **kwargs):
            yield ContainerGroupProxy(item)
    def list_by_resource_group(self, *args, **kwargs):
        for item in self.client.container_groups.list_by_resource_group(*args, **kwargs):
            yield ContainerGroupProxy(item)

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

ACI_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_aci",
    s3_path_suffix="azure/aci",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "client_id": "string",
        "account_id": "string",
        "resource_id": "string",
        "resource_group": "string",
        "resource_name": "string",
        "service_name": "string",
        "region": "string",
        "tags": "string",
        "sku_name": "string",
        "provisioning_state": "string",
        "cpu_cores_provisioned": "double",
        "memory_gb_provisioned": "double",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
    },
)

ACI_METRICS_TABLE = TableConfig(
    table_name="bronze_azure_metrics_v2",
    s3_path_suffix="azure/metrics",
    key_columns=("client_id", "account_id", "resource_id", "date", "metric_name", "aggregation_type"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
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
    },
)

# ---------------------------------------------------------------------------
# Field mappings
# ---------------------------------------------------------------------------

ACI_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "tags": "tags",
    "sku": "sku_name",
    "provisioning_state": "provisioning_state",
    "containers": "_containers",
}

def _enrich_aci(record: dict) -> bool:
    """Enrich ACI record with provisioned resources.

    Sums CPU and Memory across all containers in the group.
    """
    total_cpu = 0.0
    total_mem = 0.0
    
    containers = record.pop("_containers", None)
    if containers:
        for c in containers:
            resources = getattr(c, "resources", None) if not isinstance(c, dict) else c.get("resources")
            if resources:
                requests = getattr(resources, "requests", None) if not isinstance(resources, dict) else resources.get("requests")
                if requests:
                    cpu = getattr(requests, "cpu", 0.0) if not isinstance(requests, dict) else requests.get("cpu", 0.0)
                    mem = getattr(requests, "memory_in_gb", 0.0) if not isinstance(requests, dict) else requests.get("memory_in_gb", 0.0)
                    
                    try:
                        total_cpu += float(cpu)
                        total_mem += float(mem)
                    except (ValueError, TypeError):
                        pass
        
    record["cpu_cores_provisioned"] = total_cpu
    record["memory_gb_provisioned"] = total_mem
            
    # Store capacity in cache for metric conversion
    if "resource_id" in record:
        _ACI_CAPACITY_CACHE[record["resource_id"]] = (total_cpu, total_mem)

    return True


# Global cache to share capacity data between resource fetching and metric calculation
_ACI_CAPACITY_CACHE = {}


# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

ACI_SERVICE = ServiceDefinition(
    name="ACI",
    namespace="Microsoft.ContainerInstance/containerGroups",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=ACISDKProxy,
            list_method="container_groups.list",
            field_mapping=ACI_FIELD_MAPPING,
            table_config=ACI_RESOURCES_TABLE,
            filter_fn=_enrich_aci,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            MetricSpec("CpuUsage", unit="cores", aggregation="Average", interval="PT5M"),
            MetricSpec("MemoryUsage", unit="Bytes", aggregation="Average", interval="PT5M"),
            MetricSpec("NetworkBytesReceivedPerSecond", unit="BytesPerSecond", aggregation="Average", interval="PT5M"),
            MetricSpec("NetworkBytesTransmittedPerSecond", unit="BytesPerSecond", aggregation="Average", interval="PT5M"),
            # Synthetic metrics calculated from raw metrics above
            MetricSpec("cpu_pct", unit="Percent", aggregation="Average", interval="PT5M"),
            MetricSpec("mem_pct", unit="Percent", aggregation="Average", interval="PT5M"),
            MetricSpec("daily_ingress_gb", unit="GB", aggregation="Average", interval="PT5M"),
            MetricSpec("daily_egress_gb", unit="GB", aggregation="Average", interval="PT5M"),
            # Direct percentage metrics if available (some regions/versions)
            # MetricSpec("CpuPercentage", unit="Percent", aggregation="Average", interval="PT5M"),
            # MetricSpec("MemoryPercentage", unit="Percent", aggregation="Average", interval="PT5M"),
        ],
        resource_id_field="resource_id",
        table_config=ACI_METRICS_TABLE,
    ),
)


# ---------------------------------------------------------------------------
# Metric transformation
# ---------------------------------------------------------------------------

def _aci_metric_transformer(resource_id: str, metric_specs: list, rows: list) -> list:
    """Calculates ACI synthetic metrics from raw metrics in the rows."""
    # Check for ACI resources
    if "/Microsoft.ContainerInstance/containerGroups/" not in resource_id or not rows:
        return rows
        
    capacity = _ACI_CAPACITY_CACHE.get(resource_id)
    total_cpu, total_mem = capacity if capacity else (0.0, 0.0)
    
    new_rows = []
    for row in rows:
        name = row["metric_name"]
        val = row.get("metric_value", 0.0)
        
        # CPU Percentage (Desired Metric)
        if name == "CpuUsage":
            # Convert millicores to cores first
            val_cores = val / 1000.0
            row["metric_value"] = val_cores
            
            new_row = row.copy()
            new_row["metric_name"] = "cpu_pct"
            # Always produce a row, default to 0.0 if capacity is zero
            new_row["metric_value"] = round((val_cores / total_cpu) * 100.0, 6) if total_cpu > 0 else 0.0
            new_rows.append(new_row)
            
        # Memory Percentage (Desired Metric)
        elif name == "MemoryUsage":
            new_row = row.copy()
            new_row["metric_name"] = "mem_pct"
            total_mem_bytes = total_mem * 1024**3
            # Always produce a row, default to 0.0 if capacity is zero
            new_row["metric_value"] = round((val / total_mem_bytes) * 100.0, 6) if total_mem_bytes > 0 else 0.0
            new_rows.append(new_row)
                
        # Network metrics (Desired Metrics)
        elif name == "NetworkBytesReceivedPerSecond":
            new_row = row.copy()
            new_row["metric_name"] = "daily_ingress_gb"
            new_row["metric_value"] = round((val * 86400) / (1024**3), 6)
            new_rows.append(new_row)
            
        elif name == "NetworkBytesTransmittedPerSecond":
            new_row = row.copy()
            new_row["metric_name"] = "daily_egress_gb"
            new_row["metric_value"] = round((val * 86400) / (1024**3), 6)
            new_rows.append(new_row)
            
    return rows + new_rows

# Register the ACI synthetic metrics and transformation hook
metrics_utils.register_synthetic_metrics(["cpu_pct", "mem_pct", "daily_ingress_gb", "daily_egress_gb"])
metrics_utils.register_transform_hook(_aci_metric_transformer)
