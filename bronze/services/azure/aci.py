"""Azure Container Instances (ACI) service definition.

Fetches Container Groups and their Azure Monitor metrics.
"""

import json
from azure.mgmt.containerinstance import ContainerInstanceManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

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
            
    return True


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
            MetricSpec("CpuUsage", unit="Count", aggregation="Average", interval="PT5M"),
            MetricSpec("MemoryUsage", unit="Bytes", aggregation="Average", interval="PT5M"),
            MetricSpec("NetworkBytesReceivedPerSecond", unit="BytesPerSecond", aggregation="Average", interval="PT5M"),
            MetricSpec("NetworkBytesTransmittedPerSecond", unit="BytesPerSecond", aggregation="Average", interval="PT5M"),
            # Direct percentage metrics if available (some regions/versions)
            # MetricSpec("CpuPercentage", unit="Percent", aggregation="Average", interval="PT5M"),
            # MetricSpec("MemoryPercentage", unit="Percent", aggregation="Average", interval="PT5M"),
        ],
        resource_id_field="resource_id",
        table_config=ACI_METRICS_TABLE,
    ),
)
