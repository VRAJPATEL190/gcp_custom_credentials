"""AKS service definition — pure config, no logic.

Declares how to fetch AKS clusters and metrics from Azure,
and which Iceberg tables to write them to.
"""

import json
import logging

from azure.mgmt.containerservice import ContainerServiceClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Wrapper client — enriches AKS clusters with computed node pool fields
# ---------------------------------------------------------------------------


class _ClusterLister:
    """Proxy that exposes a no-arg list_all() over all AKS clusters, with enrichment."""

    def __init__(self, client: ContainerServiceClient):
        self._client = client

    def list_all(self):
        clusters = list(self._client.managed_clusters.list())
        return [_EnrichedCluster(c) for c in clusters]


class _EnrichedCluster:
    """Wraps a ManagedCluster SDK object, adding computed and flattened attributes."""

    def __init__(self, cluster):
        self.id = cluster.id
        self.name = cluster.name
        self.location = cluster.location

        # Coerce SKU enums to strings
        sku = getattr(cluster, "sku", None)
        sku_name_val = getattr(sku, "name", None) if sku else None
        sku_tier_val = getattr(sku, "tier", None) if sku else None
        self.sku_name = str(sku_name_val) if sku_name_val is not None else None
        self.sku_tier = str(sku_tier_val) if sku_tier_val is not None else None

        self.kubernetes_version = getattr(cluster, "kubernetes_version", None)
        self.fqdn = getattr(cluster, "fqdn", None)
        self.provisioning_state = str(cluster.provisioning_state) if cluster.provisioning_state else None

        power_state = getattr(cluster, "power_state", None)
        self.power_state = str(getattr(power_state, "code", None)) if power_state else None

        self.enable_rbac = getattr(cluster, "enable_rbac", None)

        # Flatten network profile
        np = getattr(cluster, "network_profile", None)
        network_plugin = getattr(np, "network_plugin", None) if np else None
        outbound_type = getattr(np, "outbound_type", None) if np else None
        self.network_plugin = str(network_plugin) if network_plugin is not None else None
        self.outbound_type = str(outbound_type) if outbound_type is not None else None

        self.tags = getattr(cluster, "tags", None)

        # Compute node pool stats from agent_pool_profiles
        profiles = getattr(cluster, "agent_pool_profiles", None) or []
        total_count = 0
        primary_vm_size = None
        pools_summary = []
        for pool in profiles:
            count = getattr(pool, "count", 0) or 0
            vm_size = getattr(pool, "vm_size", "unknown")
            mode = getattr(pool, "mode", "User")
            pool_name = getattr(pool, "name", "unknown")
            total_count += count
            pools_summary.append({"name": pool_name, "count": count, "vm_size": vm_size, "mode": str(mode)})
            if primary_vm_size is None:
                primary_vm_size = vm_size

        self.node_count = total_count if profiles else None
        self.node_vm_size = primary_vm_size
        self.node_pools_summary = json.dumps(pools_summary) if profiles else None


class AKSClient:
    """Wraps ContainerServiceClient to provide an enriched clusters.list_all() interface.

    The AzureServiceRunner instantiates this as sdk_client_class(credential, sub_id)
    and then calls _resolve_method(client, "clusters.list_all")().
    """

    def __init__(self, credential, subscription_id):
        self._client = ContainerServiceClient(credential, subscription_id)
        self.clusters = _ClusterLister(self._client)


# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

AKS_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_aks",
    s3_path_suffix="azure/aks",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "client_id": "string",
        "account_id": "string",
        "resource_id": "string",
        "resource_name": "string",
        "service_name": "string",
        "region": "string",
        "cloud_name": "string",
        "resource_group": "string",
        "sku_name": "string",
        "sku_tier": "string",
        "kubernetes_version": "string",
        "node_count": "long",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
        "node_vm_size": "string",
        "node_pools_summary": "string",
        "fqdn": "string",
        "provisioning_state": "string",
        "power_state": "string",
        "enable_rbac": "string",
        "network_plugin": "string",
        "outbound_type": "string",
        "tags": "string",
    },
)

AKS_METRICS_TABLE = TableConfig(
    # Shared metrics table used by other services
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
# Field mappings: Azure SDK attribute dot-path → output column name
# ---------------------------------------------------------------------------

AKS_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku_name": "sku_name",
    "sku_tier": "sku_tier",
    "kubernetes_version": "kubernetes_version",
    "fqdn": "fqdn",
    "provisioning_state": "provisioning_state",
    "power_state": "power_state",
    "enable_rbac": "enable_rbac",
    "network_plugin": "network_plugin",
    "outbound_type": "outbound_type",
    "node_count": "node_count",
    "node_vm_size": "node_vm_size",
    "node_pools_summary": "node_pools_summary",
    "tags": "tags",
}

# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

AKS_SERVICE = ServiceDefinition(
    name="AKS",
    namespace="Microsoft.ContainerService/managedClusters",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=AKSClient,
            list_method="clusters.list_all",
            field_mapping=AKS_FIELD_MAPPING,
            table_config=AKS_RESOURCES_TABLE,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            # Metrics used by AKS_IDLE and AKS_OVERPROVISIONED rules
            MetricSpec("pod_count", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("node_cpu_usage_percentage", unit="Percent", aggregation="Average", interval="PT5M"),
            MetricSpec("node_memory_working_set_percentage", unit="Percent", aggregation="Average", interval="PT5M"),
        ],
        resource_id_field="resource_id",
        table_config=AKS_METRICS_TABLE,
    ),
)
