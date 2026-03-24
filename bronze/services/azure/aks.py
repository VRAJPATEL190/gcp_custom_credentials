"""AKS service definition — pure config, no logic.

Declares how to fetch AKS clusters and metrics from Azure,
and which Iceberg tables to write them to.
"""

import json
from datetime import datetime, timezone

from azure.mgmt.containerservice import ContainerServiceClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition


def _enrich_aks_record(record: dict) -> bool:
    """Enrich AKS record with computed fields. Always returns True (no filtering)."""
    import json
    
    # Add service name
    record["service_name"] = "AKS"
    
    # Extract node pool information from agent_pool_profiles
    agent_pool_profiles_raw = record.get("agent_pool_profiles")
    
    if agent_pool_profiles_raw:
        # Parse if it's a JSON string, otherwise use as-is
        if isinstance(agent_pool_profiles_raw, str):
            try:
                agent_pool_profiles = json.loads(agent_pool_profiles_raw)
            except (json.JSONDecodeError, TypeError):
                agent_pool_profiles = []
        else:
            agent_pool_profiles = agent_pool_profiles_raw if isinstance(agent_pool_profiles_raw, list) else []
        
        # Calculate total node count and extract primary pool info
        total_node_count = 0
        primary_vm_size = None
        node_pools_summary = []
        
        for pool in agent_pool_profiles:
            if isinstance(pool, dict):
                pool_name = pool.get("name", "unknown")
                pool_count = pool.get("count", 0)
                pool_vm_size = pool.get("vm_size", "unknown")
                pool_mode = pool.get("mode", "User")
                
                total_node_count += pool_count
                node_pools_summary.append({
                    "name": pool_name,
                    "count": pool_count,
                    "vm_size": pool_vm_size,
                    "mode": pool_mode,
                })
                
                # Use the first pool's VM size as the primary
                if primary_vm_size is None:
                    primary_vm_size = pool_vm_size
        
        record["node_count"] = total_node_count
        record["node_vm_size"] = primary_vm_size
        record["node_pools_summary"] = json.dumps(node_pools_summary)
    else:
        record["node_count"] = None
        record["node_vm_size"] = None
        record["node_pools_summary"] = None
    
    # Remove the raw agent_pool_profiles field as it's not in the schema
    record.pop("agent_pool_profiles", None)
    
    return True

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
    "sku.name": "sku_name",
    "sku.tier": "sku_tier",
    "kubernetes_version": "kubernetes_version",
    "fqdn": "fqdn",
    "provisioning_state": "provisioning_state",
    "power_state.code": "power_state",
    "enable_rbac": "enable_rbac",
    "network_profile.network_plugin": "network_plugin",
    "network_profile.outbound_type": "outbound_type",
    "agent_pool_profiles": "agent_pool_profiles",  # Will be processed by filter_fn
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
            sdk_client_class=ContainerServiceClient,
            list_method="managed_clusters.list",
            field_mapping=AKS_FIELD_MAPPING,
            table_config=AKS_RESOURCES_TABLE,
            filter_fn=_enrich_aks_record,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            # Memory metrics
            MetricSpec("node_memory_working_set_percentage", unit="Percent", aggregation="Average"),
            MetricSpec("node_memory_working_set_percentage", unit="Percent", aggregation="Percentile", percentile=90),
            MetricSpec("node_memory_rss_percentage", unit="Percent", aggregation="Average"),
            MetricSpec("node_memory_working_set_bytes", unit="Bytes", aggregation="Average"),
            MetricSpec("node_memory_rss_bytes", unit="Bytes", aggregation="Average"),
            MetricSpec("allocatable_memory_bytes", unit="Bytes", aggregation="Average"),
            MetricSpec("apiserver_memory_usage_percentage", unit="Percent", aggregation="Average"),
            MetricSpec("etcd_memory_usage_percentage", unit="Percent", aggregation="Average"),
            
            # CPU metrics
            MetricSpec("node_cpu_usage_percentage", unit="Percent", aggregation="Average"),
            MetricSpec("node_cpu_usage_percentage", unit="Percent", aggregation="Percentile", percentile=90),
            MetricSpec("node_cpu_usage_millicores", unit="MilliCores", aggregation="Average"),
            MetricSpec("allocatable_cpu_cores", unit="Count", aggregation="Average"),
            MetricSpec("apiserver_cpu_usage_percentage", unit="Percent", aggregation="Average"),
            MetricSpec("etcd_cpu_usage_percentage", unit="Percent", aggregation="Average"),
            
            # Disk metrics
            MetricSpec("node_disk_usage_percentage", unit="Percent", aggregation="Average"),
            MetricSpec("node_disk_usage_bytes", unit="Bytes", aggregation="Average"),
            MetricSpec("etcd_database_usage_percentage", unit="Percent", aggregation="Average"),
            
            # Network metrics
            MetricSpec("node_network_out_bytes", unit="Bytes", aggregation="Average"),
            MetricSpec("node_network_in_bytes", unit="Bytes", aggregation="Average"),
            
            # Cluster health metrics
            MetricSpec("unneeded_nodes_count", unit="Count", aggregation="Average"),
            MetricSpec("scale_down_in_cooldown", unit="Count", aggregation="Average"),
            MetricSpec("apiserver_current_inflight_requests", unit="Count", aggregation="Average"),
            MetricSpec("unschedulable_pods_count", unit="Count", aggregation="Average"),
            MetricSpec("cluster_safe_to_autoscale", unit="Count", aggregation="Average"),
            MetricSpec("pod_count", unit="Count", aggregation="Average"),
        ],
        resource_id_field="resource_id",
        table_config=AKS_METRICS_TABLE,
    ),
)
