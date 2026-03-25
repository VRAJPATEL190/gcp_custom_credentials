"""Azure Load Balancer service definition — pure config, no logic.

Fetches Load Balancers and (optionally) their Azure Monitor metrics.
"""

from azure.mgmt.network import NetworkManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

LB_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_load_balancers",
    s3_path_suffix="azure/load_balancers",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        # SKU
        "sku_name": "string",   # Basic | Standard | Gateway
        "sku_tier": "string",   # Regional | Global
        # Configuration counts (serialized from lists)
        "frontend_ip_configurations": "string",  # JSON list
        "backend_address_pools": "string",        # JSON list
        "load_balancing_rules": "string",         # JSON list
        "probes": "string",                       # JSON list
        "inbound_nat_rules": "string",            # JSON list
        "outbound_rules": "string",               # JSON list
        # State
        "provisioning_state": "string",
        "tags": "string",
        # Standard metadata
        "service_name": "string",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
    },
)

LB_METRICS_TABLE = TableConfig(
    # Shared metrics table used by all services.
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

LB_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku.name": "sku_name",
    "sku.tier": "sku_tier",
    "frontend_ip_configurations": "frontend_ip_configurations",
    "backend_address_pools": "backend_address_pools",
    "load_balancing_rules": "load_balancing_rules",
    "probes": "probes",
    "inbound_nat_rules": "inbound_nat_rules",
    "outbound_rules": "outbound_rules",
    "provisioning_state": "provisioning_state",
    "tags": "tags",
}

# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

LB_SERVICE = ServiceDefinition(
    name="LOAD_BALANCER",
    namespace="Microsoft.Network/loadBalancers",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=NetworkManagementClient,
            list_method="load_balancers.list_all",
            fallback_list_method="load_balancers.list",
            field_mapping=LB_FIELD_MAPPING,
            table_config=LB_RESOURCES_TABLE,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            MetricSpec("ByteCount", unit="Bytes", aggregation="Total", interval="P1D"),
        ],
        resource_id_field="resource_id",
        table_config=LB_METRICS_TABLE,
    ),
)
