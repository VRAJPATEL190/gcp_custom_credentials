"""Azure Fabric capacity service definition — pure config, no logic.

Fetches Microsoft Fabric / Power BI Embedded capacities and their Azure Monitor metrics.
Uses the newer Microsoft.Fabric/capacities provider (azure-mgmt-fabric SDK).
"""

from azure.mgmt.fabric import FabricMgmtClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

POWERBI_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_powerbi_dedicated_capacities",
    s3_path_suffix="azure/powerbi_dedicated_capacities",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        # SKU
        "sku_name": "string",       # e.g. A1, F2, F4, F8, etc.
        "sku_tier": "string",       # e.g. Fabric
        # State
        "state": "string",          # Active, Paused, Suspended, Provisioning, etc.
        "provisioning_state": "string",
        # Administration
        "administration": "string",  # JSON — capacity administration members
        "tags": "string",           # JSON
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

POWERBI_METRICS_TABLE = TableConfig(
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

POWERBI_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku.name": "sku_name",
    "sku.tier": "sku_tier",
    "properties.state": "state",
    "properties.provisioning_state": "provisioning_state",
    "properties.administration": "administration",
    "tags": "tags",
}

# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

POWERBI_DEDICATED_SERVICE = ServiceDefinition(
    name="POWERBI_DEDICATED",
    namespace="Microsoft.Fabric/capacities",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=FabricMgmtClient,
            list_method="fabric_capacities.list_by_subscription",
            fallback_list_method="fabric_capacities.list_by_resource_group",
            field_mapping=POWERBI_FIELD_MAPPING,
            table_config=POWERBI_RESOURCES_TABLE,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            MetricSpec("CapacityUtilization", unit="Percent", aggregation="Average", interval="PT1M"),
            MetricSpec("OverloadIntervals", unit="Count", aggregation="Total", interval="PT1M"),
        ],
        resource_id_field="resource_id",
        table_config=POWERBI_METRICS_TABLE,
    ),
)
