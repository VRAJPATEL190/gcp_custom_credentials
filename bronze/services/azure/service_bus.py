"""Azure Service Bus service definition — pure config, no logic.

Fetches Service Bus namespaces and their Azure Monitor metrics.
"""

from azure.mgmt.servicebus import ServiceBusManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

SERVICE_BUS_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_service_bus",
    s3_path_suffix="azure/service_bus",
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
        "sku_capacity": "double",
        "provisioning_state": "string",
        "status": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
    },
)

SERVICE_BUS_METRICS_TABLE = TableConfig(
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

SERVICE_BUS_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku.name": "sku_name",
    "sku.tier": "sku_tier",
    "sku.capacity": "sku_capacity",
    "provisioning_state": "provisioning_state",
    "status": "status",
}


def _enrich_service_bus(record: dict) -> bool:
    """Enrich Service Bus record with service_name.
    
    Never filters out records; only enriches them.
    """
    record["service_name"] = "Service Bus"
    
    # Ensure sku_capacity is a number
    capacity = record.get("sku_capacity")
    if capacity is not None:
        try:
            record["sku_capacity"] = float(capacity)
        except (ValueError, TypeError):
            record["sku_capacity"] = None
    
    return True


# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

SERVICE_BUS_SERVICE = ServiceDefinition(
    name="SERVICEBUS",
    namespace="Microsoft.ServiceBus/namespaces",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=ServiceBusManagementClient,
            list_method="namespaces.list",
            field_mapping=SERVICE_BUS_FIELD_MAPPING,
            table_config=SERVICE_BUS_RESOURCES_TABLE,
            filter_fn=_enrich_service_bus,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            # Metrics for SERVICEBUS_IDLE rule
            MetricSpec("IncomingMessages", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("ActiveConnections", unit="Count", aggregation="Average", interval="PT5M"),
            
            # Metrics for SERVICEBUS_OVERPROVISIONED rule
            MetricSpec("ThrottledRequests", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("NamespaceCpuUsage", unit="Percent", aggregation="Average", interval="PT5M"),
            MetricSpec("NamespaceMemoryUsage", unit="Percent", aggregation="Average", interval="PT5M"),
            
            # Additional useful metrics
            # MetricSpec("OutgoingMessages", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("ServerErrors", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("UserErrors", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("Size", unit="Bytes", aggregation="Average", interval="PT5M"),
        ],
        resource_id_field="resource_id",
        table_config=SERVICE_BUS_METRICS_TABLE,
    ),
)
