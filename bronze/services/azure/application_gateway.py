"""Azure Application Gateway service definition — pure config, no logic.

Fetches Application Gateway instances and their Azure Monitor metrics.
"""

from azure.mgmt.network import NetworkManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

APPLICATION_GATEWAY_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_app_gateway",
    s3_path_suffix="azure/app_gateway",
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
        "min_capacity": "long",
        "firewall_enabled": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
    },
)

APPLICATION_GATEWAY_METRICS_TABLE = TableConfig(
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

APPLICATION_GATEWAY_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku.name": "sku_name",
    "sku.tier": "sku_tier",
    "autoscale_configuration.min_capacity": "min_capacity",
    "web_application_firewall_configuration.enabled": "firewall_enabled",
}


def _enrich_application_gateway(record: dict) -> bool:
    """Enrich Application Gateway record with service_name.
    
    Never filters out records; only enriches them.
    """
    record["service_name"] = "Application Gateway"
    
    # Ensure min_capacity is a number (convert to int to match BIGINT schema)
    min_capacity = record.get("min_capacity")
    if min_capacity is not None:
        try:
            record["min_capacity"] = int(float(min_capacity))
        except (ValueError, TypeError):
            record["min_capacity"] = None
    
    # Convert firewall_enabled to string
    firewall_enabled = record.get("firewall_enabled")
    if firewall_enabled is not None:
        record["firewall_enabled"] = str(firewall_enabled).lower()
    
    return True


# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

APPLICATION_GATEWAY_SERVICE = ServiceDefinition(
    name="APPLICATION_GATEWAY",
    namespace="Microsoft.Network/applicationGateways",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=NetworkManagementClient,
            list_method="application_gateways.list_all",
            field_mapping=APPLICATION_GATEWAY_FIELD_MAPPING,
            table_config=APPLICATION_GATEWAY_RESOURCES_TABLE,
            filter_fn=_enrich_application_gateway,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            # Metrics for APPLICATIONGATEWAY_IDLE rule
            MetricSpec("Throughput", unit="BytesPerSecond", aggregation="Average", interval="PT5M"),
            
            # Additional useful metrics for monitoring
            MetricSpec("HealthyHostCount", unit="Count", aggregation="Average", interval="PT5M"),
            MetricSpec("UnhealthyHostCount", unit="Count", aggregation="Average", interval="PT5M"),
            MetricSpec("CurrentConnections", unit="Count", aggregation="Average", interval="PT5M"),
            MetricSpec("FailedRequests", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("ResponseStatus", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("TotalRequests", unit="Count", aggregation="Total", interval="P1D"),
        ],
        resource_id_field="resource_id",
        table_config=APPLICATION_GATEWAY_METRICS_TABLE,
    ),
)
