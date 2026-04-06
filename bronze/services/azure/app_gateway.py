"""Azure Application Gateway service definition — pure config, no logic.

Fetches Application Gateways and Azure Monitor metrics (throughput, capacity, CPU, requests, etc.).
"""

from azure.mgmt.network import NetworkManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

APP_GATEWAY_TABLE = TableConfig(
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

APP_GATEWAY_METRICS_TABLE = TableConfig(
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

APP_GATEWAY_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku.name": "sku_name",
    "sku.tier": "sku_tier",
    "autoscale_configuration.min_capacity": "min_capacity_autoscale",
    "sku.capacity": "min_capacity_sku",
    "web_application_firewall_configuration.enabled": "firewall_enabled",
}


def _enrich_app_gateway(record: dict) -> bool:
    """Merge min_capacity (v2 autoscale vs v1 sku.capacity) and normalize firewall flag."""

    mc_a = record.pop("min_capacity_autoscale", None)
    mc_s = record.pop("min_capacity_sku", None)
    if mc_a is not None:
        record["min_capacity"] = int(mc_a)
    elif mc_s is not None:
        record["min_capacity"] = int(mc_s)
    else:
        record["min_capacity"] = None

    waf = record.get("firewall_enabled")
    tier = (record.get("sku_tier") or "").lower()
    if isinstance(waf, bool):
        record["firewall_enabled"] = "true" if waf else "false"
    elif "waf" in tier:
        record["firewall_enabled"] = "true"
    else:
        record["firewall_enabled"] = "false"

    return True


# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

APP_GATEWAY_SERVICE = ServiceDefinition(
    name="Application Gateway",
    namespace="Microsoft.Network/applicationGateways",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=NetworkManagementClient,
            list_method="application_gateways.list_all",
            fallback_list_method="application_gateways.list_by_resource_group",
            field_mapping=APP_GATEWAY_FIELD_MAPPING,
            table_config=APP_GATEWAY_TABLE,
            filter_fn=_enrich_app_gateway,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            MetricSpec("Throughput", unit="BytesPerSecond", aggregation="Average", interval="PT5M"),
            # MetricSpec("FixedBillableCapacityUnits", unit="Count", aggregation="Average", interval="PT5M"),
            # MetricSpec("ComputeUnits", unit="Count", aggregation="Average", interval="PT5M"),
            # MetricSpec("EstimatedBilledCapacityUnits", unit="Count", aggregation="Average", interval="PT5M"),
            # MetricSpec("CpuUtilization", unit="Percent", aggregation="Average", interval="PT5M"),
            # MetricSpec("TotalRequests", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("CapacityUnits", unit="Count", aggregation="Average", interval="PT5M"),
            # MetricSpec("CurrentConnections", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("HealthyHostCount", unit="Count", aggregation="Average", interval="PT5M"),
        ],
        resource_id_field="resource_id",
        table_config=APP_GATEWAY_METRICS_TABLE,
    ),
)
