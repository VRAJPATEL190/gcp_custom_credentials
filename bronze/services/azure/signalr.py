"""Azure SignalR Service definition — pure config, no logic.

Fetches SignalR resources and (optionally) their Azure Monitor metrics.
"""

from azure.mgmt.signalr import SignalRManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

SIGNALR_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_signalr",
    s3_path_suffix="azure/signalr",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        # SKU
        "sku_name": "string",       # Free_F1 | Standard_S1 | Premium_P1
        "sku_tier": "string",       # Free | Standard | Premium
        "sku_capacity": "int",      # unit count
        # Properties
        "kind": "string",           # SignalR | RawWebSockets
        "provisioning_state": "string",
        "host_name": "string",
        "public_network_access": "string",
        "service_mode": "string",   # Default | Serverless | Classic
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

SIGNALR_METRICS_TABLE = TableConfig(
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

SIGNALR_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku.name": "sku_name",
    "sku.tier": "sku_tier",
    "sku.capacity": "sku_capacity",
    "kind": "kind",
    "provisioning_state": "provisioning_state",
    "host_name": "host_name",
    "public_network_access": "public_network_access",
    "features": "features",
    "tags": "tags",
}


def _enrich_signalr(record: dict) -> bool:
    """Extract service_mode from SignalR features list."""
    # Features is a JSON-serialized list of {"flag": ..., "value": ...} dicts.
    # We extract the ServiceMode flag value.
    import json

    features_raw = record.pop("features", None)
    service_mode = None
    if features_raw:
        try:
            features = json.loads(features_raw) if isinstance(features_raw, str) else features_raw
            for f in features:
                flag = f.get("flag", "") if isinstance(f, dict) else getattr(f, "flag", "")
                if flag == "ServiceMode":
                    service_mode = f.get("value", "") if isinstance(f, dict) else getattr(f, "value", "")
                    break
        except (json.JSONDecodeError, TypeError):
            pass
    record["service_mode"] = service_mode or "Default"
    return True

# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

SIGNALR_SERVICE = ServiceDefinition(
    name="SIGNALR",
    namespace="Microsoft.SignalRService/SignalR",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=SignalRManagementClient,
            list_method="signal_r.list_by_subscription",
            fallback_list_method="signal_r.list_by_resource_group",
            field_mapping=SIGNALR_FIELD_MAPPING,
            table_config=SIGNALR_RESOURCES_TABLE,
            filter_fn=_enrich_signalr,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            MetricSpec("ConnectionCount", unit="Count", aggregation="Maximum", interval="PT1H"),
            MetricSpec("MessageCount", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("InboundTraffic", unit="Bytes", aggregation="Total", interval="P1D"),
            MetricSpec("OutboundTraffic", unit="Bytes", aggregation="Total", interval="P1D"),
            MetricSpec("ServerLoad", unit="Percent", aggregation="Average", interval="PT1H"),
            MetricSpec("ConnectionQuotaUtilization", unit="Percent", aggregation="Maximum", interval="PT1H"),
        ],
        resource_id_field="resource_id",
        table_config=SIGNALR_METRICS_TABLE,
    ),
)
