"""Azure API Management service definition — pure config, no logic.

Fetches all APIM instances in the subscription and their Azure Monitor metrics.

The SDK's api_management_service.list() supports subscription-wide enumeration,
so no wrapper client is needed — the standard AzureServiceRunner flow is used
directly.

Azure Monitor namespace : Microsoft.ApiManagement/service
Key metrics for rightsizing:
  - Capacity       — % of gateway capacity in use; primary rightsizing signal.
                     Not available on the Consumption tier (no dedicated infra).
  - TotalRequests  — traffic volume; useful for baseline / trend analysis.
  - Duration       — average end-to-end response time (ms).
  - BackendDuration— time spent waiting for backend (ms); isolates backend lag.
"""

import logging

from azure.mgmt.apimanagement import ApiManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

APIM_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_api_management",
    s3_path_suffix="azure/api_management",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    # Schema matches the live bronze_azure_api_management table exactly.
    # Columns not yet present in the live table are commented out below —
    # uncomment after _evolve_schema adds them via ALTER TABLE ADD COLUMNS,
    # or after dropping and recreating the table.
    column_schema={
        # Identity
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        # SKU / capacity
        "sku_name": "string",       # Developer | Consumption | Basic | Standard |
                                    # Premium | Isolated | BasicV2 | StandardV2
        "sku_capacity": "int",      # Number of deployed gateway units
        # Publisher / ownership
        "publisher_emails": "string",   # NOTE: plural to match the live table column name
        "publisher_name": "string",
        # Service state
        "provisioning_state": "string",
        # Endpoints
        "gateway_url": "string",
        "portal_url": "string",
        # Labels
        "tags": "string",
        # Standard metadata
        "service_name": "string",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
        # Columns not in the live table yet — uncomment to add via schema evolution:
        # "virtual_network_type": "string",
        # "public_network_access": "string",
    },
)

APIM_METRICS_TABLE = TableConfig(
    # Shared metrics table — same target used by all Azure services.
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
# All paths confirmed from azure.mgmt.apimanagement.models.ApiManagementServiceResource
# ---------------------------------------------------------------------------

APIM_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    # SKU
    "sku.name": "sku_name",
    "sku.capacity": "sku_capacity",
    # Publisher — SDK attribute is singular; live table column is plural
    "publisher_email": "publisher_emails",
    "publisher_name": "publisher_name",
    # State
    "provisioning_state": "provisioning_state",
    # Endpoints
    "gateway_url": "gateway_url",
    "portal_url": "portal_url",
    # Labels (dict serialised to JSON string by the runner)
    "tags": "tags",
    # Not yet in the live table — uncomment together with column_schema entries:
    # "virtual_network_type": "virtual_network_type",
    # "public_network_access": "public_network_access",
}


# ---------------------------------------------------------------------------
# Enrichment
# ---------------------------------------------------------------------------


def _enrich_apim(record: dict) -> bool:
    """Normalise sku_capacity to int. Never filters; always returns True."""
    capacity = record.get("sku_capacity")
    try:
        record["sku_capacity"] = int(capacity) if capacity is not None else None
    except (TypeError, ValueError):
        record["sku_capacity"] = None
    return True


# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

APIM_SERVICE = ServiceDefinition(
    name="API_MANAGEMENT",
    namespace="Microsoft.ApiManagement/service",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=ApiManagementClient,
            list_method="api_management_service.list",
            field_mapping=APIM_FIELD_MAPPING,
            table_config=APIM_RESOURCES_TABLE,
            filter_fn=_enrich_apim,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            # Primary rightsizing signal — how full the gateway is.
            # NOTE: Capacity is NOT available for the Consumption tier (no dedicated
            # gateway infra). fetch_metrics will log a warning and skip gracefully.
            MetricSpec("Capacity", unit="Percent", aggregation="Average", interval="PT15M"),

            # Traffic volume — baseline for cost-per-request analysis.
            MetricSpec("TotalRequests", unit="Count", aggregation="Total", interval="P1D"),

            # Latency signals — useful for "overprovisioned" vs. "right-sized" analysis.
            MetricSpec("Duration", unit="Milliseconds", aggregation="Average", interval="PT15M"),
            MetricSpec("BackendDuration", unit="Milliseconds", aggregation="Average", interval="PT15M"),

            # --- Uncomment as needed ---
            # MetricSpec("SuccessfulRequests", unit="Count", aggregation="Total", interval="PT1H"),
            # MetricSpec("FailedRequests", unit="Count", aggregation="Total", interval="PT1H"),
            # MetricSpec("UnauthorizedRequests", unit="Count", aggregation="Total", interval="PT1H"),
            # MetricSpec("OtherRequests", unit="Count", aggregation="Total", interval="PT1H"),
            # MetricSpec("ClientDuration", unit="Milliseconds", aggregation="Average", interval="PT1H"),
            # MetricSpec("NetworkConnectivity", unit="Count", aggregation="Average", interval="PT5M"),
        ],
        resource_id_field="resource_id",
        table_config=APIM_METRICS_TABLE,
    ),
)
