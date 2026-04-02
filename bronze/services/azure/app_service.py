"""Azure App Service (Sites) service definition.

Fetches Web Apps (sites) and their Azure Monitor metrics.
Includes a lightweight lookup for App Service Plan SKUs.
"""

import logging

from azure.mgmt.web import WebSiteManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Wrapper Client - Lightweight SKU Lookup
# ---------------------------------------------------------------------------

class AppServiceSiteClient:
    """Wraps WebManagementClient to provide Sites enriched with parent Plan SKU info."""
    
    def __init__(self, credential, subscription_id):
        self._client = WebSiteManagementClient(credential, subscription_id)
        self.web_apps = self

    def list_all(self, **kwargs):
        """Lists Web Apps and performs a one-time fetch of Plans for SKU enrichment."""
        logger.info("Fetching App Service Plans for SKU lookup...")
        plans = {p.id: p for p in self._client.app_service_plans.list()}
        
        logger.info("Listing Web Apps (Sites)...")
        sites = list(self._client.web_apps.list())
        
        for site in sites:
            plan = plans.get(site.server_farm_id)
            if plan:
                # Attach plan properties to the site object for mapping
                site._plan_sku = plan.sku.name
                site._plan_capacity = plan.sku.capacity
            else:
                site._plan_sku = "Unknown"
                site._plan_capacity = 0
                
        return sites

# ---------------------------------------------------------------------------
# Table Configs
# ---------------------------------------------------------------------------

APP_SERVICE_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_appservice",
    s3_path_suffix="azure/app_service",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "client_id": "string",
        "account_id": "string",
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "service_name": "string",
        "region": "string",
        "cloud_name": "string",
        "app_service_plan_id": "string",
        "sku_name": "string",
        "instance_count": "bigint",
        "deployment_slots_count": "bigint",
        "always_on_enabled": "string",
        "app_state": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
    },
)

APP_SERVICE_METRICS_TABLE = TableConfig(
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
# Field Mappings & Enrichment
# ---------------------------------------------------------------------------

APP_SERVICE_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "server_farm_id": "app_service_plan_id",
    "state": "app_state",
    "kind": "kind",
    "_plan_sku": "sku_name",
    "_plan_capacity": "instance_count",
}

def _enrich_app_service(record: dict) -> bool:
    """Enriches the Site record with OS suffix for SKU naming."""
    
    # OS suffix detection from site kind (e.g. 'app,linux')
    kind = record.pop("kind", "") or ""
    
    # Only fetch resource and metrics data for Web Apps, filter out Function Apps
    if "functionapp" in kind.lower():
        return False

    os_suffix = "Linux" if "linux" in kind.lower() else "Windows"
    
    # Apply the OS suffix to the SKU name from the plan
    if record.get("sku_name") and record["sku_name"] != "Unknown":
        record["sku_name"] = f"{record['sku_name']}_{os_suffix}"
    
    # Slots and AlwaysOn defaults
    record["deployment_slots_count"] = 0 
    record["always_on_enabled"] = "Unknown"
    
    return True

# ---------------------------------------------------------------------------
# Service Definition
# ---------------------------------------------------------------------------

APP_SERVICE = ServiceDefinition(
    name="APP_SERVICE",
    namespace="Microsoft.Web/sites",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=AppServiceSiteClient,
            list_method="web_apps.list_all",
            field_mapping=APP_SERVICE_FIELD_MAPPING,
            table_config=APP_SERVICE_RESOURCES_TABLE,
            filter_fn=_enrich_app_service,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            MetricSpec("AverageMemoryWorkingSet", unit="Bytes", aggregation="Average", interval="PT5M"),
            MetricSpec("MemoryWorkingSet", unit="Bytes", aggregation="Average", interval="PT5M"),
            MetricSpec("Requests", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("BytesReceived", unit="Bytes", aggregation="Total", interval="P1D"),
            MetricSpec("BytesSent", unit="Bytes", aggregation="Total", interval="P1D"),
            MetricSpec("HttpResponseTime", unit="Seconds", aggregation="Average", interval="PT5M"),
        ],
        resource_id_field="resource_id",
        table_config=APP_SERVICE_METRICS_TABLE,
    ),
)
