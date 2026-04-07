"""Azure Cloud Services (extended support) service definition — pure config, no logic.

Fetches all Cloud Service instances in the subscription and their Azure Monitor metrics.

Azure resource type : Microsoft.Compute/cloudServices
SDK client         : ComputeManagementClient  (already in azure-mgmt-compute)
List method        : cloud_services.list_all() — subscription-wide, no wrapper needed.

Azure Monitor namespace : Microsoft.Compute/cloudServices
Key metrics for rightsizing:
  - Percentage CPU       — role-instance CPU utilisation; primary rightsizing signal.
  - Available Memory Bytes — free RAM on role instances.
  - Network In / Out     — traffic volume; useful as a baseline.
"""

import logging

from azure.mgmt.compute import ComputeManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

CLOUD_SERVICES_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_cloud_services",
    s3_path_suffix="azure/cloud_services",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    # Schema matches the live bronze_azure_cloud_services table exactly.
    # Columns not yet in the live table are commented out — uncomment after
    # _evolve_schema adds them (or after dropping and recreating the table).
    column_schema={
        # Identity
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        # Resource classification
        "resource_type": "string",   # ARM resource type, e.g. Microsoft.Compute/cloudServices
        "service_type": "string",    # Azure-reported service type (from properties.service_type)
        # SKU / capacity
        "sku_name": "string",        # Role instance size, e.g. Standard_D2s_v3
        "sku_tier": "string",        # Standard
        "instance_count": "int",     # Number of role instances (live table uses instance_count, not sku_capacity)
        # Service state
        "provisioning_state": "string",
        # Standard metadata
        "service_name": "string",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
        # Columns not in the live table yet — uncomment to add via schema evolution:
        # "upgrade_mode": "string",
        # "unique_id": "string",
        # "tags": "string",
    },
)

CLOUD_SERVICES_METRICS_TABLE = TableConfig(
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
# All paths confirmed from azure.mgmt.compute.models.CloudService
# ---------------------------------------------------------------------------

CLOUD_SERVICES_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    # Resource classification
    "type": "resource_type",                         # ARM resource type string
    "properties.service_type": "service_type",       # Azure-reported service type
    # SKU
    "sku.name": "sku_name",
    "sku.tier": "sku_tier",
    "sku.capacity": "instance_count",                # live table column is instance_count
    # Properties
    "properties.provisioning_state": "provisioning_state",
    # Not yet in the live table — uncomment together with column_schema entries:
    # "properties.upgrade_mode": "upgrade_mode",
    # "properties.unique_id": "unique_id",
    # "tags": "tags",
}


# ---------------------------------------------------------------------------
# Enrichment
# ---------------------------------------------------------------------------


def _enrich_cloud_service(record: dict) -> bool:
    """Normalise instance_count to int. Never filters; always returns True."""
    count = record.get("instance_count")
    try:
        record["instance_count"] = int(count) if count is not None else None
    except (TypeError, ValueError):
        record["instance_count"] = None
    return True


# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

CLOUD_SERVICES_SERVICE = ServiceDefinition(
    name="Cloud_Services",
    namespace="Microsoft.Compute/cloudServices",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=ComputeManagementClient,
            list_method="cloud_services.list_all",
            fallback_list_method="cloud_services.list",
            field_mapping=CLOUD_SERVICES_FIELD_MAPPING,
            table_config=CLOUD_SERVICES_RESOURCES_TABLE,
            filter_fn=_enrich_cloud_service,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            # Primary rightsizing signal — how hard the role instances are working.
            MetricSpec("Percentage CPU", unit="Percent", aggregation="Average", interval="PT15M"),

            # Memory pressure — complements CPU for rightsizing decisions.
            MetricSpec("Available Memory Bytes", unit="Bytes", aggregation="Average", interval="PT15M"),

            # Network throughput — traffic baseline.
            MetricSpec("Network In Total", unit="Bytes", aggregation="Total", interval="P1D"),
            MetricSpec("Network Out Total", unit="Bytes", aggregation="Total", interval="P1D"),
            MetricSpec("Disk Read Bytes", unit="Bytes", aggregation="Total", interval="P1D"),
            MetricSpec("Disk Write Bytes", unit="Bytes", aggregation="Total", interval="P1D"),

            # --- Uncomment as needed ---
            # MetricSpec("Disk Read Bytes/sec", unit="BytesPerSecond", aggregation="Average", interval="PT5M"),
            # MetricSpec("Disk Write Bytes/sec", unit="BytesPerSecond", aggregation="Average", interval="PT5M"),
            # MetricSpec("Disk Read Operations/Sec", unit="CountPerSecond", aggregation="Average", interval="PT5M"),
            # MetricSpec("Disk Write Operations/Sec", unit="CountPerSecond", aggregation="Average", interval="PT5M"),
        ],
        resource_id_field="resource_id",
        table_config=CLOUD_SERVICES_METRICS_TABLE,
    ),
)
