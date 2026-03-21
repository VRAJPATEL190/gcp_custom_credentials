"""Azure AI Search service definition — pure config, no logic.

Fetches Azure AI Search services and their Azure Monitor metrics.

Available Azure Monitor metrics for Microsoft.Search/searchServices:
  - SearchQueriesPerSecond   (CountPerSecond, Average, PT1M)
  - SearchLatency            (Seconds,        Average, PT1M)
  - ThrottledSearchQueriesPercentage (Percent, Average, PT1M)
  - DocumentsProcessedCount  (Count,          Total,   PT1M)
  - SkillExecutionCount      (Count,          Total,   PT1M)

NOTE: StorageUsage is NOT exposed as an Azure Monitor metric for search services.
It is only accessible via the Management REST API usage endpoint, which requires
an extra API call not supported by the current generic runner.
"""

from azure.mgmt.search import SearchManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

AI_SEARCH_TABLE = TableConfig(
    table_name="bronze_azure_ai_search",
    s3_path_suffix="azure/ai_search",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        # Identity
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        # SKU / capacity
        "sku_name": "string",        # free | basic | standard | standard2 | standard3
                                     # | storage_optimized_l1 | storage_optimized_l2
        "replica_count": "int",
        "partition_count": "int",
        "search_units": "int",       # derived: replica_count * partition_count
        "hosting_mode": "string",    # default | highDensity
        "is_high_capacity": "string",  # "true" when hosting_mode == "highDensity"
        # Service state
        "status": "string",          # running | provisioning | degraded | disabled | error | stopped
        "provisioning_state": "string",
        "endpoint": "string",
        # Features / security
        "public_network_access": "string",
        "semantic_search": "string",  # disabled | free | standard
        "disable_local_auth": "string",
        "upgrade_available": "string",
        # Creation
        "created_at": "string",      # from system_data.created_at, ISO string
        # Misc
        "tags": "string",
        # Standard runner / metadata fields
        "service_name": "string",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
    },
)

AI_SEARCH_METRICS_TABLE = TableConfig(
    # Shared metrics table — same as VM and ACR by convention.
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
# All paths confirmed from azure.mgmt.search.models.SearchService
# ---------------------------------------------------------------------------

AI_SEARCH_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    # SKU / capacity (directly on SearchService object)
    "sku.name": "sku_name",
    "replica_count": "replica_count",
    "partition_count": "partition_count",
    "hosting_mode": "hosting_mode",
    # Service state
    "status": "status",
    "provisioning_state": "provisioning_state",
    "endpoint": "endpoint",
    # Features / security
    "public_network_access": "public_network_access",
    "semantic_search": "semantic_search",
    "disable_local_auth": "disable_local_auth",
    "upgrade_available": "upgrade_available",
    # Creation timestamp (system_data is a nested object populated by ARM)
    "system_data.created_at": "created_at",
    # Tags (dict → JSON string by runner)
    "tags": "tags",
}


def _search_capacity_enrichment(record: dict) -> bool:
    """Derive search_units and is_high_capacity from mapped fields.

    Runs as filter_fn after field mapping + metadata stamping.
    Always returns True (never filters out records).
    """
    replica_count = record.get("replica_count") or 1
    partition_count = record.get("partition_count") or 1

    # Ensure they are ints (may come through as None or string from SDK)
    try:
        replica_count = int(replica_count)
    except (TypeError, ValueError):
        replica_count = 1
    try:
        partition_count = int(partition_count)
    except (TypeError, ValueError):
        partition_count = 1

    record["search_units"] = replica_count * partition_count
    record["is_high_capacity"] = (
        "true" if (record.get("hosting_mode") or "").lower() == "highdensity" else "false"
    )
    return True


# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

AI_SEARCH_SERVICE = ServiceDefinition(
    name="AI Search",
    namespace="Microsoft.Search/searchServices",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=SearchManagementClient,
            list_method="services.list_by_subscription",
            fallback_list_method="services.list_by_resource_group",
            field_mapping=AI_SEARCH_FIELD_MAPPING,
            table_config=AI_SEARCH_TABLE,
            filter_fn=_search_capacity_enrichment,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            # Confirmed Azure Monitor metrics for Microsoft.Search/searchServices.
            # StorageUsage is NOT available via Azure Monitor for search services.
            MetricSpec("SearchQueriesPerSecond", unit="CountPerSecond", aggregation="Average", interval="PT1M"),
            MetricSpec("SearchLatency", unit="Seconds", aggregation="Average", interval="PT1M"),
            MetricSpec("ThrottledSearchQueriesPercentage", unit="Percent", aggregation="Average", interval="PT1M"),
            # DocumentsProcessedCount is the closest proxy for indexer activity.
            # Total is the correct aggregation — it counts actual documents processed,
            # unlike Average which would give a meaningless within-interval mean.
            MetricSpec("DocumentsProcessedCount", unit="Count", aggregation="Total", interval="PT1M"),
            # SkillExecutionCount: Azure Monitor may return points for Count but not Total (or vice
            # versa). fetch_metrics issues one API call per (name, interval, aggregation), so we
            # declare both. If neither returns data, there were no skill executions in the window
            # (no skillsets / indexer skills / activity) — not a pipeline bug.
            # MetricSpec("SkillExecutionCount", unit="Count", aggregation="Total", interval="PT1M"),
            # MetricSpec("SkillExecutionCount", unit="Count", aggregation="Count", interval="PT1M"),
        ],
        resource_id_field="resource_id",
        table_config=AI_SEARCH_METRICS_TABLE,
    ),
)
