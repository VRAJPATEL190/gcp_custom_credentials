"""Azure Redis Cache service definition — pure config, no logic.

Fetches Redis Cache instances and their Azure Monitor metrics.
"""

from azure.mgmt.redis import RedisManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

REDIS_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_redis",
    s3_path_suffix="azure/redis",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "service_name": "string",
        "region": "string",
        "sku_name": "string",
        "product_name": "string",
        "cache_size_mb": "long",
        "shard_count": "int",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
    },
)

REDIS_METRICS_TABLE = TableConfig(
    # Shared metrics table; reuse by convention.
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

REDIS_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku.name": "sku_name",
    "sku.family": "_sku_family",
    "sku.capacity": "_sku_capacity",
    "shard_count": "_shard_count",
}

# Per-shard cache size in MB, keyed by (family, capacity).
# C = Basic/Standard/Premium legacy, E = Enterprise, F = Enterprise Flash
# B = Balanced, X = ComputeOptimized (newer tiers)
_SHARD_SIZE_MB = {
    # Basic / Standard (family C)
    ("C", 0): 250, ("C", 1): 1000, ("C", 2): 2500,
    ("C", 3): 6000, ("C", 4): 13000, ("C", 5): 26000, ("C", 6): 53000,
    # Premium (family P)
    ("P", 1): 6000, ("P", 2): 13000, ("P", 3): 26000,
    ("P", 4): 53000, ("P", 5): 120000,
    # Balanced (family B)
    ("B", 0): 250, ("B", 1): 1000, ("B", 3): 3000,
    ("B", 5): 6000, ("B", 10): 12000, ("B", 20): 25000,
    ("B", 50): 50000, ("B", 100): 100000,
    # Compute Optimized (family X)
    ("X", 3): 3000, ("X", 5): 6000, ("X", 10): 12000,
    ("X", 20): 25000, ("X", 50): 50000, ("X", 100): 100000,
    # Enterprise (family E)
    ("E", 10): 12000, ("E", 20): 25000, ("E", 50): 50000, ("E", 100): 100000,
    # Enterprise Flash (family F)
    ("F", 300): 384000, ("F", 700): 715000, ("F", 1500): 1455000,
}


def _enrich_redis(record: dict) -> bool:
    """Enrich Redis record with product_name, sku_name, and cache_size_mb.

    product_name = sku.name (e.g. "Premium", "Standard")
    sku_name = sku.family + sku.capacity (e.g. "P2", "C1")
    """
    family = record.pop("_sku_family", None) or ""
    capacity = record.pop("_sku_capacity", None)
    shard_count = record.pop("_shard_count", None)

    # Convert shard_count to int for the output column
    try:
        record["shard_count"] = int(shard_count) if shard_count else 0
    except (ValueError, TypeError):
        record["shard_count"] = 0

    # Convert capacity to int if it came as a string
    try:
        capacity = int(capacity) if capacity is not None else None
    except (ValueError, TypeError):
        capacity = None

    # product_name comes from sku.name (currently mapped to sku_name)
    record["product_name"] = record.get("sku_name", "")
    # sku_name = family + capacity (e.g. "P2", "C1", "E10")
    record["sku_name"] = f"{family}{capacity}" if family and capacity is not None else ""

    per_shard = _SHARD_SIZE_MB.get((family, capacity))
    if per_shard is not None:
        # Premium supports sharding; multiply by shard count
        shards = record["shard_count"] if record["shard_count"] > 0 else 1
        record["cache_size_mb"] = per_shard * shards
    else:
        record["cache_size_mb"] = None

    return True


# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

REDIS_SERVICE = ServiceDefinition(
    name="REDIS",
    namespace="Microsoft.Cache/redis",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=RedisManagementClient,
            list_method="redis.list_by_subscription",
            field_mapping=REDIS_FIELD_MAPPING,
            table_config=REDIS_RESOURCES_TABLE,
            filter_fn=_enrich_redis,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            MetricSpec("serverLoad", unit="Percent", aggregation="Average", interval="PT5M"),
            MetricSpec("usedmemorypercentage", unit="Percent", aggregation="Average", interval="PT5M"),
            # MetricSpec("percentprocessortime", unit="Percent", aggregation="Average", interval="PT5M"),
            # MetricSpec("usedmemory", unit="Bytes", aggregation="Average", interval="PT5M"),
            # MetricSpec("connectedclients", unit="Count", aggregation="Maximum", interval="PT5M"),
            # MetricSpec("totalcommandsprocessed", unit="Count", aggregation="Total", interval="PT1H"),
            # MetricSpec("cachehits", unit="Count", aggregation="Total", interval="PT1H"),
            # MetricSpec("cachemisses", unit="Count", aggregation="Total", interval="PT1H"),
            # MetricSpec("getcommands", unit="Count", aggregation="Total", interval="PT1H"),
            # MetricSpec("setcommands", unit="Count", aggregation="Total", interval="PT1H"),
        ],
        resource_id_field="resource_id",
        table_config=REDIS_METRICS_TABLE,
    ),
)
