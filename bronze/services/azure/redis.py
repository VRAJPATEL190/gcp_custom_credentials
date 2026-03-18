"""Redis Cache service definition — pure config, no logic.

Declares how to fetch Azure Cache for Redis instances and their metrics
from Azure, and which Iceberg tables to write them to.
"""

from azure.mgmt.redis import RedisManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

REDIS_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_redis_caches",
    s3_path_suffix="azure/redis_caches",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        "sku_name": "string",
        "sku_family": "string",
        "sku_capacity": "string",
        "redis_version": "string",
        "provisioning_state": "string",
        "host_name": "string",
        "port": "string",
        "ssl_port": "string",
        "non_ssl_port_enabled": "string",
        "minimum_tls_version": "string",
        "public_network_access": "string",
        "replicas_per_master": "string",
        "shard_count": "string",
        "tags": "string",
        "service_name": "string",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
    },
)

REDIS_METRICS_TABLE = TableConfig(
    table_name="bronze_azure_metrics",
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
    "sku.family": "sku_family",
    "sku.capacity": "sku_capacity",
    "redis_version": "redis_version",
    "provisioning_state": "provisioning_state",
    "host_name": "host_name",
    "port": "port",
    "ssl_port": "ssl_port",
    "enable_non_ssl_port": "non_ssl_port_enabled",
    "minimum_tls_version": "minimum_tls_version",
    "public_network_access": "public_network_access",
    "replicas_per_master": "replicas_per_master",
    "shard_count": "shard_count",
    "tags": "tags",
}

# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

REDIS_SERVICE = ServiceDefinition(
    name="REDIS",
    namespace="Microsoft.Cache/redis",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=RedisManagementClient,
            list_method="redis.list_all",
            fallback_list_method="redis.list_by_resource_group",
            field_mapping=REDIS_FIELD_MAPPING,
            table_config=REDIS_RESOURCES_TABLE,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            MetricSpec("percentProcessorTime", unit="Percent", aggregation="Average"),
            MetricSpec("usedmemorypercentage", unit="Percent", aggregation="Average"),
            MetricSpec("connectedclients", unit="Count", aggregation="Average"),
            MetricSpec("totalcommandsprocessed", unit="Count", aggregation="Average"),
            MetricSpec("cachehits", unit="Count", aggregation="Average"),
            MetricSpec("cachemisses", unit="Count", aggregation="Average"),
            MetricSpec("getcommands", unit="Count", aggregation="Average"),
            MetricSpec("setcommands", unit="Count", aggregation="Average"),
            MetricSpec("serverLoad", unit="Percent", aggregation="Average"),
        ],
        resource_id_field="resource_id",
        table_config=REDIS_METRICS_TABLE,
    ),
)
