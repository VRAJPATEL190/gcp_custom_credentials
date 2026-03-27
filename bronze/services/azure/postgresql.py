"""Azure Database for PostgreSQL service definitions — pure config, no logic.

Covers two deployment models:
  - Flexible Server  (current, recommended)  → POSTGRESQL_FLEXIBLE_SERVICE
  - Single Server    (legacy, being retired)  → POSTGRESQL_SINGLE_SERVICE

Both are registered so the Glue job can be invoked as:
    --services POSTGRESQL_FLEXIBLE
    --services POSTGRESQL_SINGLE

NOTE: sku_name stores the ARM SKU name (e.g. Standard_D4s_v3).
The retail vCore label (e.g. "4 vCore") mapping is handled downstream.
"""

from azure.mgmt.rdbms.postgresql_flexibleservers import (
    PostgreSQLManagementClient as PostgreSQLFlexibleClient,
)
from azure.mgmt.rdbms.postgresql import (
    PostgreSQLManagementClient as PostgreSQLSingleClient,
)

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs — resources
# ---------------------------------------------------------------------------

POSTGRESQL_FLEXIBLE_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_postgresql_flexible_servers",
    s3_path_suffix="azure/postgresql_flexible_servers",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        # SKU
        "sku_name": "string",    # ARM SKU name, e.g. Standard_D4s_v3
        "sku_tier": "string",    # Burstable | GeneralPurpose | MemoryOptimized
        # Server properties
        "version": "string",
        "state": "string",       # Ready | Stopped | Starting | Stopping | Updating | Dropping
        "fqdn": "string",
        "availability_zone": "string",
        # Storage
        "storage_size_gb": "int",
        # Backup
        "backup_retention_days": "int",
        "geo_redundant_backup": "string",
        # High availability
        "high_availability_mode": "string",   # Disabled | SameZone | ZoneRedundant
        "high_availability_state": "string",
        # Tags / metadata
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

POSTGRESQL_SINGLE_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_postgresql_single_servers",
    s3_path_suffix="azure/postgresql_single_servers",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        # SKU
        "sku_name": "string",
        "sku_tier": "string",
        "sku_capacity": "int",
        "sku_family": "string",
        # Server properties
        "version": "string",
        "user_visible_state": "string",  # Ready | Disabled | Dropping
        "fqdn": "string",
        # Storage
        "storage_mb": "int",
        # Backup
        "backup_retention_days": "int",
        "geo_redundant_backup": "string",
        # Replication
        "replication_role": "string",
        "replica_capacity": "int",
        # Tags / metadata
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

# Shared metrics table (same as all other services)
POSTGRESQL_METRICS_TABLE = TableConfig(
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

POSTGRESQL_FLEXIBLE_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku.name": "sku_name",
    "sku.tier": "sku_tier",
    "version": "version",
    "state": "state",
    "fully_qualified_domain_name": "fqdn",
    "availability_zone": "availability_zone",
    "storage.storage_size_gb": "storage_size_gb",
    "backup.backup_retention_days": "backup_retention_days",
    "backup.geo_redundant_backup": "geo_redundant_backup",
    "high_availability.mode": "high_availability_mode",
    "high_availability.state": "high_availability_state",
    "tags": "tags",
}

POSTGRESQL_SINGLE_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku.name": "sku_name",
    "sku.tier": "sku_tier",
    "sku.capacity": "sku_capacity",
    "sku.family": "sku_family",
    "version": "version",
    "user_visible_state": "user_visible_state",
    "fully_qualified_domain_name": "fqdn",
    "storage_profile.storage_mb": "storage_mb",
    "storage_profile.backup_retention_days": "backup_retention_days",
    "storage_profile.geo_redundant_backup": "geo_redundant_backup",
    "replication_role": "replication_role",
    "replica_capacity": "replica_capacity",
    "tags": "tags",
}

# ---------------------------------------------------------------------------
# Metric specs — sourced from Azure Monitor namespace:
#   Microsoft.DBforPostgreSQL/flexibleServers
# Full list: https://learn.microsoft.com/azure/postgresql/flexible-server/concepts-monitoring
# ---------------------------------------------------------------------------

POSTGRESQL_FLEXIBLE_METRIC_SPECS = [
    # ── Compute ──────────────────────────────────────────────────────────────
    MetricSpec("cpu_percent",                          unit="Percent",         aggregation="Average", interval="PT1H"),
    MetricSpec("cpu_credits_consumed",                 unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("cpu_credits_remaining",                unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("postmaster_process_cpu_usage_percent", unit="Percent",         aggregation="Average", interval="PT1H"),
    # ── Memory ───────────────────────────────────────────────────────────────
    MetricSpec("memory_percent",                       unit="Percent",         aggregation="Average", interval="PT1H"),
    # ── Storage ──────────────────────────────────────────────────────────────
    MetricSpec("storage_percent",                      unit="Percent",         aggregation="Average", interval="PT1H"),
    MetricSpec("storage_used",                         unit="Bytes",           aggregation="Average", interval="PT1H"),
    MetricSpec("storage_free",                         unit="Bytes",           aggregation="Average", interval="PT1H"),
    MetricSpec("txlogs_storage_used",                  unit="Bytes",           aggregation="Average", interval="PT1H"),
    MetricSpec("backup_storage_used",                  unit="Bytes",           aggregation="Average", interval="PT1H"),
    MetricSpec("database_size_bytes",                  unit="Bytes",           aggregation="Average", interval="PT1H"),
    # ── IOPS & Throughput ────────────────────────────────────────────────────
    MetricSpec("iops",                                 unit="CountPerSecond",  aggregation="Average", interval="PT1H"),
    MetricSpec("read_iops",                            unit="CountPerSecond",  aggregation="Average", interval="PT1H"),
    MetricSpec("write_iops",                           unit="CountPerSecond",  aggregation="Average", interval="PT1H"),
    MetricSpec("read_throughput",                      unit="BytesPerSecond",  aggregation="Average", interval="PT1H"),
    MetricSpec("write_throughput",                     unit="BytesPerSecond",  aggregation="Average", interval="PT1H"),
    MetricSpec("disk_bandwidth_consumed_percentage",   unit="Percent",         aggregation="Average", interval="PT1H"),
    MetricSpec("disk_iops_consumed_percentage",        unit="Percent",         aggregation="Average", interval="PT1H"),
    MetricSpec("disk_queue_depth",                     unit="Count",           aggregation="Average", interval="PT1H"),
    # ── Network ──────────────────────────────────────────────────────────────
    MetricSpec("network_bytes_egress",                 unit="Bytes",           aggregation="Total",   interval="PT1H"),
    MetricSpec("network_bytes_ingress",                unit="Bytes",           aggregation="Total",   interval="PT1H"),
    # ── Connections ──────────────────────────────────────────────────────────
    MetricSpec("active_connections",                   unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("max_connections",                      unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("connections_failed",                   unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("connections_succeeded",                unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("client_connections_active",            unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("client_connections_waiting",           unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("server_connections_active",            unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("server_connections_idle",              unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("numbackends",                          unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("num_pools",                            unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("total_pooled_connections",             unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("tcp_connection_backlog",               unit="Count",           aggregation="Average", interval="PT1H"),
    # ── Availability ─────────────────────────────────────────────────────────
    MetricSpec("is_db_alive",                          unit="Count",           aggregation="Average", interval="PT1H"),
    # ── Transactions & Tuples ────────────────────────────────────────────────
    # tps (Transactions per second) excluded — Preview metric, InvalidSamplingType error
    MetricSpec("xact_commit",                          unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("xact_rollback",                        unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("xact_total",                           unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("tup_inserted",                         unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("tup_updated",                          unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("tup_deleted",                          unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("tup_fetched",                          unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("tup_returned",                         unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("deadlocks",                            unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("temp_files",                           unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("temp_bytes",                           unit="Bytes",           aggregation="Total",   interval="PT1H"),
    # ── Buffer cache ─────────────────────────────────────────────────────────
    MetricSpec("blks_hit",                             unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("blks_read",                            unit="Count",           aggregation="Total",   interval="PT1H"),
    # ── Sessions ─────────────────────────────────────────────────────────────
    MetricSpec("sessions_by_state",                    unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("sessions_by_wait_event_type",          unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("oldest_backend_time_sec",              unit="Seconds",         aggregation="Maximum", interval="PT1H"),
    MetricSpec("oldest_backend_xmin",                  unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("oldest_backend_xmin_age",              unit="Count",           aggregation="Maximum", interval="PT1H"),
    MetricSpec("longest_query_time_sec",               unit="Seconds",         aggregation="Maximum", interval="PT1H"),
    MetricSpec("longest_transaction_time_sec",         unit="Seconds",         aggregation="Maximum", interval="PT1H"),
    # ── Vacuum / Analyze ─────────────────────────────────────────────────────
    MetricSpec("vacuum_count_user_tables",             unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("autovacuum_count_user_tables",         unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("analyze_count_user_tables",            unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("autoanalyze_count_user_tables",        unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("tables_vacuumed_user_tables",          unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("tables_autovacuumed_user_tables",      unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("tables_analyzed_user_tables",          unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("tables_autoanalyzed_user_tables",      unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("tables_counter_user_tables",           unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("n_dead_tup_user_tables",               unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("n_live_tup_user_tables",               unit="Count",           aggregation="Average", interval="PT1H"),
    MetricSpec("n_mod_since_analyze_user_tables",      unit="Count",           aggregation="Total",   interval="PT1H"),
    MetricSpec("bloat_percent",                        unit="Percent",         aggregation="Average", interval="PT1H"),
    MetricSpec("maximum_used_transactionIDs",          unit="Count",           aggregation="Average", interval="PT1H"),
    # ── Replication ──────────────────────────────────────────────────────────
    MetricSpec("physical_replication_delay_in_bytes",   unit="Bytes",          aggregation="Average", interval="PT1H"),
    MetricSpec("physical_replication_delay_in_seconds", unit="Seconds",        aggregation="Average", interval="PT1H"),
    MetricSpec("logical_replication_delay_in_bytes",    unit="Bytes",          aggregation="Average", interval="PT1H"),
]

# Single Server metrics (namespace: Microsoft.DBforPostgreSQL/servers)
POSTGRESQL_SINGLE_METRIC_SPECS = [
    MetricSpec("cpu_percent",            unit="Percent", aggregation="Average", interval="PT1H"),
    MetricSpec("memory_percent",         unit="Percent", aggregation="Average", interval="PT1H"),
    MetricSpec("storage_percent",        unit="Percent", aggregation="Average", interval="PT1H"),
    MetricSpec("storage_used",           unit="Bytes",   aggregation="Average", interval="PT1H"),
    MetricSpec("active_connections",     unit="Count",   aggregation="Average", interval="PT1H"),
    MetricSpec("connections_failed",     unit="Count",   aggregation="Total",   interval="PT1H"),
    MetricSpec("io_consumption_percent", unit="Percent", aggregation="Average", interval="PT1H"),
    MetricSpec("network_bytes_egress",   unit="Bytes",   aggregation="Total",   interval="PT1H"),
    MetricSpec("network_bytes_ingress",  unit="Bytes",   aggregation="Total",   interval="PT1H"),
    MetricSpec("backup_storage_used",    unit="Bytes",   aggregation="Average", interval="PT1H"),
]

# ---------------------------------------------------------------------------
# Service definitions
# ---------------------------------------------------------------------------

POSTGRESQL_FLEXIBLE_SERVICE = ServiceDefinition(
    name="POSTGRESQL_FLEXIBLE",
    namespace="Microsoft.DBforPostgreSQL/flexibleServers",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=PostgreSQLFlexibleClient,
            list_method="servers.list",
            fallback_list_method="servers.list_by_resource_group",
            field_mapping=POSTGRESQL_FLEXIBLE_FIELD_MAPPING,
            table_config=POSTGRESQL_FLEXIBLE_RESOURCES_TABLE,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=POSTGRESQL_FLEXIBLE_METRIC_SPECS,
        resource_id_field="resource_id",
        table_config=POSTGRESQL_METRICS_TABLE,
    ),
)

POSTGRESQL_SINGLE_SERVICE = ServiceDefinition(
    name="POSTGRESQL_SINGLE",
    namespace="Microsoft.DBforPostgreSQL/servers",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=PostgreSQLSingleClient,
            list_method="servers.list",
            fallback_list_method="servers.list_by_resource_group",
            field_mapping=POSTGRESQL_SINGLE_FIELD_MAPPING,
            table_config=POSTGRESQL_SINGLE_RESOURCES_TABLE,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=POSTGRESQL_SINGLE_METRIC_SPECS,
        resource_id_field="resource_id",
        table_config=POSTGRESQL_METRICS_TABLE,
    ),
)
