"""Azure SQL Database service definition — pure config, no logic.

Fetches SQL Databases and their Azure Monitor metrics.
Uses a wrapper client to handle the parent-child relationship
(servers → databases) transparently.
"""

import logging

from azure.mgmt.sql import SqlManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Wrapper client — enumerates servers, then databases per server
# ---------------------------------------------------------------------------


class _DatabaseLister:
    """Proxy that exposes a no-arg list_all() method over all SQL servers."""

    def __init__(self, client: SqlManagementClient):
        self._client = client

    def list_all(self):
        all_databases = []
        for server in self._client.servers.list():
            rg_name = server.id.split("/resourceGroups/")[1].split("/")[0]
            try:
                databases = list(
                    self._client.databases.list_by_server(rg_name, server.name)
                )
                # Skip system databases
                databases = [db for db in databases if db.name.lower() != "master"]
                all_databases.extend(databases)
                logger.info(
                    "Listed %d databases on server %s/%s",
                    len(databases), rg_name, server.name,
                )
            except Exception:
                logger.warning(
                    "Failed to list databases on server %s/%s",
                    rg_name, server.name,
                    exc_info=True,
                )
        return all_databases


class SqlDatabaseClient:
    """Wraps SqlManagementClient to provide a flat databases.list_all() interface.

    The AzureServiceRunner instantiates this as sdk_client_class(credential, sub_id)
    and then calls _resolve_method(client, "databases.list_all")().
    """

    def __init__(self, credential, subscription_id):
        self._client = SqlManagementClient(credential, subscription_id)
        self.databases = _DatabaseLister(self._client)


# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

SQL_DB_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_sql",
    s3_path_suffix="azure/sql_databases",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        "server_name": "string",
        "database_name": "string",
        "sku_name": "string",
        "sku_tier": "string",
        "status": "string",
        "max_size_bytes": "long",
        "creation_date": "string",
        "product_name": "string",
        "service_name": "string",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
    },
)

SQL_DB_METRICS_TABLE = TableConfig(
    # Shared metrics table used by VM/ACR; reuse the same by convention.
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

SQL_DB_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku.name": "sku_name",
    "sku.tier": "sku_tier",
    "status": "status",
    "max_size_bytes": "max_size_bytes",
    "creation_date": "creation_date",
}


def _enrich_sql_db(record: dict) -> bool:
    """Enrich SQL DB record with server_name, database_name, and product_name.

    Extracts server_name and database_name from the Azure resource ID.
    Never filters out records; only enriches them.
    """
    resource_id = record.get("resource_id", "")

    # Extract server_name from resource ID:
    # .../Microsoft.Sql/servers/<server_name>/databases/<db_name>
    if "/servers/" in resource_id:
        parts = resource_id.split("/servers/")[1]
        server_name = parts.split("/")[0]
        record["server_name"] = server_name
    else:
        record["server_name"] = ""

    record["database_name"] = record.get("resource_name", "")
    record["product_name"] = "Azure SQL Database"

    # Convert creation_date to string if it's a datetime object
    creation_date = record.get("creation_date")
    if creation_date is not None and not isinstance(creation_date, str):
        record["creation_date"] = str(creation_date)

    return True


# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

SQL_DB_SERVICE = ServiceDefinition(
    name="SQL_DB",
    namespace="Microsoft.Sql/servers/databases",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=SqlDatabaseClient,
            list_method="databases.list_all",
            field_mapping=SQL_DB_FIELD_MAPPING,
            table_config=SQL_DB_RESOURCES_TABLE,
            filter_fn=_enrich_sql_db,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            MetricSpec("cpu_percent", unit="Percent", aggregation="Average", interval="PT5M"),
            # MetricSpec("physical_data_read_percent", unit="Percent", aggregation="Average", interval="PT5M"),
            # MetricSpec("log_write_percent", unit="Percent", aggregation="Average", interval="PT5M"),
            # MetricSpec("dtu_consumption_percent", unit="Percent", aggregation="Average", interval="PT5M"),
            # MetricSpec("storage", unit="Bytes", aggregation="Maximum"),
            MetricSpec("connection_successful", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("connection_failed", unit="Count", aggregation="Total"),
            # MetricSpec("deadlock", unit="Count", aggregation="Total"),
            # MetricSpec("storage_percent", unit="Percent", aggregation="Maximum"),
            # MetricSpec("sessions_percent", unit="Percent", aggregation="Average"),
            MetricSpec("workers_percent", unit="Percent", aggregation="Average", interval="PT5M")
        ],
        resource_id_field="resource_id",
        table_config=SQL_DB_METRICS_TABLE,
    ),
)
