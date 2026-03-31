"""Azure Monitor (Log Analytics Workspace) service definition — pure config, no logic.

Fetches Log Analytics workspaces and their Azure Monitor usage/query/export metrics.
Uses a wrapper client so subscription-level and per-RG list paths both return
workspace objects with a normalized (lowercase) resource ID.
"""

from azure.mgmt.loganalytics import LogAnalyticsManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Wrapper client — normalizes workspace resource IDs to lowercase
# ---------------------------------------------------------------------------


class _WorkspaceWithLowercaseId:
    """Delegate to the SDK workspace; expose ``id`` in lowercase for stable keys."""

    __slots__ = ("_ws",)

    def __init__(self, wrapped):
        self._ws = wrapped

    @property
    def id(self):
        wid = getattr(self._ws, "id", None)
        return wid.lower() if isinstance(wid, str) else wid

    def __getattr__(self, name):
        return getattr(self._ws, name)


class _WorkspaceLister:
    """Proxy ``workspaces.list`` / ``list_by_resource_group`` with normalized IDs."""

    def __init__(self, client: LogAnalyticsManagementClient):
        self._client = client

    def list(self):
        for ws in self._client.workspaces.list():
            yield _WorkspaceWithLowercaseId(ws)

    def list_by_resource_group(self, resource_group_name):
        for ws in self._client.workspaces.list_by_resource_group(resource_group_name):
            yield _WorkspaceWithLowercaseId(ws)


class LogAnalyticsWorkspaceClient:
    """Wraps LogAnalyticsManagementClient for a consistent ``workspaces`` API.

    AzureServiceRunner instantiates this as sdk_client_class(credential, sub_id)
    and calls ``workspaces.list`` or the per-RG fallback on ``workspaces``.
    """

    def __init__(self, credential, subscription_id):
        self._client = LogAnalyticsManagementClient(credential, subscription_id)
        self.workspaces = _WorkspaceLister(self._client)


# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

AZURE_MONITOR_TABLE = TableConfig(
    table_name="bronze_azure_monitor",
    s3_path_suffix="azure/monitor",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        "sku_name": "string",
        "workspace_state": "string",
        "provisioning_state": "string",
        "public_network_access_for_ingestion": "string",
        "public_network_access_for_query": "string",
        "retention_in_days": "int",
        "daily_quota_gb": "double",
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

AZURE_MONITOR_METRICS_TABLE = TableConfig(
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

AZURE_MONITOR_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku.name": "sku_name",
    "features.enable_log_access_using_only_resource_permissions": "workspace_state",
    "provisioning_state": "provisioning_state",
    "public_network_access_for_ingestion": "public_network_access_for_ingestion",
    "public_network_access_for_query": "public_network_access_for_query",
    "retention_in_days": "retention_in_days",
    "workspace_capping.daily_quota_gb": "daily_quota_gb",
    "tags": "tags",
}

# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

AZURE_MONITOR_SERVICE = ServiceDefinition(
    name="Azure Monitor",
    namespace="Microsoft.OperationalInsights/workspaces",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=LogAnalyticsWorkspaceClient,
            list_method="workspaces.list",
            fallback_list_method="workspaces.list_by_resource_group",
            field_mapping=AZURE_MONITOR_FIELD_MAPPING,
            table_config=AZURE_MONITOR_TABLE,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            # Ingestion / cost drivers (Azure uses spaced display names, not PascalCase)
            MetricSpec("Ingestion Volume", unit="Bytes", aggregation="Total", interval="P1D"),
            MetricSpec("Ingestion Time", unit="Seconds", aggregation="Average", interval="P1D"),
            # Query demand / quality (Count: Total + P1D)
            MetricSpec("Query Count", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("Query Failure Count", unit="Count", aggregation="Total", interval="P1D"),
            # Export usage
            MetricSpec("BytesExported", unit="Bytes", aggregation="Total", interval="P1D"),
            MetricSpec("RecordsExported", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("ExportFailed", unit="Count", aggregation="Total", interval="P1D"),
            # Availability signal
            MetricSpec("AvailabilityRate_Query", unit="Percent", aggregation="Average", interval="PT5M"),
        ],
        resource_id_field="resource_id",
        table_config=AZURE_MONITOR_METRICS_TABLE,
    ),
)

