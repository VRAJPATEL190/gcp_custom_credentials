"""Azure Functions service definition — pure config, no logic.

Fetches Function Apps (web apps whose kind contains 'functionapp') and
their Azure Monitor metrics.

Uses a wrapper client because:
  - The SDK has no dedicated Function App lister; it exposes web_apps.list()
    which includes all App Service apps — a kind filter is required.
  - plan_type (Consumption / Premium / Dedicated) and runtime_stack require
    additional per-resource API calls (app_service_plans.get, get_configuration)
    that are not expressible via a simple field-mapping dot-path.

The wrapper pre-computes all enriched fields and returns plain dicts, so
the standard AzureServiceRunner field-mapping machinery works without changes.
"""

import logging

from azure.mgmt.web import WebSiteManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Wrapper client
# ---------------------------------------------------------------------------


class _FunctionAppLister:
    """Enumerates all Function Apps in the subscription and enriches each one.

    Filters web_apps.list() to entries whose kind contains 'functionapp',
    then makes secondary calls per app to resolve plan_type and runtime_stack.
    Returns a list of plain dicts so _resolve_attr() can look up keys directly.
    """

    def __init__(self, client: WebSiteManagementClient):
        self._client = client

    def list_all(self) -> list:
        try:
            all_web_apps = list(self._client.web_apps.list())
        except Exception as e:
            logger.warning(f"Failed to list web apps from subscription: {e}", exc_info=True)
            return []

        function_apps = [
            a for a in all_web_apps
            if a.kind and "functionapp" in a.kind.lower()
        ]
        logger.info("Found %d Function App(s) in subscription", len(function_apps))

        enriched = []
        for app in function_apps:
            try:
                rg_name = app.id.split("/resourceGroups/")[1].split("/")[0]
                plan_type, sku_name = self._resolve_plan_type(app, rg_name)
                always_ready_instances, runtime_stack = self._resolve_site_config(
                    app, rg_name, plan_type
                )
                enriched.append({
                    "id": app.id,
                    "name": app.name,
                    "location": app.location,
                    "plan_type": plan_type,
                    "sku_name": sku_name,
                    "always_ready_instances": always_ready_instances,
                    "runtime_stack": runtime_stack,
                    # Uncomment when the live table has these columns:
                    # "kind": app.kind,
                    # "state": getattr(app, "state", None),
                    # "tags": str(app.tags) if app.tags else None,
                })
            except Exception as e:
                logger.warning(
                    "Failed to enrich Function App %s, skipping, Error: %s", app.name, str(e), exc_info=True
                )

        return enriched

    def _resolve_plan_type(self, app, rg_name: str):
        """Derive plan_type and sku_name from the linked App Service Plan SKU.

        Returns a (plan_type, sku_name) tuple.
          plan_type examples : "Consumption", "Premium", "Dedicated", "Flex Consumption"
          sku_name  examples : "Y1" (Consumption), "EP1"/"EP2"/"EP3" (Premium),
                               "FC1" (Flex Consumption), "S1"/"P1v3" (Dedicated)

        The plan's resource group is extracted from server_farm_id directly because
        the app service plan may live in a different resource group than the function app.
        """
        server_farm_id = getattr(app, "server_farm_id", None)
        if not server_farm_id:
            return "Consumption", None
        try:
            plan_name = server_farm_id.split("/")[-1]
            # Extract the plan's own RG from the full resource ID — do NOT assume
            # it matches the function app's RG (cross-RG plans are common in Azure).
            plan_rg = server_farm_id.split("/resourceGroups/")[1].split("/")[0]
            plan = self._client.app_service_plans.get(plan_rg, plan_name)
            sku_name = plan.sku.name if plan.sku else None
            if plan.sku and plan.sku.tier:
                tier = plan.sku.tier.lower()
                # Flex Consumption SKU tier is reported by Azure as "FlexConsumption".
                # Must be checked before "premium" since it doesn't match any other branch.
                if "flex" in tier:
                    return "Flex Consumption", sku_name
                if "elastic" in tier or "premium" in tier:
                    return "Premium", sku_name
                if tier not in ("dynamic", "free"):
                    return "Dedicated", sku_name
        except Exception as e:
            logger.warning(
                "Could not resolve plan type for %s (server_farm_id=%s), defaulting to Consumption, Error: %s",
                app.name, server_farm_id, str(e), exc_info=True,
            )
        return "Consumption", None

    def _resolve_site_config(self, app, rg_name: str, plan_type: str):
        """Fetch site configuration to extract always_ready_instances and runtime_stack."""
        always_ready_instances = 0
        runtime_stack = None
        try:
            config = self._client.web_apps.get_configuration(rg_name, app.name)
            if plan_type == "Premium":
                always_ready_instances = (
                    getattr(config, "minimum_elastic_instance_count", 0) or 0
                )
            linux_fx = getattr(config, "linux_fx_version", None)
            win_fx = getattr(config, "windows_fx_version", None)
            runtime_stack = linux_fx or win_fx or None
        except Exception as e:
            logger.warning(
                "Could not fetch site config for %s, Error: %s", app.name, str(e), exc_info=True
            )
        return always_ready_instances, runtime_stack


class FunctionAppClient:
    """Wraps WebSiteManagementClient to expose a flat apps.list_all() interface.

    AzureServiceRunner instantiates this as sdk_client_class(credential, sub_id)
    and resolves "apps.list_all" to call the lister.
    """

    def __init__(self, credential, subscription_id: str):
        client = WebSiteManagementClient(credential, subscription_id, connection_pool_maxsize=50)
        self.apps = _FunctionAppLister(client)


# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

FUNCTIONS_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_functions",
    s3_path_suffix="azure/functions",
    # key includes `date` to match the monolith table's composite key
    key_columns=("client_id", "account_id", "resource_id", "date"),
    partition_columns=("client_id", "account_id", "year_month"),
    # Schema matches the existing table created by the monolith exactly.
    # Columns not present in the live table (kind, state, tags, product_name)
    # are kept out to avoid UNRESOLVED_COLUMN in the MERGE INTO update_set.
    # To add them: run ALTER TABLE ADD COLUMNS on the live table first,
    # then uncomment them here and in FUNCTIONS_FIELD_MAPPING.
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        "sku_name": "string",
        "plan_type": "string",
        "always_ready_instances": "int",
        "runtime_stack": "string",
        "date": "string",
        "service_name": "string",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
        # "kind": "string",
        # "state": "string",
        # "tags": "string",
        # "product_name": "string",
    },
)

FUNCTIONS_METRICS_TABLE = TableConfig(
    # Shared metrics table — same target used by VM, ACR, SQL_DB, VPN Gateway, etc.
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
# Field mappings: dict key (from _FunctionAppLister) → output column name
# ---------------------------------------------------------------------------

FUNCTIONS_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku_name": "sku_name",
    "plan_type": "plan_type",
    "always_ready_instances": "always_ready_instances",
    "runtime_stack": "runtime_stack",
    # Fields below exist on the SDK object / lister dict but are NOT in the
    # existing Iceberg table. To capture them, run ALTER TABLE ADD COLUMNS on
    # the live table first, then uncomment here and in column_schema.
    # "kind": "kind",
    # "state": "state",
    # "tags": "tags",
}


# ---------------------------------------------------------------------------
# Enrichment filter
# ---------------------------------------------------------------------------


def _enrich_functions(record: dict) -> bool:
    """Populate date and normalise always_ready_instances.

    date: the live table uses (client_id, account_id, resource_id, date) as
    its composite key (matching the monolith). We stamp today's UTC date so
    each daily run upserts exactly one row per function app per day.

    always_ready_instances may be None when the site config call fails —
    default to 0 so the int column type is satisfied.

    Never filters out records; always returns True.
    """
    from datetime import datetime, timezone

    record["date"] = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    val = record.get("always_ready_instances")
    if val is None:
        record["always_ready_instances"] = 0
    else:
        try:
            record["always_ready_instances"] = int(val)
        except (TypeError, ValueError):
            record["always_ready_instances"] = 0
        except Exception as e:
            logger.error(
                "Unexpected error converting always_ready_instances to int for resource_id %s: %s",
                record.get("resource_id"), str(e), exc_info=True,
            )
            record["always_ready_instances"] = 0

    return True


# ---------------------------------------------------------------------------
# Per-resource metric spec overrides
# ---------------------------------------------------------------------------

_CPU_PERCENTAGE_SPEC = MetricSpec(
    "CpuPercentage", unit="Percent", aggregation="Average", interval="PT1M"
)


def _functions_per_resource_specs(resource: dict, default_specs: list) -> list:
    """Return metric specs adjusted for this specific function app.

    CpuPercentage is only valid for Flex Consumption plan apps
    (Microsoft.Web/sites). For all other plan types Azure returns BadRequest.
    We append it to the default specs only when plan_type == 'Flex Consumption'
    so non-Flex apps never attempt to fetch it.
    """
    if resource.get("plan_type") == "Flex Consumption":
        logger.info(
            "Function app %s is Flex Consumption — including CpuPercentage metric.",
            resource.get("resource_name", resource.get("resource_id", "unknown")),
        )
        return list(default_specs) + [_CPU_PERCENTAGE_SPEC]
    return default_specs


# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

FUNCTIONS_SERVICE = ServiceDefinition(
    name="FUNCTIONS",
    namespace="Microsoft.Web/sites",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=FunctionAppClient,
            list_method="apps.list_all",
            field_mapping=FUNCTIONS_FIELD_MAPPING,
            table_config=FUNCTIONS_RESOURCES_TABLE,
            filter_fn=_enrich_functions,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            # Base metrics — valid for ALL plan types (Consumption, Premium, Dedicated, Flex)
            MetricSpec("FunctionExecutionCount", unit="Count", aggregation="Total", interval="PT1M"),
            MetricSpec("FunctionExecutionUnits", unit="Count", aggregation="Total", interval="PT1M"),
            MetricSpec("MemoryWorkingSet", unit="Bytes", aggregation="Average", interval="PT1M"),
            # MetricSpec("InstanceCount", unit="Count", aggregation="Average", interval="PT1M"),
            # MetricSpec("Http5xx", unit="Count", aggregation="Total", interval="PT1M"),
            # MetricSpec("Http2xx", unit="Count", aggregation="Total", interval="PT1M"),
            # MetricSpec("Requests", unit="Count", aggregation="Total", interval="PT1M"),
            # MetricSpec("BytesReceived", unit="Bytes", aggregation="Total", interval="PT1M"),
            # MetricSpec("BytesSent", unit="Bytes", aggregation="Total", interval="PT1M"),
            # MetricSpec("AverageResponseTime", unit="Seconds", aggregation="Average", interval="PT1M"),
            # MetricSpec("AppConnections", unit="Count", aggregation="Average", interval="PT1M"),
            # MetricSpec("HealthCheckStatus", unit="Count", aggregation="Average", interval="PT1M"),
            # NOTE: CpuPercentage is Flex Consumption only — added automatically via
            # per_resource_specs_fn below for apps where plan_type == 'Flex Consumption'.
        ],
        resource_id_field="resource_id",
        table_config=FUNCTIONS_METRICS_TABLE,
        per_resource_specs_fn=_functions_per_resource_specs,
    ),
)
