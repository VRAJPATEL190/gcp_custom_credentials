"""Azure Container Registry (ACR) service definition — pure config, no logic.

Fetches Container Registries and their Azure Monitor metrics.

Supported metrics (Microsoft.ContainerRegistry/registries):
  TotalPullCount    — Count, Total   — total image pulls       (P1D interval)
  TotalPushCount    — Count, Total   — total image pushes      (P1D interval)
  StorageUsed       — Bytes, Average — storage consumed        (PT15M interval;
                      NOTE: Azure Monitor minimum documented grain is PT1H — data
                      may be returned at hourly granularity regardless of the
                      PT15M request)

Optional metrics (commented out, enable as needed):
  SuccessfulPullCount  — Count, Total   — successful pulls (subset of TotalPullCount)
  SuccessfulPushCount  — Count, Total   — successful pushes (subset of TotalPushCount)
  RunDuration          — MilliSeconds, Total — ACR Task run duration (non-zero only when
                         Tasks are configured on the registry)
  AgentPoolCPUTime     — Seconds, Total — ACR Task agent pool CPU time (non-zero only
                         when dedicated agent pools are configured)

Recommendation rules context:
  IDLE          — TotalPullCount ≈ 0 over the window period indicates a registry that
                  is not being consumed (no active consumers pulling images).
  Overprovisioned — StorageUsed << tier capacity (Basic 10 GiB / Standard 100 GiB /
                    Premium 500 GiB) combined with low pull/push counts suggests a
                    downgrade from Premium → Standard or Standard → Basic is possible.
                    The uses_premium_features and premium_feature_flags columns (from
                    the resources table) provide additional guard-rails.
"""

from azure.mgmt.containerregistry import ContainerRegistryManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

ACR_REGISTRIES_TABLE = TableConfig(
    table_name="bronze_azure_container_registries",
    s3_path_suffix="azure/container_registries",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        # SKU / tier
        "sku_name": "string",  # Basic | Standard | Premium
        # Common registry properties (used to infer Standard/Premium features)
        "admin_user_enabled": "string",
        "public_network_access": "string",
        "network_rule_bypass": "string",
        "default_action": "string",
        "zone_redundancy": "string",
        "dedicated_data_endpoints": "string",
        "data_endpoint_enabled": "string",
        "anonymous_pull_enabled": "string",
        "export_policy_status": "string",
        "retention_policy_status": "string",
        "retention_policy_days": "int",
        "trust_policy_status": "string",
        "encryption_status": "string",
        "encryption_key_vault_uri": "string",
        # Derived booleans as strings (\"true\"/\"false\") based on config presence
        "uses_premium_features": "string",
        "premium_feature_flags": "string",  # JSON list of detected feature names
        # Standard metadata
        "service_name": "string",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
    },
)

ACR_METRICS_TABLE = TableConfig(
    # Shared metrics table used by VM; reuse the same by convention.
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

ACR_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku.name": "sku_name",
    # Properties and policies (some are Premium-only, but may exist as None for lower SKUs)
    "admin_user_enabled": "admin_user_enabled",
    "public_network_access": "public_network_access",
    "network_rule_bypass_option": "network_rule_bypass",
    "network_rule_set.default_action": "default_action",
    "zone_redundancy": "zone_redundancy",
    "data_endpoint_enabled": "data_endpoint_enabled",
    "policies.export_policy.status": "export_policy_status",
    "policies.retention_policy.status": "retention_policy_status",
    "policies.retention_policy.days": "retention_policy_days",
    "policies.trust_policy.status": "trust_policy_status",
    "encryption.status": "encryption_status",
    "encryption.key_vault_properties.key_identifier": "encryption_key_vault_uri",
    # Features that can indicate Standard/Premium usage
    "anonymous_pull_enabled": "anonymous_pull_enabled",
    "dedicated_data_endpoints.enabled": "dedicated_data_endpoints",
}


def _acr_premium_flags(record: dict) -> bool:
    """Populate premium feature indicators on the record and return True.

    This is implemented as a filter_fn so it runs after mapping + metadata.
    It never filters out records; it only enriches them.

    Also coerces Azure SDK string-enum objects to plain str before writing.
    ACR SDK enums (SkuName, ZoneRedundancy, PublicNetworkAccess, …) all
    subclass str, so isinstance(v, str) is True for them — but razorvine
    (Spark's JVM-side unpickler) still sees them as Python class objects and
    cannot reconstruct them on executors.
    The condition `isinstance(val, str) and type(val) is not str` targets only
    str subclasses (SDK enums), leaving datetime/int/float/bool and every other
    type completely untouched so TimestampType columns remain valid datetime objects.
    """
    for key, val in record.items():
        if val is not None and isinstance(val, str) and type(val) is not str:
            record[key] = str(val)

    flags = []

    sku = (record.get("sku_name") or "").lower()
    if sku == "premium":
        flags.append("sku=premium")

    # Premium-only features (per Microsoft docs) we can infer from properties/policies.
    # If any is enabled/configured, mark as premium feature usage.
    if (record.get("retention_policy_status") or "").lower() in {"enabled", "true"}:
        flags.append("retention_policy")
    if (record.get("trust_policy_status") or "").lower() in {"enabled", "true"}:
        flags.append("content_trust")
    if (record.get("export_policy_status") or "").lower() in {"enabled", "true"}:
        flags.append("export_policy")
    if (record.get("encryption_status") or "").lower() in {"enabled", "true"}:
        flags.append("customer_managed_keys")
    if (record.get("dedicated_data_endpoints") or "").lower() in {"enabled", "true"}:
        flags.append("dedicated_data_endpoints")

    # Private endpoints / geo-replication are also Premium-only, but require additional API calls
    # that the current runner doesn't support (methods need more than RG argument), so we only
    # detect what is directly present on the registry resource.

    import json

    record["premium_feature_flags"] = json.dumps(flags)
    record["uses_premium_features"] = "true" if flags else "false"
    return True


# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

ACR_SERVICE = ServiceDefinition(
    name="ACR",
    namespace="Microsoft.ContainerRegistry/registries",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=ContainerRegistryManagementClient,
            list_method="registries.list",
            fallback_list_method="registries.list_by_resource_group",
            field_mapping=ACR_FIELD_MAPPING,
            table_config=ACR_REGISTRIES_TABLE,
            filter_fn=_acr_premium_flags,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            # --- Activity metrics (Total aggregation, P1D interval) ---
            # TotalPullCount / TotalPushCount are cumulative counters; P1D yields one
            # value per day representing the total for that calendar day, which is
            # consumed directly by the daily aggregation path in _save_daily_metrics.
            MetricSpec("TotalPullCount", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("TotalPushCount", unit="Count", aggregation="Total", interval="P1D"),

            # --- Storage metric (Average aggregation, PT15M interval) ---
            # StorageUsed is a point-in-time gauge (not a counter); Average is the
            # correct aggregation. Azure Monitor's documented minimum time grain for
            # this metric is PT1H — data may be returned at hourly granularity.
            MetricSpec("StorageUsed", unit="Bytes", aggregation="Average", interval="PT1H"),

            # --- Optional metrics (uncomment to enable) ---
            # SuccessfulPullCount: successful pulls — compare with TotalPullCount to
            # compute a pull success/failure rate.
            # MetricSpec("SuccessfulPullCount", unit="Count", aggregation="Total", interval="P1D"),

            # SuccessfulPushCount: successful pushes — compare with TotalPushCount to
            # compute a push success/failure rate.
            # MetricSpec("SuccessfulPushCount", unit="Count", aggregation="Total", interval="P1D"),

            # RunDuration: ACR Task run duration in milliseconds — non-zero only when
            # Tasks are configured.  Useful to detect active use of ACR Tasks (cost signal).
            # MetricSpec("RunDuration", unit="MilliSeconds", aggregation="Total", interval="P1D"),

            # AgentPoolCPUTime: CPU seconds consumed by dedicated agent pools —
            # non-zero only when custom agent pools are provisioned.
            # MetricSpec("AgentPoolCPUTime", unit="Seconds", aggregation="Total", interval="P1D"),
        ],
        resource_id_field="resource_id",
        table_config=ACR_METRICS_TABLE,
    ),
)

