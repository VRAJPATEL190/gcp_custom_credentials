"""Azure Container Apps (ACA) service definition — pure config, no logic.

Fetches ACAs and their Azure Monitor metrics.
"""

from azure.mgmt.appcontainers import ContainerAppsAPIClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

ACA_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_container_apps",
    s3_path_suffix="azure/container_apps",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "client_id": "string",
        "account_id": "string",
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "service_name": "string",
        "cloud_name": "string",
        "provisioning_state": "string",
        "managed_environment_id": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
        "sku_name": "string",
        "region": "string",
        "arm_sku_name": "string",
        "cpu_cores_provisioned": "double",
        "memory_gb_provisioned": "double",
        "location": "string",
    },
)

ACA_METRICS_TABLE = TableConfig(
    # Shared metrics table used by VM/ACR/SQL/ACA; reuse the same by convention.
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

ACA_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "provisioning_state": "provisioning_state",
    "managed_environment_id": "managed_environment_id",
    "template": "_template",
    "workload_profile_name": "sku_name",
}

def _enrich_aca(record: dict) -> bool:
    """Enrich ACA record with SKU details and resource provisioning.
    
    Extracts CPU and Memory from the first container in the template.
    Sets default SKU names if workload profile is missing.
    """
    if "region" in record and "location" not in record:
        record["location"] = record["region"]

    # Extract CPU/Memory from the template object (since [0] indexing isn't supported in base mapping)
    template = record.pop("_template", None)
    if template:
        # Template can be a dict from JSON dump or an object from SDK
        containers = getattr(template, "containers", []) if not isinstance(template, dict) else template.get("containers", [])
        if containers and len(containers) > 0:
            first_container = containers[0]
            resources = getattr(first_container, "resources", None) if not isinstance(first_container, dict) else first_container.get("resources")
            if resources:
                cpu = getattr(resources, "cpu", None) if not isinstance(resources, dict) else resources.get("cpu")
                memory = getattr(resources, "memory", None) if not isinstance(resources, dict) else resources.get("memory")
                
                # CPU is often a float/int or string like '0.5'
                if cpu:
                    try:
                        record["cpu_cores_provisioned"] = float(cpu)
                    except (ValueError, TypeError):
                        record["cpu_cores_provisioned"] = None
                
                # Memory is often a string like '1.0Gi'
                if memory:
                    if isinstance(memory, str):
                        clean_mem = ''.join([c for c in memory if c.isdigit() or c == '.'])
                        try:
                            record["memory_gb_provisioned"] = float(clean_mem)
                        except (ValueError, TypeError):
                            record["memory_gb_provisioned"] = None
                    else:
                        record["memory_gb_provisioned"] = float(memory)

    # Handle SKU names: Default to 'Standard' and replace 'Consumption' with 'Standard'
    sku = record.get("sku_name")
    if not sku or sku == "Consumption":
        record["sku_name"] = "Standard"
    
    record["arm_sku_name"] = record["sku_name"]
            
    return True


# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

ACA_SERVICE = ServiceDefinition(
    name="ACA",
    namespace="Microsoft.App/containerApps",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=ContainerAppsAPIClient,
            list_method="container_apps.list_by_subscription",
            fallback_list_method="container_apps.list_by_resource_group",
            field_mapping=ACA_FIELD_MAPPING,
            table_config=ACA_RESOURCES_TABLE,
            filter_fn=_enrich_aca,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            # MetricSpec("UsageNanoCores", unit="Count", aggregation="Average", interval="PT5M"),
            MetricSpec("MemoryPercentage", unit="Percent", aggregation="Average", interval="PT5M"),
            # MetricSpec("RxBytes", unit="Bytes", aggregation="Total", interval="P1D"),
            # MetricSpec("Replicas", unit="Count", aggregation="Average", interval="PT5M"),
            MetricSpec("CpuPercentage", unit="Percent", aggregation="Average", interval="PT5M"),
            # MetricSpec("WorkingSetBytes", unit="Bytes", aggregation="Average", interval="PT5M"),
            # MetricSpec("Requests", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("RestartCount", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("ResponseTime", unit="Seconds", aggregation="Average", interval="PT5M"),
            # MetricSpec("TxBytes", unit="Bytes", aggregation="Total", interval="P1D"),
        ],
        resource_id_field="resource_id",
        table_config=ACA_METRICS_TABLE,
    ),
)
