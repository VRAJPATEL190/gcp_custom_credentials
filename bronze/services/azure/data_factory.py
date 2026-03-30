"""Data Factory service definition — pure config, no logic.

Declares how to fetch Data Factories, Integration Runtimes, and metrics from Azure,
and which Iceberg tables to write them to.

Follows the same pattern as VM service (vm.py):
  - Multiple resource types (factories, integration runtimes)
  - Comprehensive metrics collection
  - Structured field mappings and table configs
"""

from azure.mgmt.datafactory import DataFactoryManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

# Primary Data Factory resources table
DATA_FACTORY_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_data_factory",
    s3_path_suffix="azure/data_factory/resources",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        "provisioning_state": "string",
        "tags": "string",
        "service_name": "string",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
        "sku_name": "string",
        "integration_runtime_type": "string",
        "node_size": "string",
        "node_count": "string",
    },
)

# Integration Runtime details table
INTEGRATION_RUNTIME_TABLE = TableConfig(
    table_name="bronze_azure_integration_runtimes",
    s3_path_suffix="azure/data_factory/integration_runtimes",
    key_columns=("client_id", "account_id", "resource_id", "ir_name"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",  # Parent Data Factory resource ID
        "factory_name": "string",
        "ir_resource_id": "string",  # IR object resource ID
        "ir_name": "string",
        "ir_type": "string",  # Managed | SelfHosted | Azure
        "ir_state": "string",  # Started | Starting | Stopped | Stopping
        "ir_status": "string",  # Online | NeedRegistration | Unhealthy | etc.
        "sku_name": "string",  # e.g. "Standard_D8_v3", "SelfHosted", "Azure-General-8"
        "sku_tier": "string",  # "Azure-SSIS" | "SelfHosted" | "Azure"
        "node_size": "string",  # For managed SSIS — VM SKU (e.g. "Standard_D8_v3")
        "node_count": "int",  # Number of IR nodes (SSIS only)
        "compute_type": "string",  # For Azure IR — "General" | "Memory" | "Compute"
        "core_count": "int",  # For Azure IR — core count
        "is_primary": "string",  # "true" if this is the primary IR for the factory
        "client_id": "string",
        "account_id": "string",
        "service_name": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
    },
)

# Data Factory metrics table (executions, run counts, IR performance)
DATA_FACTORY_METRICS_TABLE = TableConfig(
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

# Combined Data Factory and Integration Runtime table
DATA_FACTORY_COMBINED_TABLE = TableConfig(
    table_name="bronze_azure_data_factory_ir",
    s3_path_suffix="azure/data_factory/combined",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        "provisioning_state": "string",
        "tags": "string",
        "service_name": "string",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
        "ir_name": "string",
        "sku_name": "string",
        "sku_tier": "string",
        "ir_type": "string",
        "node_size": "string",
        "node_count": "int",
    },
)

# ---------------------------------------------------------------------------
# Field mappings: Azure SDK attribute dot-path → output column name
# ---------------------------------------------------------------------------

DATA_FACTORY_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "provisioning_state": "provisioning_state",
    "tags": "tags",
}

INTEGRATION_RUNTIME_FIELD_MAPPING = {
    "factory.id": "resource_id",
    "factory.name": "factory_name",
    "id": "ir_resource_id",  # raw IR object UUID; parent Data Factory ID is set explicitly in runner
    "name": "ir_name",
    "properties.type": "ir_type",
    "properties.state": "ir_state",
    "properties.description": "description",
    "properties.compute_properties.node_size": "node_size",
    "properties.compute_properties.number_of_nodes": "node_count",
    "properties.ssis_properties.edition": "sku_tier",
    # fallback fields for compatibility and old behavior
    "properties.self_contained_interactive_authoring_enabled": "is_primary",
}


def _enrich_integration_runtime(record: dict) -> bool:
    """Add derived SKU values from integration runtime properties."""
    ir_type = (record.get("ir_type") or "").strip()

    # metadata: unify separate names
    record["integration_runtime_type"] = ir_type

    node_size = record.get("node_size")
    node_count = record.get("node_count")

    if node_size:
        record["sku_name"] = node_size
    elif ir_type.lower() == "selfhosted":
        record["sku_name"] = "SelfHosted"
    else:
        record["sku_name"] = ir_type or ""

    if not record.get("sku_tier"):
        record["sku_tier"] = ir_type or ""

    if node_count is None or node_count == "":
        record["node_count"] = 0
    else:
        try:
            record["node_count"] = int(node_count)
        except (ValueError, TypeError):
            record["node_count"] = 0

    return True

# ---------------------------------------------------------------------------
# Metric definitions for Data Factory
# ---------------------------------------------------------------------------

DATA_FACTORY_METRIC_SPECS = [
    # Pipeline execution metrics
    MetricSpec("PipelineSucceededRuns", unit="Count", aggregation="Total", interval="P1D"),
    MetricSpec("PipelineFailedRuns", unit="Count", aggregation="Total", interval="P1D"),
    # MetricSpec("TriggeredPipelineRuns", unit="Count", aggregation="Total", interval="PT1H"),
    
    # Activity execution metrics
    # MetricSpec("ActivitySucceededRuns", unit="Count", aggregation="Total", interval="PT1H"),
    # MetricSpec("ActivityFailedRuns", unit="Count", aggregation="Total", interval="PT1H"),
    # MetricSpec("ActivityCancelledRuns", unit="Count", aggregation="Total", interval="PT1H"),
    
    # Trigger execution metrics
    # MetricSpec("TriggerSucceededRuns", unit="Count", aggregation="Total", interval="PT1H"),
    # MetricSpec("TriggerFailedRuns", unit="Count", aggregation="Total", interval="PT1H"),
    
    # Copy activity metrics
    # MetricSpec("CopyActivityRunsSucceeded", unit="Count", aggregation="Total", interval="PT1H"),
    # MetricSpec("CopyActivityRunsFailed", unit="Count", aggregation="Total", interval="PT1H"),
    # MetricSpec("CopyActivityRunsDataRead", unit="Bytes", aggregation="Total", interval="PT1H"),
    # MetricSpec("CopyActivityRunsDataWritten", unit="Bytes", aggregation="Total", interval="PT1H"),
    # MetricSpec("CopyActivityRunsDuration", unit="Milliseconds", aggregation="Average", interval="PT1H"),
    
    # Integration Runtime performance metrics (self-hosted IR only — not applicable for Azure-SSIS IR)
    MetricSpec("IntegrationRuntimeCpuPercentage", unit="Percent", aggregation="Average", interval="PT5M"),
    # MetricSpec("IntegrationRuntimeAvailableMemory", unit="Megabytes", aggregation="Average", interval="PT5M"),
    # MetricSpec("IntegrationRuntimeAverageTaskPickupDelay", unit="Seconds", aggregation="Average", interval="PT5M"),
    # MetricSpec("IntegrationRuntimeQueueLength", unit="Count", aggregation="Average", interval="PT5M"),
    # MetricSpec("IntegrationRuntimeNodeCpuUtilization", unit="Percent", aggregation="Average", interval="PT5M"),
    # MetricSpec("IntegrationRuntimeNetworkInBytes", unit="Bytes", aggregation="Total", interval="PT1H"),
    # MetricSpec("IntegrationRuntimeNetworkOutBytes", unit="Bytes", aggregation="Total", interval="PT1H"),

    # Azure-SSIS IR metrics
    # MetricSpec("SSISIntegrationRuntimeStarted", unit="Count", aggregation="Total", interval="P1D"),
    # MetricSpec("SSISIntegrationRuntimeStopped", unit="Count", aggregation="Total", interval="P1D"),
    # MetricSpec("SSISPackageExecutionSucceeded", unit="Count", aggregation="Total", interval="P1D"),
    # MetricSpec("SSISPackageExecutionFailed", unit="Count", aggregation="Total", interval="P1D"),
    # MetricSpec("SSISPackageExecutionCancelled", unit="Count", aggregation="Total", interval="P1D"),
]

# ---------------------------------------------------------------------------
# Post-processor: create combined table with Integration Runtime details
# ---------------------------------------------------------------------------

def _create_data_factory_combined_table(spark, params, fetched_data: dict) -> None:
    """Create a combined table of Data Factory resources with Integration Runtime details."""
    import logging
    from bronze.core.iceberg import _full_table_name

    logger = logging.getLogger(__name__)

    combined_table = _full_table_name(params, DATA_FACTORY_COMBINED_TABLE)
    
    # Get table configs from service definition
    resources_table = _full_table_name(params, DATA_FACTORY_RESOURCES_TABLE)
    ir_table = _full_table_name(params, INTEGRATION_RUNTIME_TABLE)

    # Check if tables exist before creating view
    try:
        spark.table(resources_table).count()
        spark.table(ir_table).count()
    except Exception as e:
        logger.warning("Tables not ready for view creation, skipping: %s", e)
        return

    create_table_sql = f"""
    CREATE TABLE {combined_table} AS
    SELECT
        a.resource_id,
        a.resource_name,
        a.resource_group,
        a.region,
        a.provisioning_state,
        a.tags,
        a.service_name,
        a.client_id,
        a.account_id,
        a.cloud_name,
        a.year_month,
        a.ingestion_timestamp,
        a.job_runtime_utc,
        b.ir_name,
        b.sku_name,
        b.sku_tier,
        b.ir_type,
        b.node_size,
        b.node_count
    FROM {resources_table} a
    LEFT OUTER JOIN {ir_table} b ON a.resource_id = b.resource_id
    """

    try:
        # Drop table if it exists, since Glue catalog doesn't support views
        spark.sql(f"DROP TABLE IF EXISTS {combined_table}")
        spark.sql(create_table_sql)
        logger.info("Created combined Data Factory table: %s", combined_table)
    except Exception as e:
        logger.error("Failed to create Data Factory table: %s", e)
        raise

# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

DATA_FACTORY_SERVICE = ServiceDefinition(
    name="Azure Data Factory v2",
    namespace="Microsoft.DataFactory/factories",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=DataFactoryManagementClient,
            list_method="factories.list",
            field_mapping=DATA_FACTORY_FIELD_MAPPING,
            table_config=DATA_FACTORY_RESOURCES_TABLE,
        ),
        ResourceFetcher(
            sdk_client_class=DataFactoryManagementClient,
            list_method="integration_runtimes.list_by_factory",
            field_mapping=INTEGRATION_RUNTIME_FIELD_MAPPING,
            table_config=INTEGRATION_RUNTIME_TABLE,
            filter_fn=_enrich_integration_runtime,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=DATA_FACTORY_METRIC_SPECS,
        resource_id_field="resource_id",
        table_config=DATA_FACTORY_METRICS_TABLE,
    ),
    post_processor=_create_data_factory_combined_table,
)
