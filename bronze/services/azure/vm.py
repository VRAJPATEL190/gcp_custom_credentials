"""VM service definition — pure config, no logic.

Declares how to fetch VMs, disks, and VM metrics from Azure,
and which Iceberg tables to write them to.
"""

from azure.mgmt.compute import ComputeManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

VM_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_virtual_machines",
    s3_path_suffix="azure/virtual_machines",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        "sku_name": "string",
        "vm_size": "string",
        "vm_type": "string",
        "os_type": "string",
        "os_disk_name": "string",
        "provisioning_state": "string",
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

VM_DISKS_TABLE = TableConfig(
    table_name="bronze_azure_disks",
    s3_path_suffix="azure/disks",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={
        "resource_id": "string",
        "name": "string",
        "disk_size_gb": "int",
        "disk_state": "string",
        "disk_tier": "string",
        "disk_type": "string",
        "attached_to": "string",
        "region": "string",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
    },
)

VM_METRICS_TABLE = TableConfig(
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

VM_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "hardware_profile.vm_size": "sku_name",
    "type": "vm_type",
    "storage_profile.os_disk.os_type": "os_type",
    "storage_profile.os_disk.name": "os_disk_name",
    "provisioning_state": "provisioning_state",
    "tags": "tags",
}

DISK_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "name",
    "disk_size_gb": "disk_size_gb",
    "disk_state": "disk_state",
    "sku.tier": "disk_tier",
    "os_type": "disk_type",
    "managed_by": "attached_to",
    "location": "region",
}

# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

VM_SERVICE = ServiceDefinition(
    name="VM",
    namespace="Microsoft.Compute/virtualMachines",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=ComputeManagementClient,
            list_method="virtual_machines.list_all",
            fallback_list_method="virtual_machines.list",
            field_mapping=VM_FIELD_MAPPING,
            table_config=VM_RESOURCES_TABLE,
        ),
        # ResourceFetcher(
        #     sdk_client_class=ComputeManagementClient,
        #     list_method="disks.list",
        #     field_mapping=DISK_FIELD_MAPPING,
        #     table_config=VM_DISKS_TABLE,
        # ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            MetricSpec("Percentage CPU", unit="Percent", aggregation="Average", interval="PT5M"),
            # MetricSpec("Percentage CPU", unit="Percent", aggregation="Percentile", percentile=90, interval="PT5M"),
            # MetricSpec("Available Memory Bytes", unit="Bytes", aggregation="Average"),
            # MetricSpec("Available Memory Bytes", unit="Bytes", aggregation="Percentile", percentile=90),
            # MetricSpec("Disk Read Bytes", unit="Bytes", aggregation="Average"),
            # MetricSpec("Disk Write Bytes", unit="Bytes", aggregation="Average"),
            # MetricSpec("Network In Total", unit="Bytes", aggregation="Average"),
            # MetricSpec("Network Out Total", unit="Bytes", aggregation="Average"),
        ],
        resource_id_field="resource_id",
        table_config=VM_METRICS_TABLE,
    ),
)
