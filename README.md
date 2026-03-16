# Finomics Custom Recs — Bronze Layer

AWS Glue job that ingests Azure cloud resource data into Iceberg tables. Each Azure service (VM, SQL, Storage, etc.) is defined as **pure configuration** — field mappings, metric names, and table schemas. A single generic runner executes all services with zero custom code per service.

## Architecture

```
glue_entry.py
  ├─ parse_job_params()        → JobParams dataclass
  ├─ create_spark_session()    → SparkSession with Iceberg catalog
  └─ for each active service:
       ├─ look up ServiceDefinition from registry
       └─ AzureServiceRunner(definition).run()
            ├─ for each ResourceFetcher in definition:
            │    ├─ instantiate Azure SDK client (from config)
            │    ├─ call list method (with per-RG fallback if needed)
            │    ├─ map fields using dot-path field_mapping
            │    ├─ stamp metadata (client_id, account_id, year_month, etc.)
            │    ├─ apply optional filter_fn
            │    └─ MERGE INTO Iceberg table
            └─ if metrics defined:
                 ├─ for each primary resource: query Azure Monitor
                 ├─ aggregate hourly data → daily averages
                 └─ MERGE INTO shared metrics Iceberg table
```

## Project Structure

```
finomics-custom-recs-bronze/
├── glue_entry.py                          # AWS Glue entry point (thin orchestrator)
├── requirements.txt                       # Python dependencies
├── bronze/
│   ├── config/
│   │   ├── job_params.py                  # JobParams dataclass + parse_job_params()
│   │   └── table_config.py               # TableConfig dataclass (name, keys, partitions, schema)
│   ├── core/
│   │   ├── spark.py                       # create_spark_session() with Iceberg/Glue catalog
│   │   ├── iceberg.py                     # save_to_iceberg() — CREATE IF NOT EXISTS + MERGE INTO
│   │   └── metadata.py                    # stamp_metadata() — adds client_id, year_month, etc.
│   ├── auth/
│   │   └── azure_auth.py                  # get_azure_credential() → ClientSecretCredential
│   ├── services/
│   │   ├── base.py                        # ServiceDefinition, ResourceFetcher, MetricDefinition
│   │   │                                  #   dataclasses + AzureServiceRunner (all logic lives here)
│   │   ├── registry.py                    # register() / get_service_definition() by name
│   │   └── azure/
│   │       ├── __init__.py                # Auto-registers all Azure service definitions
│   │       └── vm.py                      # VM service config (field mappings, metrics, tables)
│   └── utils/
│       └── metrics.py                     # fetch_daily_metrics() — Azure Monitor → daily averages
└── tests/
    ├── conftest.py                        # Shared fixtures (sample_params)
    ├── mocks/
    │   └── azure_clients.py               # Mock Azure SDK clients for testing
    ├── test_job_params.py                 # Tests for parameter parsing
    └── test_service_runner.py             # Tests for field mapping, filtering, metrics aggregation
```

## Key Concepts

### ServiceDefinition (pure config)

Each Azure service is a frozen dataclass with **no logic** — just data describing what to fetch and where to store it:

```python
ServiceDefinition(
    name="VM",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=ComputeManagementClient,
            list_method="virtual_machines.list_all",        # dot-path to SDK method
            fallback_list_method="virtual_machines.list",   # per-RG fallback
            field_mapping={                                 # Azure attr → output column
                "id": "resource_id",
                "location": "region",
                "hardware_profile.vm_size": "vm_size",
            },
            table_config=VM_RESOURCES_TABLE,
        ),
    ],
    metrics=MetricDefinition(
        metric_names=["Percentage CPU", "Available Memory Bytes", ...],
        resource_id_field="resource_id",
        table_config=VM_METRICS_TABLE,
    ),
)
```

### AzureServiceRunner (all logic)

A single class in `bronze/services/base.py` that takes any `ServiceDefinition` and:
1. Instantiates the declared SDK clients
2. Calls the declared list methods
3. Maps fields using dot-path traversal
4. Stamps metadata and applies filters
5. Fetches metrics from Azure Monitor
6. Upserts everything into Iceberg via MERGE INTO

### TableConfig (declarative schema)

```python
TableConfig(
    table_name="bronze_azure_virtual_machines",
    s3_path_suffix="azure/virtual_machines",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={"resource_id": "string", "vm_size": "string", ...},
)
```

## Adding a New Azure Service

To add a new service (e.g., SQL Database), create **one file**:

### 1. Create `bronze/services/azure/sql.py`

```python
from azure.mgmt.sql import SqlManagementClient
from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, ResourceFetcher, ServiceDefinition

SQL_DATABASES_TABLE = TableConfig(
    table_name="bronze_azure_sql_databases",
    s3_path_suffix="azure/sql_databases",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    column_schema={...},
)

SQL_SERVICE = ServiceDefinition(
    name="SQL",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=SqlManagementClient,
            list_method="databases.list_by_server",
            field_mapping={"id": "resource_id", "name": "name", "location": "region"},
            table_config=SQL_DATABASES_TABLE,
        ),
    ],
    metrics=MetricDefinition(
        metric_names=["dtu_consumption_percent", "storage_percent"],
        resource_id_field="resource_id",
        table_config=VM_METRICS_TABLE,  # shared metrics table
    ),
)
```

### 2. Register it in `bronze/services/azure/__init__.py`

```python
from bronze.services.azure.vm import VM_SERVICE
from bronze.services.azure.sql import SQL_SERVICE  # add this
from bronze.services.registry import register

register(VM_SERVICE)
register(SQL_SERVICE)  # add this
```

### 3. Add `"SQL"` to the `ACTIVE_SERVICES` Glue job parameter

That's it — no changes to the runner, entry point, or core infrastructure.

## Glue Job Parameters

| Parameter | Required | Description |
|-----------|----------|-------------|
| `ACTIVE_SERVICES` | Yes | Comma-separated service names, e.g. `"VM,SQL"` |
| `WINDOW_DAYS` | No | Metrics lookback window in days (default: 7) |
| `SUBSCRIPTION_ID` | Yes | Azure subscription ID |
| `AZURE_CLIENT_ID` | Yes | Azure service principal client ID |
| `AZURE_CLIENT_SECRET` | Yes | Azure service principal secret |
| `TENANT_ID` | Yes | Azure AD tenant ID |
| `CLIENT_ID` | Yes | Internal Finomics client identifier |
| `ACCOUNT_ID` | Yes | Internal Finomics account identifier |
| `S3_BUCKET` | Yes | S3 bucket for Iceberg warehouse |
| `ICEBERG_CATALOG` | No | Catalog name (default: `glue_catalog`) |
| `ICEBERG_DATABASE` | No | Database name (default: `bronze`) |

## Output Tables (VM Service)

| Table | Key Columns | Description |
|-------|-------------|-------------|
| `bronze_azure_virtual_machines` | client_id, account_id, resource_id | VM resources |
| `bronze_azure_disks` | client_id, account_id, resource_id | Managed disks |
| `bronze_azure_metrics` | client_id, account_id, resource_id, date, metric_name | Daily metric averages (shared across services) |

## Development

### Install dependencies

```bash
pip install -r requirements.txt
```

### Run tests

```bash
pytest tests/ -v
```

### Deploy to Glue

1. Zip the `bronze/` package: `cd bronze && zip -r ../bronze.zip . && cd ..`
2. Upload `glue_entry.py` as the Glue script (`--scriptLocation`)
3. Upload `bronze.zip` as `--extra-py-files`
