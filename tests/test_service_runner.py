from unittest.mock import MagicMock, patch
from datetime import datetime, timezone

from bronze.config.table_config import TableConfig
from bronze.services.base import (
    AzureServiceRunner,
    MetricDefinition,
    MetricSpec,
    ResourceFetcher,
    ServiceDefinition,
    _resolve_attr,
)
from tests.mocks.azure_clients import (
    MockComputeManagementClient,
    MockMetricDataPoint,
    MockMonitorManagementClient,
)


# ---------------------------------------------------------------------------
# _resolve_attr tests
# ---------------------------------------------------------------------------


class TestResolveAttr:
    def test_simple_attr(self):
        obj = type("O", (), {"name": "foo"})()
        assert _resolve_attr(obj, "name") == "foo"

    def test_nested_attr(self):
        from tests.mocks.azure_clients import MockVM

        vm = MockVM()
        assert _resolve_attr(vm, "hardware_profile.vm_size") == "Standard_B2s"

    def test_dict_key(self):
        d = {"a": {"b": 42}}
        assert _resolve_attr(d, "a.b") == 42

    def test_missing_returns_none(self):
        obj = type("O", (), {})()
        assert _resolve_attr(obj, "nonexistent.path") is None


# ---------------------------------------------------------------------------
# AzureServiceRunner tests
# ---------------------------------------------------------------------------

DUMMY_TABLE = TableConfig(
    table_name="test_table",
    s3_path_suffix="test/path",
    key_columns=("client_id", "resource_id"),
    partition_columns=("year_month",),
    column_schema={
        "resource_id": "string",
        "name": "string",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
    },
)

METRICS_TABLE = TableConfig(
    table_name="test_metrics",
    s3_path_suffix="test/metrics",
    key_columns=("client_id", "resource_id", "date", "metric_name", "aggregation_type"),
    partition_columns=("year_month",),
    column_schema={
        "client_id": "string",
        "account_id": "string",
        "resource_id": "string",
        "resource_name": "string",
        "service_name": "string",
        "namespace": "string",
        "date": "string",
        "metric_name": "string",
        "metric_value": "double",
        "aggregation_type": "string",
        "timestamp": "string",
        "unit": "string",
        "region": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "string",
    },
)


class TestAzureServiceRunner:
    @patch("bronze.services.base.save_to_iceberg", return_value=1)
    @patch("bronze.services.base.get_azure_credential")
    def test_fetch_resources_maps_fields(self, mock_cred, mock_save, sample_params):
        definition = ServiceDefinition(
            name="VM",
            namespace="Microsoft.Compute/virtualMachines",
            resource_fetchers=[
                ResourceFetcher(
                    sdk_client_class=MockComputeManagementClient,
                    list_method="virtual_machines.list_all",
                    field_mapping={"id": "resource_id", "name": "name"},
                    table_config=DUMMY_TABLE,
                ),
            ],
        )
        runner = AzureServiceRunner(
            spark=MagicMock(), params=sample_params, definition=definition
        )
        runner.run()

        call_args = mock_save.call_args_list[0]
        records = call_args[0][1]
        assert len(records) == 1
        assert records[0]["resource_id"] == "vm-1"
        assert records[0]["name"] == "test-vm"
        assert records[0]["client_id"] == "finomics-client-1"

    @patch("bronze.services.base.save_to_iceberg", return_value=1)
    @patch("bronze.services.base.get_azure_credential")
    def test_filter_fn_excludes_records(self, mock_cred, mock_save, sample_params):
        definition = ServiceDefinition(
            name="VM",
            namespace="Microsoft.Compute/virtualMachines",
            resource_fetchers=[
                ResourceFetcher(
                    sdk_client_class=MockComputeManagementClient,
                    list_method="virtual_machines.list_all",
                    field_mapping={"id": "resource_id", "name": "name"},
                    table_config=DUMMY_TABLE,
                    filter_fn=lambda r: r["name"] != "test-vm",
                ),
            ],
        )
        runner = AzureServiceRunner(
            spark=MagicMock(), params=sample_params, definition=definition
        )
        runner.run()

        records = mock_save.call_args_list[0][0][1]
        assert len(records) == 0

    @patch("bronze.services.base.save_to_iceberg", return_value=1)
    @patch("bronze.services.base.get_azure_credential")
    def test_metrics_fetched_for_primary_resources(
        self, mock_cred, mock_save, sample_params
    ):
        data_points = [
            MockMetricDataPoint(
                datetime(2026, 3, 14, 10, 0, tzinfo=timezone.utc), 45.0
            ),
            MockMetricDataPoint(
                datetime(2026, 3, 14, 11, 0, tzinfo=timezone.utc), 55.0
            ),
        ]

        mock_monitor = MockMonitorManagementClient(data_points=data_points)

        definition = ServiceDefinition(
            name="VM",
            namespace="Microsoft.Compute/virtualMachines",
            resource_fetchers=[
                ResourceFetcher(
                    sdk_client_class=MockComputeManagementClient,
                    list_method="virtual_machines.list_all",
                    field_mapping={"id": "resource_id", "name": "name", "location": "region"},
                    table_config=DUMMY_TABLE,
                ),
            ],
            metrics=MetricDefinition(
                metric_specs=[MetricSpec("Percentage CPU", unit="Percent", aggregation="Average")],
                resource_id_field="resource_id",
                table_config=METRICS_TABLE,
            ),
        )
        runner = AzureServiceRunner(
            spark=MagicMock(), params=sample_params, definition=definition
        )

        # Patch MonitorManagementClient where it's lazily imported
        with patch(
            "azure.mgmt.monitor.MonitorManagementClient",
            return_value=mock_monitor,
        ):
            runner.run()

        # save_to_iceberg called twice: once for resources, once for metrics
        assert mock_save.call_count == 2
        metric_records = mock_save.call_args_list[1][0][1]
        assert len(metric_records) == 2  # two hourly data points
        assert metric_records[0]["metric_name"] == "Percentage CPU"
        assert metric_records[0]["aggregation_type"] == "Average"
        assert metric_records[0]["metric_value"] == 45.0
        assert metric_records[1]["metric_value"] == 55.0
        assert metric_records[0]["resource_name"] == "test-vm"
        assert metric_records[0]["service_name"] == "VM"
        assert metric_records[0]["namespace"] == "Microsoft.Compute/virtualMachines"
        assert metric_records[0]["unit"] == "Percent"
        assert metric_records[0]["region"] == "eastus"
        assert metric_records[0]["date"] == "2026-03-14"
        assert "job_runtime_utc" in metric_records[0]
