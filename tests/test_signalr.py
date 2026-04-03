"""Dry-run tests for the SignalR bronze service definition."""

from unittest.mock import MagicMock, patch
from datetime import datetime, timezone

from bronze.services.base import AzureServiceRunner
from bronze.services.azure.signalr import SIGNALR_SERVICE, SIGNALR_FIELD_MAPPING, _enrich_signalr
from tests.mocks.azure_clients import MockMetricDataPoint, MockMonitorManagementClient


# ---------------------------------------------------------------------------
# Mock SignalR SDK objects
# ---------------------------------------------------------------------------

class MockSignalRResource:
    def __init__(self):
        self.id = "/subscriptions/sub-123/resourceGroups/rg-test/providers/Microsoft.SignalRService/SignalR/my-signalr"
        self.name = "my-signalr"
        self.location = "eastus"
        self.sku = type("SKU", (), {"name": "Standard_S1", "tier": "Standard", "capacity": 1})()
        self.kind = "SignalR"
        self.provisioning_state = "Succeeded"
        self.host_name = "my-signalr.service.signalr.net"
        self.public_port = 443
        self.server_port = 443
        self.version = "1.0"
        self.public_network_access = "Enabled"
        self.disable_local_auth = False
        self.disable_aad_auth = False
        self.features = [{"flag": "ServiceMode", "value": "Default"}]
        self.network_acls = {"default_action": "Allow"}
        self.tags = {"env": "production", "team": "backend"}


class MockSignalROperations:
    def __init__(self, resources=None):
        self._resources = resources or [MockSignalRResource()]

    def list_by_subscription(self):
        return iter(self._resources)

    def list_by_resource_group(self, resource_group_name):
        return iter(self._resources)


class MockSignalRManagementClient:
    def __init__(self, credential=None, subscription_id=None):
        self.signal_r = MockSignalROperations()


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestSignalRServiceDefinition:
    """Validate the service definition config is correct."""

    def test_service_name(self):
        assert SIGNALR_SERVICE.name == "SIGNALR"

    def test_namespace(self):
        assert SIGNALR_SERVICE.namespace == "Microsoft.SignalRService/SignalR"

    def test_has_one_fetcher(self):
        assert len(SIGNALR_SERVICE.resource_fetchers) == 1

    def test_has_metrics(self):
        assert SIGNALR_SERVICE.metrics is not None
        assert len(SIGNALR_SERVICE.metrics.metric_specs) == 6

    def test_metric_names(self):
        names = [s.metric_name for s in SIGNALR_SERVICE.metrics.metric_specs]
        assert "ConnectionCount" in names
        assert "MessageCount" in names
        assert "InboundTraffic" in names
        assert "OutboundTraffic" in names
        assert "ServerLoad" in names
        assert "ConnectionQuotaUtilization" in names

    def test_field_mapping_has_required_keys(self):
        assert "id" in SIGNALR_FIELD_MAPPING
        assert "name" in SIGNALR_FIELD_MAPPING
        assert "location" in SIGNALR_FIELD_MAPPING
        assert "sku.name" in SIGNALR_FIELD_MAPPING

    def test_table_config(self):
        table = SIGNALR_SERVICE.resource_fetchers[0].table_config
        assert table.table_name == "bronze_azure_signalr"
        assert "resource_id" in table.key_columns
        assert "client_id" in table.partition_columns


class TestSignalRDryRun:
    """Dry-run the runner with mock SDK client — no Spark, no Iceberg."""

    @patch("bronze.services.base.save_to_iceberg", return_value=1)
    @patch("bronze.services.base.get_azure_credential")
    def test_fetch_resources_maps_all_fields(self, mock_cred, mock_save, sample_params):
        # Swap the real SDK class with our mock
        from bronze.services.base import ResourceFetcher, ServiceDefinition
        patched_fetcher = ResourceFetcher(
            sdk_client_class=MockSignalRManagementClient,
            list_method="signal_r.list_by_subscription",
            fallback_list_method="signal_r.list_by_resource_group",
            field_mapping=SIGNALR_FIELD_MAPPING,
            table_config=SIGNALR_SERVICE.resource_fetchers[0].table_config,
            filter_fn=_enrich_signalr,
        )
        patched_def = ServiceDefinition(
            name=SIGNALR_SERVICE.name,
            namespace=SIGNALR_SERVICE.namespace,
            resource_fetchers=[patched_fetcher],
        )

        runner = AzureServiceRunner(
            spark=MagicMock(), params=sample_params, definition=patched_def
        )
        runner.run()

        records = mock_save.call_args_list[0][0][1]
        assert len(records) == 1

        r = records[0]
        # Core fields
        assert r["resource_id"] == "/subscriptions/sub-123/resourceGroups/rg-test/providers/Microsoft.SignalRService/SignalR/my-signalr"
        assert r["resource_name"] == "my-signalr"
        assert r["region"] == "eastus"
        # SKU
        assert r["sku_name"] == "Standard_S1"
        assert r["sku_tier"] == "Standard"
        assert r["sku_capacity"] == 1
        # Properties
        assert r["kind"] == "SignalR"
        assert r["provisioning_state"] == "Succeeded"
        assert r["host_name"] == "my-signalr.service.signalr.net"
        assert r["public_network_access"] == "Enabled"
        assert r["service_mode"] == "Default"
        # features should be popped by filter_fn
        assert "features" not in r
        # Metadata
        assert r["service_name"] == "SIGNALR"
        assert r["client_id"] == "finomics-client-1"
        assert r["account_id"] == "sub-123"
        assert r["cloud_name"] == "azure"
        assert "year_month" in r
        assert "ingestion_timestamp" in r
        assert "job_runtime_utc" in r
        # Resource group extracted from resource_id
        assert r["resource_group"] == "rg-test"

    @patch("bronze.services.base.save_to_iceberg", return_value=1)
    @patch("bronze.services.base.get_azure_credential")
    def test_fetch_with_metrics(self, mock_cred, mock_save, sample_params):
        data_points = [
            MockMetricDataPoint(
                datetime(2026, 3, 20, 10, 0, tzinfo=timezone.utc), 150.0
            ),
            MockMetricDataPoint(
                datetime(2026, 3, 20, 11, 0, tzinfo=timezone.utc), 200.0
            ),
        ]
        mock_monitor = MockMonitorManagementClient(data_points=data_points)

        from bronze.services.base import ResourceFetcher, ServiceDefinition, MetricDefinition, MetricSpec
        patched_fetcher = ResourceFetcher(
            sdk_client_class=MockSignalRManagementClient,
            list_method="signal_r.list_by_subscription",
            field_mapping=SIGNALR_FIELD_MAPPING,
            table_config=SIGNALR_SERVICE.resource_fetchers[0].table_config,
            filter_fn=_enrich_signalr,
        )
        patched_def = ServiceDefinition(
            name=SIGNALR_SERVICE.name,
            namespace=SIGNALR_SERVICE.namespace,
            resource_fetchers=[patched_fetcher],
            metrics=SIGNALR_SERVICE.metrics,
        )

        runner = AzureServiceRunner(
            spark=MagicMock(), params=sample_params, definition=patched_def
        )

        with patch(
            "azure.mgmt.monitor.MonitorManagementClient",
            return_value=mock_monitor,
        ):
            runner.run()

        # save_to_iceberg called twice: resources + metrics
        assert mock_save.call_count == 2

        metric_records = mock_save.call_args_list[1][0][1]
        assert len(metric_records) > 0

        m = metric_records[0]
        assert m["service_name"] == "SIGNALR"
        assert m["namespace"] == "Microsoft.SignalRService/SignalR"
        assert m["resource_name"] == "my-signalr"
        assert m["region"] == "eastus"
        assert "metric_name" in m
        assert "metric_value" in m
        assert "date" in m
        assert "job_runtime_utc" in m

    @patch("bronze.services.base.save_to_iceberg", return_value=1)
    @patch("bronze.services.base.get_azure_credential")
    def test_service_mode_extracted_and_tags_serialized(self, mock_cred, mock_save, sample_params):
        """service_mode extracted from features; tags should be JSON string."""
        import json
        from bronze.services.base import ResourceFetcher, ServiceDefinition
        patched_fetcher = ResourceFetcher(
            sdk_client_class=MockSignalRManagementClient,
            list_method="signal_r.list_by_subscription",
            field_mapping=SIGNALR_FIELD_MAPPING,
            table_config=SIGNALR_SERVICE.resource_fetchers[0].table_config,
            filter_fn=_enrich_signalr,
        )
        patched_def = ServiceDefinition(
            name=SIGNALR_SERVICE.name,
            namespace=SIGNALR_SERVICE.namespace,
            resource_fetchers=[patched_fetcher],
        )
        runner = AzureServiceRunner(
            spark=MagicMock(), params=sample_params, definition=patched_def
        )
        runner.run()

        r = mock_save.call_args_list[0][0][1][0]

        # service_mode extracted from features
        assert r["service_mode"] == "Default"
        # features should be removed
        assert "features" not in r

        # tags should be JSON-encoded string
        tags = json.loads(r["tags"])
        assert tags["env"] == "production"
