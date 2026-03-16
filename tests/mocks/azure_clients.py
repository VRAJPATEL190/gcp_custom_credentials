"""Mock Azure SDK clients for testing."""


class MockVM:
    def __init__(self, vm_id="vm-1", name="test-vm", location="eastus"):
        self.id = vm_id
        self.name = name
        self.location = location
        self.provisioning_state = "Succeeded"
        self.tags = {"env": "test"}
        self.hardware_profile = type("HP", (), {"vm_size": "Standard_B2s"})()
        self.storage_profile = type(
            "SP",
            (),
            {
                "os_disk": type(
                    "OSD", (), {"os_type": "Linux", "name": "osdisk-1"}
                )()
            },
        )()


class MockDisk:
    def __init__(self, disk_id="disk-1", name="test-disk"):
        self.id = disk_id
        self.name = name
        self.disk_size_gb = 128
        self.disk_state = "Attached"
        self.os_type = "Linux"
        self.managed_by = "/subscriptions/.../vm-1"
        self.location = "eastus"
        self.sku = type("SKU", (), {"tier": "Premium"})()


class MockMetricDataPoint:
    def __init__(self, timestamp, average):
        self.time_stamp = timestamp
        self.average = average


class MockTimeSeries:
    def __init__(self, data_points):
        self.data = data_points


class MockMetricValue:
    def __init__(self, timeseries):
        self.timeseries = timeseries


class MockMetricResponse:
    def __init__(self, values):
        self.value = values


class MockMetricsOperations:
    def __init__(self, data_points=None):
        self._data_points = data_points or []

    def list(self, resource_uri, metricnames, timespan, interval, aggregation, **kwargs):
        timeseries = MockTimeSeries(self._data_points)
        metric_value = MockMetricValue([timeseries])
        return MockMetricResponse([metric_value])


class MockVMOperations:
    def __init__(self, vms=None):
        self._vms = vms or [MockVM()]

    def list_all(self):
        return iter(self._vms)

    def list(self, resource_group_name):
        return iter(self._vms)


class MockDiskOperations:
    def __init__(self, disks=None):
        self._disks = disks or [MockDisk()]

    def list(self):
        return iter(self._disks)


class MockComputeManagementClient:
    def __init__(self, credential=None, subscription_id=None):
        self.virtual_machines = MockVMOperations()
        self.disks = MockDiskOperations()


class MockMonitorManagementClient:
    def __init__(self, credential=None, subscription_id=None, data_points=None):
        self.metrics = MockMetricsOperations(data_points)
