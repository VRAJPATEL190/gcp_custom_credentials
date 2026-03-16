import pytest

from bronze.config.job_params import JobParams


@pytest.fixture
def sample_params():
    return JobParams(
        job_name="test-job",
        window_days=7,
        active_services=["VM"],
        subscription_id="sub-123",
        client_id="finomics-client-1",
        account_id="account-1",
        iceberg_catalog="glue_catalog",
        iceberg_database="bronze",
        s3_bucket="test-bucket",
    )
