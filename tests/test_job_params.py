import pytest

from bronze.config.job_params import parse_job_params


def _make_raw_args(**overrides):
    defaults = {
        "JOB_NAME": "test-job",
        "WINDOW_DAYS": "7",
        "ACTIVE_SERVICES": "VM,SQL",
        "SUBSCRIPTION_ID": "sub-123",
        "CLIENT_ID": "client-1",
        "ACCOUNT_ID": "account-1",
        "S3_BUCKET": "my-bucket",
    }
    defaults.update(overrides)
    return defaults


class TestParseJobParams:
    def test_parses_all_fields(self):
        params = parse_job_params(_make_raw_args())
        assert params.job_name == "test-job"
        assert params.window_days == 7
        assert params.subscription_id == "sub-123"
        assert params.s3_bucket == "my-bucket"

    def test_active_services_split_and_uppercased(self):
        params = parse_job_params(_make_raw_args(ACTIVE_SERVICES="vm, sql , storage"))
        assert params.active_services == ["VM", "SQL", "STORAGE"]

    def test_active_services_empty_string(self):
        params = parse_job_params(_make_raw_args(ACTIVE_SERVICES=""))
        assert params.active_services == []

    def test_window_days_defaults_to_7(self):
        raw = _make_raw_args()
        del raw["WINDOW_DAYS"]
        params = parse_job_params(raw)
        assert params.window_days == 7

    def test_missing_required_field_raises(self):
        raw = _make_raw_args()
        del raw["SUBSCRIPTION_ID"]
        with pytest.raises(KeyError):
            parse_job_params(raw)
