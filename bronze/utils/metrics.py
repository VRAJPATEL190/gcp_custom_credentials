import logging
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)


def _parse_interval_minutes(interval: str) -> int:
    """Parse an ISO 8601 duration (e.g. PT5M, PT1H, P1D) into minutes."""
    m = re.match(r"P(?:(\d+)D)?T?(?:(\d+)H)?(?:(\d+)M)?", interval)
    if not m:
        return 5  # safe default
    days = int(m.group(1) or 0)
    hours = int(m.group(2) or 0)
    minutes = int(m.group(3) or 0)
    return days * 1440 + hours * 60 + minutes


def _floor_timestamp(ts: datetime, interval_minutes: int) -> datetime:
    """Round a timestamp down to the nearest interval boundary."""
    total_minutes = ts.hour * 60 + ts.minute
    floored_minutes = (total_minutes // interval_minutes) * interval_minutes
    return ts.replace(hour=floored_minutes // 60, minute=floored_minutes % 60, second=0, microsecond=0)


# Registry for synthetic metrics and transformation hooks
_SYNTHETIC_METRICS = set()
_TRANSFORM_HOOKS = []


def register_synthetic_metrics(names: list):
    """Register metric names that should not be fetched from Azure Monitor."""
    for name in names:
        _SYNTHETIC_METRICS.add(name)


def register_transform_hook(hook_fn):
    """Register a function to transform metric rows after fetching.

    Hook signature: hook_fn(resource_id: str, metric_specs: list, rows: list) -> list
    """
    _TRANSFORM_HOOKS.append(hook_fn)


def fetch_metrics(
    monitor_client,
    resource_id: str,
    metric_specs: list,
    window_days: int,
) -> list:
    """Fetch metrics from Azure Monitor.

    Each MetricSpec declares its own interval and aggregation.
    The aggregation is passed directly to Azure Monitor (e.g. Average, Maximum, Minimum, Total, Count).
    """
    end_time = datetime.now(timezone.utc)
    start_time = end_time - timedelta(days=window_days)
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    timespan = f"{start_time.strftime(fmt)}/{end_time.strftime(fmt)}"

    # Filter out synthetic metrics before calling Azure
    azure_specs = [s for s in metric_specs if s.metric_name not in _SYNTHETIC_METRICS]

    # Group specs by (metric_name, interval, aggregation) to batch API calls
    call_groups = defaultdict(list)
    for spec in azure_specs:
        call_groups[(spec.metric_name, spec.interval, spec.aggregation)].append(spec)

    all_rows = []

    # Only call Azure if we have real metrics to fetch
    if call_groups:
        for (metric_name, interval, aggregation), specs in call_groups.items():
            try:
                response = monitor_client.metrics.list(
                    resource_uri=resource_id,
                    metricnames=metric_name,
                    timespan=timespan,
                    interval=interval,
                    aggregation=aggregation,
                )
                interval_minutes = _parse_interval_minutes(interval)
                data = _extract_data_points(response, aggregation)
                for ts, value in data:
                    floored = _floor_timestamp(ts, interval_minutes)
                    all_rows.append({
                        "metric_name": metric_name,
                        "aggregation_type": aggregation,
                        "timestamp": floored.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "metric_value": round(value, 6),
                    })
            except Exception:
                logger.warning(
                    "Failed to fetch metric '%s' (%s, %s) for resource %s",
                    metric_name, aggregation, interval, resource_id, exc_info=True,
                )

    # Apply transformation hooks (this is where ACI synthetic metrics are added)
    for hook in _TRANSFORM_HOOKS:
        try:
            all_rows = hook(resource_id, metric_specs, all_rows)
        except Exception:
            logger.error("Error in metric transform hook for resource %s", resource_id, exc_info=True)

    return all_rows


def _extract_data_points(response, aggregation: str) -> list:
    """Pull (timestamp, value) pairs from an Azure Monitor response.

    Reads the field matching the aggregation type (e.g. dp.average, dp.maximum, dp.total).
    """
    attr = aggregation.lower()
    data = []
    for metric in response.value:
        for timeseries in metric.timeseries:
            for dp in timeseries.data:
                value = getattr(dp, attr, None)
                if value is not None:
                    data.append((dp.time_stamp, value))
    return data
