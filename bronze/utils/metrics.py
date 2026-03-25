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

    # Group specs by (metric_name, interval, aggregation) to batch API calls
    call_groups = defaultdict(list)
    for spec in metric_specs:
        call_groups[(spec.metric_name, spec.interval, spec.aggregation)].append(spec)

    all_rows = []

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

    return all_rows


def _extract_data_points(response, aggregation: str) -> list:
    """Pull (timestamp, value) pairs from an Azure Monitor response.

    Reads the field matching the aggregation type (e.g. dp.average, dp.maximum, dp.total).
    When Azure returns a time bucket with no value (None) — which happens for idle resources
    like load balancers with no traffic — the value is treated as 0.0 so the row is still
    captured. If Azure returns an empty timeseries (no data array at all), no rows are emitted.
    """
    attr = aggregation.lower()
    data = []
    for metric in response.value:
        for timeseries in metric.timeseries:
            for dp in timeseries.data:
                value = getattr(dp, attr, None)
                if value is None:
                    value = 0.0  # Azure emits the bucket but no value → treat as zero
                data.append((dp.time_stamp, value))
    return data
