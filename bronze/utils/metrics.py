import logging
from collections import defaultdict
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)


def fetch_metrics(
    monitor_client,
    resource_id: str,
    metric_specs: list,
    window_days: int,
) -> list:
    """Fetch metrics from Azure Monitor.

    - Average specs: fetched at PT1H granularity, stored as-is.
    - Percentile specs: fetched at PT5M granularity, grouped by hour,
      p-th percentile computed from the 12 sub-hour data points per hour.

    Specs are grouped by metric name. Average and Percentile use separate
    API calls (different intervals), but multiple percentile specs for the
    same metric (e.g. p90 + p95) share one PT5M call.
    """
    end_time = datetime.now(timezone.utc)
    start_time = end_time - timedelta(days=window_days)
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    timespan = f"{start_time.strftime(fmt)}/{end_time.strftime(fmt)}"

    # Group specs by metric name
    specs_by_metric = defaultdict(list)
    for spec in metric_specs:
        specs_by_metric[spec.metric_name].append(spec)

    all_rows = []

    for metric_name, specs in specs_by_metric.items():
        avg_specs = [s for s in specs if s.aggregation == "Average"]
        pct_specs = [s for s in specs if s.aggregation == "Percentile"]

        # Fetch PT1H for average
        if avg_specs:
            try:
                response = monitor_client.metrics.list(
                    resource_uri=resource_id,
                    metricnames=metric_name,
                    timespan=timespan,
                    interval="PT1H",
                    aggregation="Average",
                )
                hourly_data = _extract_data_points(response)
                all_rows.extend(_build_average_rows(metric_name, hourly_data))
            except Exception:
                logger.warning(
                    "Failed to fetch metric '%s' (Average) for resource %s",
                    metric_name, resource_id, exc_info=True,
                )

        # Fetch PT5M for percentile, then group by hour
        if pct_specs:
            try:
                response = monitor_client.metrics.list(
                    resource_uri=resource_id,
                    metricnames=metric_name,
                    timespan=timespan,
                    interval="PT5M",
                    aggregation="Average",
                )
                fine_data = _extract_data_points(response)
                by_hour = _group_by_hour(fine_data)
                expected = window_days * 24
                pts_per_hour = [len(v) for v in by_hour.values()]
                logger.info(
                    "PT5M fetch for '%s': %d data points across %d/%d hours, "
                    "points-per-hour min=%d max=%d",
                    metric_name, len(fine_data), len(by_hour), expected,
                    min(pts_per_hour) if pts_per_hour else 0,
                    max(pts_per_hour) if pts_per_hour else 0,
                )
                for spec in pct_specs:
                    all_rows.extend(
                        _build_hourly_percentile_rows(metric_name, by_hour, spec.percentile)
                    )
            except Exception:
                logger.warning(
                    "Failed to fetch metric '%s' (Percentile) for resource %s",
                    metric_name, resource_id, exc_info=True,
                )

    return all_rows


def _extract_data_points(response) -> list:
    """Pull (timestamp, value) pairs from an Azure Monitor response."""
    data = []
    for metric in response.value:
        for timeseries in metric.timeseries:
            for dp in timeseries.data:
                if dp.average is not None:
                    data.append((dp.time_stamp, dp.average))
    return data


def _build_average_rows(metric_name: str, hourly_data: list) -> list:
    """Return one row per hourly data point."""
    return [
        {
            "metric_name": metric_name,
            "aggregation_type": "Average",
            "timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "metric_value": round(value, 6),
        }
        for ts, value in hourly_data
    ]


def _group_by_hour(fine_data: list) -> dict:
    """Group (timestamp, value) pairs by their hour."""
    by_hour = defaultdict(list)
    for ts, value in fine_data:
        hour_key = ts.replace(minute=0, second=0, microsecond=0)
        by_hour[hour_key].append(value)
    return by_hour


def _build_hourly_percentile_rows(
    metric_name: str, by_hour: dict, percentile: int
) -> list:
    """Compute percentile per hour from pre-grouped PT5M data.

    For each hour, there are up to 12 data points (every 5 minutes).
    The p-th percentile is computed from those values.
    """
    rows = []
    for hour_ts in sorted(by_hour):
        values = sorted(by_hour[hour_ts])
        idx = min(int(len(values) * percentile / 100.0), len(values) - 1)
        rows.append(
            {
                "metric_name": metric_name,
                "aggregation_type": f"p{percentile}",
                "timestamp": hour_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "metric_value": round(values[idx], 6),
            }
        )

    return rows
