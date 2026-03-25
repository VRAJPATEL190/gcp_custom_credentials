"""Azure VPN Gateway service definition — pure config, no logic.

Fetches VPN Gateways (gateway_type == 'Vpn') across all resource groups
and their Azure Monitor metrics.

Uses a wrapper client since the SDK only exposes per-resource-group listing
(virtual_network_gateways.list(rg_name)) with no subscription-wide list_all().
The wrapper iterates resource groups internally and exposes a single no-arg
list_all() that the AzureServiceRunner expects.
"""

import logging

from azure.mgmt.network import NetworkManagementClient
from azure.mgmt.resource import ResourceManagementClient

from bronze.config.table_config import TableConfig
from bronze.services.base import MetricDefinition, MetricSpec, ResourceFetcher, ServiceDefinition

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Wrapper client — enumerates resource groups, then VPN gateways per group
# ---------------------------------------------------------------------------


class _VPNGatewayLister:
    """Proxy that exposes a no-arg list_all() over all resource groups.

    Only returns gateways where gateway_type == 'Vpn', excluding
    ExpressRoute gateways that share the same resource type.
    """

    def __init__(self, network_client: NetworkManagementClient, resource_client: ResourceManagementClient):
        self._network_client = network_client
        self._resource_client = resource_client

    def list_all(self):
        all_gateways = []
        for rg in self._resource_client.resource_groups.list():
            try:
                gateways = list(self._network_client.virtual_network_gateways.list(rg.name))
                vpn_gateways = [g for g in gateways if getattr(g, "gateway_type", None) == "Vpn"]
                all_gateways.extend(vpn_gateways)
                if vpn_gateways:
                    logger.info(
                        "Found %d VPN gateway(s) in resource group %s",
                        len(vpn_gateways),
                        rg.name,
                    )
            except Exception as e:
                logger.warning(
                    f"Failed to list VPN gateways in resource group {rg.name}: {e}",
                    exc_info=True,
                )
        return all_gateways


class VPNGatewayClient:
    """Wraps NetworkManagementClient to expose a flat virtual_network_gateways.list_all() interface.

    The AzureServiceRunner instantiates this as sdk_client_class(credential, sub_id)
    and then calls _resolve_method(client, "virtual_network_gateways.list_all")().
    """

    def __init__(self, credential, subscription_id: str):
        network_client = NetworkManagementClient(credential, subscription_id)
        resource_client = ResourceManagementClient(credential, subscription_id)
        self.virtual_network_gateways = _VPNGatewayLister(network_client, resource_client)


# ---------------------------------------------------------------------------
# Table configs
# ---------------------------------------------------------------------------

VPN_GATEWAY_RESOURCES_TABLE = TableConfig(
    table_name="bronze_azure_vpn_gateway",
    s3_path_suffix="azure/vpn_gateway",
    key_columns=("client_id", "account_id", "resource_id"),
    partition_columns=("client_id", "account_id", "year_month"),
    # Schema intentionally matches the existing table created by the monolith.
    # Do NOT add new columns here without first running an ALTER TABLE ADD COLUMN
    # on the live Iceberg table — the MERGE INTO update_set references target.<col>
    # and Spark will throw UNRESOLVED_COLUMN if the column is absent in the target.
    column_schema={
        "resource_id": "string",
        "resource_name": "string",
        "resource_group": "string",
        "region": "string",
        "sku_name": "string",
        "product_name": "string",
        "service_name": "string",
        "client_id": "string",
        "account_id": "string",
        "cloud_name": "string",
        "year_month": "string",
        "ingestion_timestamp": "string",
        "job_runtime_utc": "timestamp",
    },
)

VPN_GATEWAY_METRICS_TABLE = TableConfig(
    # Shared metrics table.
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

VPN_GATEWAY_FIELD_MAPPING = {
    "id": "resource_id",
    "name": "resource_name",
    "location": "region",
    "sku.name": "sku_name",
    # Additional fields below exist on the SDK object but are NOT in the existing
    # Iceberg table. To capture them, run ALTER TABLE ADD COLUMN on the live table
    # first, then uncomment the corresponding lines here and add them to column_schema.
    # "sku.tier": "sku_tier",
    # "sku.capacity": "sku_capacity",
    # "gateway_type": "gateway_type",
    # "vpn_type": "vpn_type",
    # "vpn_gateway_generation": "vpn_gateway_generation",
    # "active_active": "active_active",
    # "enable_bgp": "enable_bgp",
    # "provisioning_state": "provisioning_state",
    # "tags": "tags",
}


# ---------------------------------------------------------------------------
# Enrichment filter
# ---------------------------------------------------------------------------


def _enrich_vpn_gateway(record: dict) -> bool:
    """Inject product_name on the record. Never filters; always returns True."""
    record["product_name"] = "Azure VPN Gateway"
    return True


# ---------------------------------------------------------------------------
# Service definition
# ---------------------------------------------------------------------------

VPN_GATEWAY_SERVICE = ServiceDefinition(
    name="VPN_GATEWAY",
    namespace="Microsoft.Network/virtualNetworkGateways",
    resource_fetchers=[
        ResourceFetcher(
            sdk_client_class=VPNGatewayClient,
            list_method="virtual_network_gateways.list_all",
            field_mapping=VPN_GATEWAY_FIELD_MAPPING,
            table_config=VPN_GATEWAY_RESOURCES_TABLE,
            filter_fn=_enrich_vpn_gateway,
        ),
    ],
    metrics=MetricDefinition(
        metric_specs=[
            # Tunnel throughput — core cost/usage signals
            MetricSpec("TunnelIngressBytes", unit="Bytes", aggregation="Total", interval="P1D"),
            MetricSpec("TunnelEgressBytes", unit="Bytes", aggregation="Total", interval="P1D"),
            MetricSpec("AverageBandwidth", unit="BytesPerSecond", aggregation="Average", interval="PT5M"),
            # Packet counts
            MetricSpec("TunnelIngressPackets", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("TunnelEgressPackets", unit="Count", aggregation="Total", interval="P1D"),
            # Flow and connection counts
            MetricSpec("TunnelTotalFlowCount", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("P2SConnectionCount", unit="Count", aggregation="Average", interval="PT5M"),
            # BGP health
            MetricSpec("BgpRoutesLearned", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("BgpRoutesAdvertised", unit="Count", aggregation="Total", interval="P1D"),
            MetricSpec("BgpPeerStatus", unit="Count", aggregation="Average", interval="PT5M"),
            # Packet drops (reliability / troubleshooting)
            # MetricSpec("TunnelEgressPacketDropCount", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("TunnelIngressPacketDropTSMismatch", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("TunnelEgressPacketDropTSMismatch", unit="Count", aggregation="Total", interval="P1D"),
            # NAT (only relevant when NAT rules are configured)
            # MetricSpec("TunnelNatedPackets", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("TunnelNatedBytes", unit="Bytes", aggregation="Total", interval="P1D"),
            # MetricSpec("TunnelReverseNatedPackets", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("TunnelReverseNatedBytes", unit="Bytes", aggregation="Total", interval="P1D"),
            # MetricSpec("TunnelNatFlowCount", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("TunnelNatAllocations", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("TunnelNatPacketDrop", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("TunnelPeakPackets", unit="Count", aggregation="Maximum", interval="P1D"),
            # IKE SA counts
            # MetricSpec("MmsaCount", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("QmsaCount", unit="Count", aggregation="Total", interval="P1D"),
            # Address / route counts
            # MetricSpec("VnetAddressPrefixCount", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("UserVpnRouteCount", unit="Count", aggregation="Total", interval="P1D"),
            # Flow direction (overlap with TunnelTotalFlowCount split by direction)
            # MetricSpec("InBoundFlowsCount", unit="Count", aggregation="Total", interval="P1D"),
            # MetricSpec("OutBoundFlowsCount", unit="Count", aggregation="Total", interval="P1D"),
        ],
        resource_id_field="resource_id",
        table_config=VPN_GATEWAY_METRICS_TABLE,
    ),
)
