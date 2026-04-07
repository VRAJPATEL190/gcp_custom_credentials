from bronze.services.azure.acr import ACR_SERVICE  # noqa: F401
from bronze.services.azure.aks import AKS_SERVICE  # noqa: F401
from bronze.services.azure.vpn_gateway import VPN_GATEWAY_SERVICE  # noqa: F401
from bronze.services.azure.redis import REDIS_SERVICE  # noqa: F401
from bronze.services.azure.service_bus import SERVICE_BUS_SERVICE  # noqa: F401
from bronze.services.azure.sql_db import SQL_DB_SERVICE  # noqa: F401
from bronze.services.azure.load_balancer import LB_SERVICE  # noqa: F401
from bronze.services.azure.postgresql import POSTGRESQL_FLEXIBLE_SERVICE, POSTGRESQL_SINGLE_SERVICE  # noqa: F401
from bronze.services.azure.powerbi_dedicated import POWERBI_DEDICATED_SERVICE  # noqa: F401
from bronze.services.azure.vm import VM_SERVICE  # noqa: F401
from bronze.services.azure.ai_search import AI_SEARCH_SERVICE  # noqa: F401
from bronze.services.azure.azure_monitor import AZURE_MONITOR_SERVICE  # noqa: F401
from bronze.services.azure.app_gateway import APP_GATEWAY_SERVICE  # noqa: F401
from bronze.services.registry import register

register(VM_SERVICE)
register(ACR_SERVICE)
register(AKS_SERVICE)
register(SQL_DB_SERVICE)
register(LB_SERVICE)
register(POSTGRESQL_FLEXIBLE_SERVICE)
register(POSTGRESQL_SINGLE_SERVICE)
register(POWERBI_DEDICATED_SERVICE)
register(VPN_GATEWAY_SERVICE)
register(REDIS_SERVICE)
register(AI_SEARCH_SERVICE)
register(AZURE_MONITOR_SERVICE)
register(SERVICE_BUS_SERVICE)
register(APP_GATEWAY_SERVICE)
