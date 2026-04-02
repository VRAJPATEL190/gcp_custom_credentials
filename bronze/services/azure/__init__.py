from bronze.services.azure.vm import VM_SERVICE  # noqa: F401
from bronze.services.azure.acr import ACR_SERVICE  # noqa: F401
from bronze.services.azure.sql_db import SQL_DB_SERVICE  # noqa: F401
from bronze.services.azure.redis import REDIS_SERVICE  # noqa: F401
from bronze.services.azure.aca import ACA_SERVICE  # noqa: F401
from bronze.services.azure.aci import ACI_SERVICE  # noqa: F401
from bronze.services.azure.app_service import APP_SERVICE  # noqa: F401
from bronze.services.azure.ai_search import AI_SEARCH_SERVICE  # noqa: F401
from bronze.services.azure.azure_monitor import AZURE_MONITOR_SERVICE  # noqa: F401
from bronze.services.registry import register

register(VM_SERVICE)
register(ACR_SERVICE)
register(SQL_DB_SERVICE)
register(REDIS_SERVICE)
register(ACA_SERVICE)
register(ACI_SERVICE)
register(APP_SERVICE)
register(AI_SEARCH_SERVICE)
register(AZURE_MONITOR_SERVICE)
