from bronze.services.azure.vm import VM_SERVICE  # noqa: F401
from bronze.services.azure.acr import ACR_SERVICE  # noqa: F401
from bronze.services.azure.sql_db import SQL_DB_SERVICE  # noqa: F401
from bronze.services.azure.load_balancer import LB_SERVICE  # noqa: F401
from bronze.services.azure.postgresql import POSTGRESQL_FLEXIBLE_SERVICE, POSTGRESQL_SINGLE_SERVICE  # noqa: F401
from bronze.services.azure.signalr import SIGNALR_SERVICE  # noqa: F401
from bronze.services.registry import register

register(VM_SERVICE)
register(ACR_SERVICE)
register(SQL_DB_SERVICE)
register(LB_SERVICE)
register(POSTGRESQL_FLEXIBLE_SERVICE)
register(POSTGRESQL_SINGLE_SERVICE)
register(SIGNALR_SERVICE)
