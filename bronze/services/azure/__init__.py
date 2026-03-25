from bronze.services.azure.vm import VM_SERVICE  # noqa: F401
from bronze.services.azure.acr import ACR_SERVICE  # noqa: F401
from bronze.services.azure.sql_db import SQL_DB_SERVICE  # noqa: F401
from bronze.services.azure.redis import REDIS_SERVICE  # noqa: F401
from bronze.services.registry import register
from bronze.services.azure.data_factory import DATA_FACTORY_SERVICE  # noqa: F401

register(VM_SERVICE)
register(ACR_SERVICE)
register(SQL_DB_SERVICE)
register(REDIS_SERVICE)
register(DATA_FACTORY_SERVICE)