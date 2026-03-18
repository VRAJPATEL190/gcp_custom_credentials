from bronze.services.azure.redis import REDIS_SERVICE  # noqa: F401
from bronze.services.azure.vm import VM_SERVICE  # noqa: F401
from bronze.services.registry import register

register(VM_SERVICE)
register(REDIS_SERVICE)
