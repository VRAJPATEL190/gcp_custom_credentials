from bronze.services.azure.vm import VM_SERVICE  # noqa: F401
from bronze.services.azure.acr import ACR_SERVICE  # noqa: F401
from bronze.services.azure.ai_search import AI_SEARCH_SERVICE  # noqa: F401
from bronze.services.registry import register

register(VM_SERVICE)
register(ACR_SERVICE)
register(AI_SEARCH_SERVICE)
