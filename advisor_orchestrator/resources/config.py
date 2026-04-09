from dagster import ConfigurableResource
from advisor_orchestrator.config.settings import get_settings


class AppConfigResource(ConfigurableResource):
    @property
    def settings(self):
        return get_settings()
