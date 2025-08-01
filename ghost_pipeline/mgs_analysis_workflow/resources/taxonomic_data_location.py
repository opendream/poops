import os

from dagster import ConfigurableResource, EnvVar


class TaxonomicDataLocationResource(ConfigurableResource):
    """Resource that provides the directory path for taxonomic data from environment variables"""

    path_env_var: str = "SAMPLING_MONITORING_DIR"
    default_path: str = "./sampling_data"

    def get_directory_path(self):
        # Use EnvVar to get the environment variable value if set, else use default
        env_path = EnvVar(self.path_env_var).get_value(default=self.default_path)
        if not os.path.exists(env_path):
            os.makedirs(env_path, exist_ok=True)
        return env_path
