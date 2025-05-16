import os

from dagster import ConfigurableResource


class TaxonomicDataLocationResource(ConfigurableResource):
    """Resource that provides the directory path for taxonomic data from environment variables"""

    path_env_var: str = "SAMPLING_MONITORING_DIR"

    def get_directory_path(self):
        path = os.environ.get(self.path_env_var, "./sampling_data")
        if not os.path.exists(path):
            os.makedirs(path, exist_ok=True)
        return path