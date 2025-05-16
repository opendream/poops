from dagster import ConfigurableResource, EnvVar


class OutputDataLocationResource(ConfigurableResource):
    """
    Configurable resource for output directory location, used by custom batch IOManager.
    Reads from the SAMPLING_OUTPUT_DIR environment variable, or defaults to './processed_samples'.
    """

    output_dir: str = EnvVar("SAMPLING_OUTPUT_DIR").get_value(
        default="./processed_samples"
    )
