from dagster import ConfigurableResource, EnvVar


class ReportConfigResource(ConfigurableResource):
    """
    Configurable resource for report generation settings.
    Allows customization of fonts and font size used in PDF report generation.
    """

    main_font: str = EnvVar("REPORT_MAIN_FONT").get_value(
        default="Helvetica"
    )
    
    mono_font: str = EnvVar("REPORT_MONO_FONT").get_value(
        default="Menlo"
    )
    
    font_size: int = int(EnvVar("REPORT_FONT_SIZE").get_value(
        default="11"
    ))