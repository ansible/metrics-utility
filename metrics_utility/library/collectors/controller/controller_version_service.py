from ..util import DataframeOutput, collector


@collector
def controller_version_service(*, db=None, output=DataframeOutput()):
    """
    Collect distinct controller versions from enabled instances.

    Returns a list of controller versions found in main_instance table
    where enabled = true and version is not null/empty.
    """
    enabled = '1' if getattr(db, 'vendor', None) == 'microsoft' else 'true'
    query = f"""
        SELECT DISTINCT
            version as controller_version
        FROM main_instance
        WHERE enabled = {enabled}
            AND version IS NOT NULL
            AND version != ''
            AND node_type IN ('control', 'hybrid')
        ORDER BY version ASC
    """

    return output.sql(db, query)
