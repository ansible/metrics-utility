"""Organization UUID lookup shared by the dashboard job collectors."""


def _dab_registry_available(db):
    """Return True if the DAB resource registry table exists (pre-DAB AWX does not have it)."""
    if db is None:
        # No connection to probe; emit the full query so callers/tests can inspect the SQL.
        return True
    with db.cursor() as cursor:
        if getattr(db, 'vendor', None) == 'microsoft':
            cursor.execute("SELECT OBJECT_ID('dab_resource_registry_resource')")
        else:
            cursor.execute("SELECT to_regclass('dab_resource_registry_resource')")
        row = cursor.fetchone()
    return row is not None and row[0] is not None


def organization_registry_sql(db, *, organization_table='main_organization'):
    """Return the UUID expression and LEFT JOINs for the collector's fixed organization table alias."""
    is_mssql = getattr(db, 'vendor', None) == 'microsoft'
    if not _dab_registry_available(db):
        return ('NULL' if is_mssql else 'NULL::text'), ''

    organization_id = f'{organization_table}.id'
    object_id = f'CAST({organization_id} AS NVARCHAR(32))' if is_mssql else f'{organization_id}::text'
    uuid = 'org_resource.ansible_id' if is_mssql else 'org_resource.ansible_id::text'
    joins = f"""
        LEFT JOIN django_content_type AS org_ct ON org_ct.app_label = 'main' AND org_ct.model = 'organization'
        LEFT JOIN dab_resource_registry_resource AS org_resource
            ON org_resource.content_type_id = org_ct.id AND org_resource.object_id = {object_id}"""
    return uuid, joins
