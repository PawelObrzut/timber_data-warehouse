import snowflake.connector


_PIPE_NAME_BY_TARGET_TABLE = {
    "DELIVERY_NOTES": "PIPE_DELIVERY_NOTES",
}


def validate_ingestion_prerequisites(connection, configurations):
    cursor = connection.cursor(snowflake.connector.DictCursor)
    try:
        cursor.execute(
            """
            SELECT TABLE_NAME
            FROM WOODWORKS_DB.INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = 'CONTROL'
              AND TABLE_NAME IN (
                  'PIPELINE_RUN_LOG',
                  'PIPELINE_FILE_AUDIT'
              )
            """
        )
        existing_tables = {
            row["TABLE_NAME"].upper()
            for row in cursor.fetchall()
        }

        cursor.execute(
            """
            SELECT PROCEDURE_NAME
            FROM WOODWORKS_DB.INFORMATION_SCHEMA.PROCEDURES
            WHERE PROCEDURE_SCHEMA = 'CONTROL'
              AND PROCEDURE_NAME = 'SP_SYNC_SNOWPIPE_FILE_AUDIT'
            """
        )
        has_audit_procedure = bool(cursor.fetchall())

        cursor.execute(
            """
            SELECT PIPE_NAME
            FROM WOODWORKS_DB.INFORMATION_SCHEMA.PIPES
            WHERE PIPE_SCHEMA = 'BRONZE'
            """
        )
        existing_pipes = {
            row["PIPE_NAME"].upper()
            for row in cursor.fetchall()
        }
    finally:
        cursor.close()

    errors = []
    missing_tables = {
        "PIPELINE_RUN_LOG",
        "PIPELINE_FILE_AUDIT",
    } - existing_tables
    if "PIPELINE_RUN_LOG" in missing_tables:
        errors.append("PIPELINE_RUN_LOG is missing; run 00_setup.sql.")
    if "PIPELINE_FILE_AUDIT" in missing_tables:
        errors.append(
            "PIPELINE_FILE_AUDIT is missing; run 03_pipeline_run_log.sql."
        )
    if not has_audit_procedure:
        errors.append(
            "SP_SYNC_SNOWPIPE_FILE_AUDIT() is missing; "
            "run 03_pipeline_run_log.sql."
        )

    required_pipes = {
        _PIPE_NAME_BY_TARGET_TABLE.get(
            str(config["TARGET_TABLE"]).strip().upper(),
            str(config["TARGET_TABLE"]).strip().upper(),
        )
        for config in configurations
    }
    missing_pipes = required_pipes - existing_pipes
    if missing_pipes:
        errors.append(
            "Snowpipe(s) missing or not visible to the current role: "
            + ", ".join(sorted(missing_pipes))
            + "; run 04_data-ingress-update.sql and grant the Python "
            "role permission to monitor those pipes."
        )

    if errors:
        raise RuntimeError(
            "Ingestion prerequisites are incomplete; no files were "
            "uploaded:\n- "
            + "\n- ".join(errors)
        )
