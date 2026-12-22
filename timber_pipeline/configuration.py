import snowflake.connector

from .connectors import connect_to_snowflake


DATE_FORMAT_MAPPING = {
    "YYYY-MM-DD": "%Y-%m-%d",
    "YYYY-MM-DD HH24:MI:SS": "%Y-%m-%d %H:%M:%S",
}


def convert_date_format(snowflake_format):
    if snowflake_format not in DATE_FORMAT_MAPPING:
        raise ValueError(
            f"Unsupported Snowflake date format: {snowflake_format}"
        )

    return DATE_FORMAT_MAPPING[snowflake_format]


def get_load_type(config):
    return str(config.get("LOAD_TYPE") or "APPEND").strip().upper()


def get_incremental_column(config):
    incremental_column = config.get("INCREMENTAL_COLUMN")
    if incremental_column:
        return str(incremental_column).strip()
    return config.get("DATE_COLUMN")


def get_pipeline_config(connection=None, include_inactive=False):
    own_connection = connection is None
    active_filter = "" if include_inactive else "WHERE IS_ACTIVE = TRUE"
    query = f"""
        SELECT
            SOURCE_SYSTEM,
            SOURCE_TABLE,
            SOURCE_FILE,
            LANDING_PATH,
            TARGET_SCHEMA,
            TARGET_TABLE,
            IS_ACTIVE,
            LOAD_TYPE,
            INCREMENTAL_COLUMN,
            INCREMENTAL_FORMAT,
            PRIMARY_KEY_COLUMNS,
            LAST_FULL_LOAD_ROW_COUNT,
            FULL_LOAD_MAX_DROP_PERCENT,
            DATE_COLUMN,
            DATE_FORMAT,
            ADDITIONAL_CONFIG
        FROM WOODWORKS_DB.CONTROL.PIPELINE_CONFIG
        {active_filter}
        ORDER BY CONFIG_ID;
    """

    try:
        if own_connection:
            connection = connect_to_snowflake()

        cursor = connection.cursor(snowflake.connector.DictCursor)
        try:
            cursor.execute(query)
            configurations = cursor.fetchall()
        finally:
            cursor.close()

        if not configurations:
            scope = "pipeline configurations" if include_inactive else (
                "active pipeline configurations"
            )
            raise ValueError(
                f"No {scope} found in "
                "WOODWORKS_DB.CONTROL.PIPELINE_CONFIG."
            )

        for config in configurations:
            load_type = get_load_type(config)
            if load_type not in ("FULL", "INCREMENTAL", "APPEND"):
                raise ValueError(
                    f"{config['SOURCE_TABLE']}: unsupported LOAD_TYPE "
                    f"{load_type!r}."
                )
            if (
                load_type == "INCREMENTAL"
                and not get_incremental_column(config)
            ):
                raise ValueError(
                    f"{config['SOURCE_TABLE']}: INCREMENTAL_COLUMN "
                    "must be configured for INCREMENTAL loads."
                )
            if load_type == "INCREMENTAL":
                convert_date_format(
                    config.get("INCREMENTAL_FORMAT")
                    or config["DATE_FORMAT"]
                )

        print(
            f"Loaded {len(configurations)} pipeline "
            "configurations from Snowflake."
        )
        return configurations
    except Exception as error:
        raise RuntimeError(
            f"Failed to fetch pipeline configuration: {error}"
        ) from error
    finally:
        if own_connection and connection is not None:
            connection.close()
