
# ============================================================
# TIMBER - Azure Source to Landing Generator
#
# Pipeline:
# Azure source -> Download -> Validate -> Split -> Upload -> Snowpipe
#
# Configuration:
# Snowflake CONTROL.PIPELINE_CONFIG
#
# Modes:
# INITIAL -> Full historical data, daily files
# DAILY   -> Reprocess last N calendar days
# ============================================================

import os
import shutil
import time
from pathlib import Path
from datetime import date, timedelta, datetime, timezone

import pandas as pd
import snowflake.connector

from dotenv import load_dotenv

from timber_pipeline.configuration import (
    convert_date_format,
    get_incremental_column,
    get_load_type,
    get_pipeline_config,
)
from timber_pipeline.connectors import (
    ARCHIVE_CONTAINER,
    LANDING_CONTAINER,
    connect_to_snowflake,
    create_blob_service_client,
)
from timber_pipeline.preflight import validate_ingestion_prerequisites
from timber_pipeline.source_files import (
    download_sources_from_azure,
)
from timber_pipeline.validators import SOURCE_DIR, validate_source_files

load_dotenv()

# ============================================================
# 1. GENERAL CONFIGURATION
# ============================================================

OUTPUT_DIR = Path("data/landing")

MODE = os.getenv("TIMBER_RUN_MODE", "DAILY").strip().upper()

REPROCESS_DAYS = 7
SNOWPIPE_WAIT_SECONDS = 1800
SNOWPIPE_POLL_SECONDS = 30

DOWNLOAD_FROM_AZURE = True
UPLOAD_TO_AZURE = True


# ============================================================
# 2. RUN CONFIGURATION
# ============================================================

if MODE not in ("INITIAL", "DAILY"):
    raise ValueError("MODE must be 'INITIAL' or 'DAILY'.")

if REPROCESS_DAYS < 1:
    raise ValueError("REPROCESS_DAYS must be at least 1.")

today = date.today()
run_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")

if MODE == "INITIAL":
    date_from = None
    date_to = None
else:
    date_from = today - timedelta(days=REPROCESS_DAYS - 1)
    date_to = today

RUN_OUTPUT_DIR = OUTPUT_DIR / f"{MODE}_{run_id}"


# ============================================================
# 3. LOAD, PARSE AND VALIDATE DATA
# ============================================================

def load_source_data(configurations):

    loaded_data = {}

    for config in configurations:

        file_name = config["SOURCE_FILE"]
        date_column = config["DATE_COLUMN"]
        load_type = get_load_type(config)
        incremental_column = get_incremental_column(config)

        date_format = convert_date_format(
            config["DATE_FORMAT"]
        )
        incremental_format = None
        if load_type == "INCREMENTAL":
            incremental_format = convert_date_format(
                config.get("INCREMENTAL_FORMAT")
                or config["DATE_FORMAT"]
            )
            if (
                incremental_column == date_column
                and incremental_format != date_format
            ):
                raise ValueError(
                    f"{file_name}: DATE_COLUMN and INCREMENTAL_COLUMN "
                    "are the same but their configured formats differ."
                )

        source_path = SOURCE_DIR / file_name

        data = pd.read_csv(
            source_path,
            dtype=str,
            keep_default_na=False,
        )

        data[date_column] = pd.to_datetime(
            data[date_column].replace("", pd.NA),
            format=date_format,
            errors="coerce",
        )

        date_columns = [date_column]
        if load_type == "INCREMENTAL":
            if not incremental_column:
                raise ValueError(
                    f"{file_name}: INCREMENTAL_COLUMN must be configured."
                )
            if incremental_column not in data.columns:
                raise ValueError(
                    f"{file_name}: missing incremental column "
                    f"{incremental_column}."
                )
            if incremental_column != date_column:
                data[incremental_column] = pd.to_datetime(
                    data[incremental_column].replace("", pd.NA),
                    format=incremental_format,
                    errors="coerce",
                )
                date_columns.append(incremental_column)

        invalid_dates = sum(
            data[column].isna().sum()
            for column in date_columns
        )

        if invalid_dates > 0:

            raise ValueError(
                f"{file_name}: found {invalid_dates} invalid date values "
                f"in {', '.join(date_columns)}. Export aborted."
            )

        loaded_data[file_name] = data

        print(
            f"Loaded: {file_name} | "
            f"Rows: {len(data):,} | "
            f"Invalid dates: {invalid_dates}"
        )

    return loaded_data


# ============================================================
# 4. GENERATE DAILY CSV FILES
# ============================================================

def generate_daily_files(
    loaded_data,
    configurations,
    mode=MODE,
    date_from_value=date_from,
    date_to_value=date_to,
    run_output_dir=RUN_OUTPUT_DIR,
    current_run_id=run_id,
):

    print("\n" + "=" * 60)
    print("GENERATING DAILY FILES")
    print("=" * 60)

    export_summary = {}

    # Index configurations by source file name.
    config_by_file = {
        config["SOURCE_FILE"]: config
        for config in configurations
    }

    for file_name, data in loaded_data.items():

        config = config_by_file[file_name]

        date_column = config["DATE_COLUMN"]
        load_type = get_load_type(config)
        metadata_columns = {
            "PIPELINE_EXTRACTED_AT",
            "PIPELINE_RUN_ID",
        }
        conflicting_columns = metadata_columns.intersection(data.columns)
        if conflicting_columns:
            raise ValueError(
                f"{file_name}: source uses reserved pipeline metadata "
                f"columns: {', '.join(sorted(conflicting_columns))}."
            )
        data = data.copy()
        data["PIPELINE_EXTRACTED_AT"] = datetime.now(timezone.utc).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        data["PIPELINE_RUN_ID"] = current_run_id

        date_format = convert_date_format(
            config["DATE_FORMAT"]
        )

        # Remove trailing slash from landing path.
        landing_folder = config["LANDING_PATH"].strip("/")

        # FULL bypasses the rolling window even during a DAILY run.
        if mode == "DAILY" and load_type != "FULL":
            filter_column = (
                get_incremental_column(config)
                if load_type == "INCREMENTAL"
                else date_column
            )
            if filter_column not in data.columns:
                raise ValueError(
                    f"{file_name}: missing configured filter column "
                    f"{filter_column}."
                )

            data = data.loc[
                (data[filter_column].dt.date >= date_from_value)
                & (data[filter_column].dt.date <= date_to_value)
            ].copy()

        file_output_dir = (
            run_output_dir / landing_folder
        )

        file_output_dir.mkdir(
            parents=True,
            exist_ok=True
        )

        rows_exported = 0
        files_exported = 0

        date_groups = data.groupby(
            data[date_column].dt.strftime("%Y-%m-%d"),
            sort=True,
        )

        for date_value, daily_data in date_groups:

            if mode == "INITIAL":

                output_file_name = (
                    f"{landing_folder}_{date_value}"
                    f"_i{current_run_id}.csv"
                )

            else:

                output_file_name = (
                    f"{landing_folder}_{date_value}"
                    f"_r{current_run_id}.csv"
                )

            output_path = (
                file_output_dir / output_file_name
            )

            daily_data.to_csv(
                output_path,
                index=False,
                date_format=date_format,
                encoding="utf-8",
            )

            rows_exported += len(daily_data)
            files_exported += 1

        if rows_exported != len(data):

            raise ValueError(
                f"Row count mismatch in {file_name}: "
                f"source={len(data)}, "
                f"exported={rows_exported}"
            )

        export_summary[file_name] = {
            "landing_folder": landing_folder,
            "rows": rows_exported,
            "files": files_exported,
        }

        print(
            f"Generated: {landing_folder} | "
            f"Rows: {rows_exported:,} | "
            f"Files: {files_exported}"
        )

    return export_summary


def validate_full_load_row_counts(configurations, loaded_data, mode=MODE):
    for config in configurations:
        if mode != "INITIAL" and get_load_type(config) != "FULL":
            continue

        file_name = config["SOURCE_FILE"]
        row_count = len(loaded_data[file_name])
        previous_count = config.get("LAST_FULL_LOAD_ROW_COUNT")
        max_drop_percent = config.get("FULL_LOAD_MAX_DROP_PERCENT", 50)

        if row_count == 0:
            raise ValueError(f"{file_name}: refusing an empty FULL load.")

        if max_drop_percent is None:
            max_drop_percent = 50
        max_drop_percent = float(max_drop_percent)
        if not 0 <= max_drop_percent <= 100:
            raise ValueError(
                f"{file_name}: FULL_LOAD_MAX_DROP_PERCENT must be "
                "between 0 and 100."
            )

        if previous_count is None:
            continue

        minimum_allowed = int(
            float(previous_count) * (1 - max_drop_percent / 100)
        )
        if row_count < minimum_allowed:
            raise ValueError(
                f"{file_name}: refusing a suspicious FULL load with "
                f"{row_count:,} rows; the previous successful full load "
                f"had {int(previous_count):,} rows and the configured "
                f"maximum drop is {max_drop_percent:g}% "
                f"(minimum allowed: {minimum_allowed:,})."
            )


def record_successful_full_load_counts(
    connection,
    configurations,
    loaded_data,
    mode=MODE,
):
    cursor = connection.cursor()
    try:
        for config in configurations:
            if mode != "INITIAL" and get_load_type(config) != "FULL":
                continue
            cursor.execute(
                """
                UPDATE WOODWORKS_DB.CONTROL.PIPELINE_CONFIG
                SET
                    LAST_FULL_LOAD_ROW_COUNT = %s,
                    UPDATED_AT = CURRENT_TIMESTAMP()
                WHERE SOURCE_SYSTEM = %s
                  AND SOURCE_TABLE = %s
                """,
                (
                    len(loaded_data[config["SOURCE_FILE"]]),
                    config["SOURCE_SYSTEM"],
                    config["SOURCE_TABLE"],
                ),
            )
        connection.commit()
    finally:
        cursor.close()


# ============================================================
# 5. UPLOAD DAILY FILES TO AZURE LANDING
# ============================================================

def upload_to_azure(
    configurations,
    blob_service_client,
    run_output_dir=RUN_OUTPUT_DIR,
):

    print("\n" + "=" * 60)
    print("UPLOADING FILES TO AZURE LANDING")
    print("=" * 60)

    landing_container = (
        blob_service_client.get_container_client(
            LANDING_CONTAINER
        )
    )

    uploaded_files = []

    for config in configurations:

        landing_folder = config["LANDING_PATH"].strip("/")

        local_folder = (
            run_output_dir / landing_folder
        )

        for local_file in local_folder.glob("*.csv"):

            # Azure path MUST match the Snowpipe folder.
            # The local run directory is intentionally omitted.
            blob_name = (
                f"{landing_folder}/{local_file.name}"
            )

            blob_client = (
                landing_container.get_blob_client(
                    blob_name
                )
            )

            with open(local_file, "rb") as data:

                blob_client.upload_blob(
                    data,
                    overwrite=False
                )

            uploaded_files.append({
                "target_table": config["TARGET_TABLE"],
                "landing_folder": landing_folder,
                "blob_name": blob_name,
                "local_path": local_file,
            })

            print(
                f"Uploaded: {blob_name}"
            )

    print(
        f"\nUpload completed. "
        f"Files uploaded: {len(uploaded_files)}"
    )

    return uploaded_files


def start_pipeline_audit(connection):
    cursor = connection.cursor()

    try:
        cursor.execute(
            """
            INSERT INTO WOODWORKS_DB.CONTROL.PIPELINE_RUN_LOG (
                RUN_ID,
                PIPELINE_NAME,
                PROCEDURE_NAME,
                STARTED_AT,
                STATUS,
                ROWS_READ,
                ROWS_INSERTED,
                ROWS_REJECTED,
                ROWS_PROCESSED
            )
            VALUES (%s, 'PYTHON_SOURCE_TO_LANDING', 'main',
                    %s, 'RUNNING', 0, 0, 0, 0)
            """,
            (run_id, datetime.now()),
        )
        connection.commit()
    finally:
        cursor.close()


def finish_pipeline_audit(
    connection,
    status,
    rows_read,
    rows_inserted,
    error_message=None,
):
    cursor = connection.cursor()

    try:
        cursor.execute(
            """
            UPDATE WOODWORKS_DB.CONTROL.PIPELINE_RUN_LOG
            SET
                COMPLETED_AT = CURRENT_TIMESTAMP(),
                STATUS = %s,
                ROWS_READ = %s,
                ROWS_INSERTED = %s,
                ROWS_REJECTED = 0,
                ROWS_PROCESSED = %s,
                ERROR_MESSAGE = %s
            WHERE RUN_ID = %s
            """,
            (
                status,
                rows_read,
                rows_inserted,
                rows_inserted,
                error_message[:4000] if error_message else None,
                run_id,
            ),
        )
        connection.commit()
    finally:
        cursor.close()


def wait_for_snowpipe_loads(
    uploaded_files,
    connection=None,
    wait_seconds=SNOWPIPE_WAIT_SECONDS,
    poll_seconds=SNOWPIPE_POLL_SECONDS,
):
    statuses = {
        item["blob_name"]: "PENDING"
        for item in uploaded_files
    }

    if not uploaded_files:
        return statuses

    own_connection = connection is None
    deadline = time.monotonic() + wait_seconds

    while True:
        if own_connection:
            connection = connect_to_snowflake()

        try:
            cursor = connection.cursor(
                snowflake.connector.DictCursor
            )

            try:
                cursor.execute(
                    "CALL WOODWORKS_DB.CONTROL."
                    "SP_SYNC_SNOWPIPE_FILE_AUDIT()"
                )
                cursor.fetchone()
                cursor.execute(
                    """
                    SELECT SOURCE_NAME, FILE_NAME, STATUS
                    FROM WOODWORKS_DB.CONTROL.PIPELINE_FILE_AUDIT
                    WHERE PIPELINE_NAME = 'SNOWPIPE_LOAD'
                      AND END_TIME >= DATEADD(
                          'DAY', -14, CURRENT_TIMESTAMP()
                      )
                    ORDER BY END_TIME DESC;
                    """
                )
                audit_rows = cursor.fetchall()
            finally:
                cursor.close()
        finally:
            if own_connection:
                connection.close()

        for item in uploaded_files:
            expected_path = item["blob_name"].strip("/").casefold()

            for audit_row in audit_rows:
                source_name = audit_row["SOURCE_NAME"].casefold()
                file_name = (
                    audit_row["FILE_NAME"]
                    .replace("\\", "/")
                    .strip("/")
                    .casefold()
                )

                if (
                    source_name == item["target_table"].casefold()
                    and file_name.endswith(expected_path)
                ):
                    statuses[item["blob_name"]] = audit_row["STATUS"]
                    break

        if all(status != "PENDING" for status in statuses.values()):
            return statuses

        if time.monotonic() >= deadline:
            return statuses

        time.sleep(poll_seconds)


def archive_successful_uploads(
    uploaded_files,
    statuses,
    blob_service_client,
):
    landing_container = blob_service_client.get_container_client(
        LANDING_CONTAINER
    )
    archive_container = blob_service_client.get_container_client(
        ARCHIVE_CONTAINER
    )
    local_archive_root = (
        Path("data/archive") / f"{MODE}_{run_id}"
    )
    archived_files = 0

    for item in uploaded_files:
        if statuses[item["blob_name"]] != "SUCCESS":
            continue

        local_path = Path(item["local_path"])
        local_archive_path = (
            local_archive_root
            / item["landing_folder"]
            / local_path.name
        )
        local_archive_path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )
        shutil.copy2(local_path, local_archive_path)

        archive_blob = archive_container.get_blob_client(
            item["blob_name"]
        )
        with open(local_path, "rb") as data:
            archive_blob.upload_blob(data, overwrite=True)

        landing_container.get_blob_client(
            item["blob_name"]
        ).delete_blob()
        archived_files += 1

    return archived_files


# ============================================================
# 6. MAIN PIPELINE
# ============================================================

def main():
    connection = connect_to_snowflake()
    audit_started = False
    rows_read = 0
    rows_inserted = 0
    archived_files = 0

    print("=" * 60)
    print("TIMBER SOURCE TO LANDING PIPELINE")
    print("=" * 60)

    print(f"Mode:       {MODE}")
    print(f"Run ID:     {run_id}")
    print(f"Output:     {RUN_OUTPUT_DIR.resolve()}")

    if MODE == "DAILY":

        print(
            f"Date range: {date_from} -> {date_to}"
        )

    try:
        # Check prerequisites before starting work or uploading any files.
        configurations = get_pipeline_config(connection)
        validate_ingestion_prerequisites(
            connection,
            configurations,
        )
        start_pipeline_audit(connection)
        audit_started = True

        blob_service_client = create_blob_service_client()

        print(
            f"\nActive source files: {len(configurations)}"
        )

        # Step 2: Download.
        if DOWNLOAD_FROM_AZURE:
            download_sources_from_azure(
                configurations,
                blob_service_client,
            )

        # Step 3: Validate.
        validate_source_files(configurations)

        # Step 4: Load data.
        loaded_data = load_source_data(configurations)
        validate_full_load_row_counts(configurations, loaded_data, MODE)
        rows_read = sum(len(data) for data in loaded_data.values())

        # Step 5: Generate daily CSV files.
        export_summary = generate_daily_files(
            loaded_data,
            configurations,
        )
        rows_inserted = sum(
            item["rows"]
            for item in export_summary.values()
        )

        # Step 6: Upload, confirm Snowpipe loads, then archive.
        uploaded_file_records = []

        if UPLOAD_TO_AZURE:
            uploaded_file_records = upload_to_azure(
                configurations,
                blob_service_client,
            )

        if uploaded_file_records:
            statuses = wait_for_snowpipe_loads(
                uploaded_file_records,
                connection,
            )
            archived_files = archive_successful_uploads(
                uploaded_file_records,
                statuses,
                blob_service_client,
            )
            failed_files = [
                file_name
                for file_name, status in statuses.items()
                if status == "FAILED"
            ]
            pending_files = [
                file_name
                for file_name, status in statuses.items()
                if status == "PENDING"
            ]

            if failed_files:
                raise RuntimeError(
                    "Snowpipe failed for files left in landing: "
                    + ", ".join(failed_files)
                )

            if pending_files:
                raise TimeoutError(
                    "Timed out waiting for Snowpipe files left in landing: "
                    + ", ".join(pending_files)
                )

            record_successful_full_load_counts(
                connection,
                configurations,
                loaded_data,
                MODE,
            )

        finish_pipeline_audit(
            connection,
            "SUCCESS",
            rows_read,
            rows_inserted,
        )
        audit_started = False

    except Exception as error:
        if audit_started:
            finish_pipeline_audit(
                connection,
                "FAILED",
                rows_read,
                rows_inserted,
                str(error),
            )
        raise
    finally:
        connection.close()

    total_files = sum(
        item["files"]
        for item in export_summary.values()
    )

    print("\n" + "=" * 60)
    print("PIPELINE COMPLETED")
    print("=" * 60)

    print(f"Mode:             {MODE}")
    print(f"Run ID:           {run_id}")
    print(f"Rows read:        {rows_read:,}")
    print(f"Rows prepared:    {rows_inserted:,}")
    print(f"Files generated:  {total_files:,}")
    print(f"Files uploaded:   {len(uploaded_file_records)}")
    print(f"Files archived:   {archived_files}")
    print(f"Local output:     {RUN_OUTPUT_DIR.resolve()}")

    print("\nSummary per source:")

    for file_name, summary in export_summary.items():
        print(
            f"{file_name} -> "
            f"{summary['landing_folder']} | "
            f"{summary['rows']:,} rows | "
            f"{summary['files']} files"
        )

    print("=" * 60)


# ============================================================
# 7. EXECUTE
# ============================================================

if __name__ == "__main__":
    main()