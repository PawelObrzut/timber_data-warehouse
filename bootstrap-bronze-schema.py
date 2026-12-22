import argparse

from dotenv import load_dotenv

from timber_pipeline.configuration import get_pipeline_config
from timber_pipeline.connectors import (
    create_blob_service_client,
    connect_to_snowflake,
)
from timber_pipeline.schema_bootstrap import (
    prepare_schema_samples,
    remove_schema_samples,
)
from timber_pipeline.source_files import (
    download_sources_from_azure,
)
from timber_pipeline.validators import SOURCE_DIR, validate_source_files


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Stage isolated CSV samples for Bronze INFER_SCHEMA."
        )
    )
    parser.add_argument(
        "action",
        choices=("prepare", "cleanup"),
        help=(
            "'prepare' stages samples; 'cleanup' removes them after "
            "02_bronze-tables.sql has run."
        ),
    )
    args = parser.parse_args()
    load_dotenv()

    connection = connect_to_snowflake()
    try:
        configurations = get_pipeline_config(
            connection,
            include_inactive=True,
        )
    finally:
        connection.close()

    blob_service_client = create_blob_service_client()
    if args.action == "prepare":
        download_sources_from_azure(
            configurations,
            blob_service_client,
            source_dir=SOURCE_DIR,
        )
        validate_source_files(configurations, source_dir=SOURCE_DIR)
        samples = prepare_schema_samples(
            configurations,
            blob_service_client,
            source_dir=SOURCE_DIR,
        )
        print(
            f"Staged {len(samples)} schema samples. "
            "Run 02_bronze-tables.sql next."
        )
    else:
        removed = remove_schema_samples(
            configurations,
            blob_service_client,
        )
        print(f"Removed {removed} schema samples.")


if __name__ == "__main__":
    main()
