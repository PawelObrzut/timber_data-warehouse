from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

from .connectors import LANDING_CONTAINER


SCHEMA_BOOTSTRAP_PREFIX = "__schema_bootstrap__"
SCHEMA_SAMPLE_NAME = "schema.csv"


def prepare_schema_samples(
    configurations,
    blob_service_client,
    source_dir=Path("data/source"),
):
    landing_container = blob_service_client.get_container_client(
        LANDING_CONTAINER
    )
    uploaded = []

    with TemporaryDirectory(prefix="timber-schema-") as temp_dir:
        temp_path = Path(temp_dir)
        for config in configurations:
            source_path = source_dir / config["SOURCE_FILE"]
            columns = pd.read_csv(source_path, nrows=0).columns
            sample_path = temp_path / SCHEMA_SAMPLE_NAME
            pd.DataFrame(
                [[""] * len(columns)],
                columns=columns,
            ).to_csv(sample_path, index=False, encoding="utf-8")

            target_table = config["TARGET_TABLE"].strip("/")
            blob_name = (
                f"{SCHEMA_BOOTSTRAP_PREFIX}/{target_table}/"
                f"{SCHEMA_SAMPLE_NAME}"
            )
            with open(sample_path, "rb") as sample:
                landing_container.get_blob_client(blob_name).upload_blob(
                    sample,
                    overwrite=True,
                )
            uploaded.append(blob_name)
            print(f"Staged schema sample: {blob_name}")

    return uploaded


def remove_schema_samples(configurations, blob_service_client):
    landing_container = blob_service_client.get_container_client(
        LANDING_CONTAINER
    )
    removed = 0

    for config in configurations:
        target_table = config["TARGET_TABLE"].strip("/")
        blob_name = (
            f"{SCHEMA_BOOTSTRAP_PREFIX}/{target_table}/"
            f"{SCHEMA_SAMPLE_NAME}"
        )
        blob_client = landing_container.get_blob_client(blob_name)
        if blob_client.exists():
            blob_client.delete_blob()
            removed += 1
            print(f"Removed schema sample: {blob_name}")

    return removed
