import os

import snowflake.connector

from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient


STORAGE_ACCOUNT = "sttimber01"
SOURCE_CONTAINER = "source"
LANDING_CONTAINER = "landing"
ARCHIVE_CONTAINER = "archive"


def connect_to_snowflake():
    config = {
        "account": os.getenv("SNOWFLAKE_ACCOUNT"),
        "user": os.getenv("SNOWFLAKE_USER"),
        "password": os.getenv("SNOWFLAKE_PASSWORD"),
        "warehouse": "WOODWORKS_WH",
        "database": "WOODWORKS_DB",
        "schema": "CONTROL",
    }
    missing_settings = [
        key
        for key in ("account", "user", "password")
        if not config[key]
    ]

    if missing_settings:
        raise ValueError(
            "Missing Snowflake environment variables: "
            + ", ".join(missing_settings)
        )

    return snowflake.connector.connect(**config)


def create_blob_service_client():
    credential = DefaultAzureCredential()
    account_url = (
        f"https://{STORAGE_ACCOUNT}.blob.core.windows.net"
    )
    return BlobServiceClient(
        account_url=account_url,
        credential=credential,
    )
