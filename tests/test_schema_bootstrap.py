import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

from timber_pipeline.configuration import get_pipeline_config
from timber_pipeline.schema_bootstrap import (
    prepare_schema_samples,
    remove_schema_samples,
)


class FakeBlob:
    def __init__(self):
        self.content = None
        self.overwrite = False

    def upload_blob(self, data, overwrite=False):
        self.content = data.read()
        self.overwrite = overwrite

    def exists(self):
        return self.content is not None

    def delete_blob(self):
        self.content = None


class FakeContainer:
    def __init__(self):
        self.blobs = {}

    def get_blob_client(self, name):
        return self.blobs.setdefault(name, FakeBlob())


class FakeBlobService:
    def __init__(self):
        self.container = FakeContainer()

    def get_container_client(self, name):
        self.container_name = name
        return self.container


class SchemaBootstrapTests(unittest.TestCase):
    def test_bootstrap_configuration_includes_inactive_sources(self):
        cursor = Mock()
        cursor.fetchall.return_value = [{
            "SOURCE_TABLE": "CUSTOMERS",
            "LOAD_TYPE": "FULL",
            "DATE_COLUMN": "UPDATED_AT",
            "DATE_FORMAT": "YYYY-MM-DD",
        }]
        connection = Mock()
        connection.cursor.return_value = cursor

        get_pipeline_config(connection, include_inactive=True)

        query = cursor.execute.call_args.args[0]
        self.assertNotIn("WHERE IS_ACTIVE = TRUE", query)

    def test_prepare_stages_header_sample_outside_source_feed(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            source_dir = Path(temp_dir)
            (source_dir / "customers.csv").write_text(
                "CUSTOMER_NO,DELIVERY_DATE\n00001234,2026-03-05\n",
                encoding="utf-8",
            )
            config = [{
                "SOURCE_FILE": "customers.csv",
                "TARGET_TABLE": "CUSTOMERS",
            }]
            blob_service = FakeBlobService()

            samples = prepare_schema_samples(
                config,
                blob_service,
                source_dir=source_dir,
            )

        self.assertEqual(
            samples,
            ["__schema_bootstrap__/CUSTOMERS/schema.csv"],
        )
        blob = blob_service.container.blobs[samples[0]]
        self.assertTrue(blob.overwrite)
        assert blob.content is not None
        content = blob.content.decode()
        self.assertEqual(
            content.splitlines(),
            ["CUSTOMER_NO,DELIVERY_DATE", ","],
        )

    def test_cleanup_removes_only_bootstrap_sample(self):
        blob_service = FakeBlobService()
        sample = blob_service.container.get_blob_client(
            "__schema_bootstrap__/CUSTOMERS/schema.csv"
        )
        sample.content = b"headers"
        unrelated = blob_service.container.get_blob_client(
            "CUSTOMERS/actual-feed.csv"
        )
        unrelated.content = b"data"

        removed = remove_schema_samples(
            [{"TARGET_TABLE": "CUSTOMERS"}],
            blob_service,
        )

        self.assertEqual(removed, 1)
        self.assertFalse(sample.exists())
        self.assertTrue(unrelated.exists())


if __name__ == "__main__":
    unittest.main()
