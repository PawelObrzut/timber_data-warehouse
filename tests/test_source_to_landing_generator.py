import importlib.util
import os
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd


MODULE_PATH = (
    Path(__file__).resolve().parents[1]
    / "source-to-landing-generator.py"
)
SPEC = importlib.util.spec_from_file_location(
    "source_to_landing_generator",
    MODULE_PATH,
)
generator = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(generator)


class LoadSourceDataTests(unittest.TestCase):
    def test_preserves_identifier_strings_and_blank_values(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            source_dir = Path(temp_dir)
            source_file = source_dir / "customers.csv"
            source_file.write_text(
                "CUSTOMER_NO,OPTIONAL_CODE,DELIVERY_DATE\n"
                "00001234,,2026-03-05\n",
                encoding="utf-8",
            )
            config = [{
                "SOURCE_FILE": source_file.name,
                "DATE_COLUMN": "DELIVERY_DATE",
                "DATE_FORMAT": "YYYY-MM-DD",
                "LANDING_PATH": "CUSTOMERS/",
            }]

            with patch.object(generator, "SOURCE_DIR", source_dir):
                loaded = generator.load_source_data(config)[
                    source_file.name
                ]

            output_dir = Path(temp_dir) / "output"
            generator.generate_daily_files(
                loaded_data={source_file.name: loaded},
                configurations=config,
                mode="INITIAL",
                run_output_dir=output_dir,
                current_run_id="test",
            )
            generated_file = next(output_dir.rglob("*.csv"))
            generated = pd.read_csv(
                generated_file,
                dtype=str,
                keep_default_na=False,
            )

        self.assertEqual(loaded.loc[0, "CUSTOMER_NO"], "00001234")
        self.assertEqual(loaded.loc[0, "OPTIONAL_CODE"], "")
        self.assertEqual(
            loaded.loc[0, "DELIVERY_DATE"],
            pd.Timestamp("2026-03-05"),
        )
        self.assertEqual(generated.loc[0, "CUSTOMER_NO"], "00001234")
        self.assertEqual(generated.loc[0, "OPTIONAL_CODE"], "")
        self.assertEqual(generated.loc[0, "PIPELINE_RUN_ID"], "test")
        self.assertTrue(generated.loc[0, "PIPELINE_EXTRACTED_AT"])


class LoadModeTests(unittest.TestCase):
    def test_full_mode_bypasses_daily_window(self):
        config = {
            "SOURCE_FILE": "deliveries.csv",
            "DATE_COLUMN": "DELIVERY_DATE",
            "DATE_FORMAT": "YYYY-MM-DD",
            "LANDING_PATH": "DELIVERY_NOTES/",
            "LOAD_TYPE": "FULL",
        }
        data = pd.DataFrame({
            "DELIVERY_DATE": pd.to_datetime([
                "2026-03-01",
                "2026-03-05",
                "2026-03-07",
            ]),
            "DELIVERY_NOTE_NO": ["A", "B", "C"],
        })

        with tempfile.TemporaryDirectory() as temp_dir:
            summary = generator.generate_daily_files(
                loaded_data={"deliveries.csv": data},
                configurations=[config],
                mode="DAILY",
                date_from_value=date(2026, 3, 5),
                date_to_value=date(2026, 3, 7),
                run_output_dir=Path(temp_dir),
                current_run_id="full-test",
            )

        self.assertEqual(summary["deliveries.csv"]["rows"], 3)

    def test_incremental_mode_filters_by_configured_change_column(self):
        config = {
            "SOURCE_FILE": "deliveries.csv",
            "DATE_COLUMN": "DELIVERY_DATE",
            "DATE_FORMAT": "YYYY-MM-DD",
            "LANDING_PATH": "DELIVERY_NOTES/",
            "LOAD_TYPE": "INCREMENTAL",
            "INCREMENTAL_COLUMN": "UPDATED_DATE",
            "INCREMENTAL_FORMAT": "YYYY-MM-DD HH24:MI:SS",
        }

        with tempfile.TemporaryDirectory() as temp_dir:
            source_dir = Path(temp_dir) / "source"
            source_dir.mkdir()
            source_file = source_dir / config["SOURCE_FILE"]
            source_file.write_text(
                "DELIVERY_DATE,UPDATED_DATE,DELIVERY_NOTE_NO\n"
                "2025-01-01,2026-03-05 10:00:00,A\n"
                "2026-03-06,2026-03-01 10:00:00,B\n",
                encoding="utf-8",
            )
            with patch.object(generator, "SOURCE_DIR", source_dir):
                data = generator.load_source_data([config])

            summary = generator.generate_daily_files(
                loaded_data=data,
                configurations=[config],
                mode="DAILY",
                date_from_value=date(2026, 3, 5),
                date_to_value=date(2026, 3, 7),
                run_output_dir=Path(temp_dir),
                current_run_id="incremental-test",
            )

        self.assertEqual(summary["deliveries.csv"]["rows"], 1)

    def test_full_load_rejects_suspicious_row_count_drop(self):
        config = {
            "SOURCE_FILE": "customers.csv",
            "LOAD_TYPE": "FULL",
            "LAST_FULL_LOAD_ROW_COUNT": 1_000_000,
            "FULL_LOAD_MAX_DROP_PERCENT": 50,
        }
        loaded_data = {
            "customers.csv": pd.DataFrame({"ID": ["one"]}),
        }

        with self.assertRaisesRegex(ValueError, "suspicious FULL load"):
            generator.validate_full_load_row_counts(
                [config],
                loaded_data,
            )

    def test_full_load_rejects_empty_source_without_baseline(self):
        config = {
            "SOURCE_FILE": "customers.csv",
            "LOAD_TYPE": "FULL",
        }
        loaded_data = {
            "customers.csv": pd.DataFrame({"ID": []}),
        }

        with self.assertRaisesRegex(ValueError, "empty FULL load"):
            generator.validate_full_load_row_counts(
                [config],
                loaded_data,
            )

    def test_initial_mode_checks_full_source_against_baseline(self):
        config = {
            "SOURCE_FILE": "customers.csv",
            "LOAD_TYPE": "INCREMENTAL",
            "LAST_FULL_LOAD_ROW_COUNT": 1_000,
            "FULL_LOAD_MAX_DROP_PERCENT": 50,
        }
        loaded_data = {
            "customers.csv": pd.DataFrame({"ID": ["one"]}),
        }

        with self.assertRaisesRegex(ValueError, "suspicious FULL load"):
            generator.validate_full_load_row_counts(
                [config],
                loaded_data,
                mode="INITIAL",
            )


class ArchiveSuccessfulUploadsTests(unittest.TestCase):
    def test_only_successfully_loaded_blobs_are_archived(self):
        class FakeBlob:
            def __init__(self, container, name):
                self.container = container
                self.name = name

            def upload_blob(self, data, overwrite=False):
                if self.name in self.container.blobs and not overwrite:
                    raise FileExistsError(self.name)
                self.container.blobs[self.name] = data.read()

            def delete_blob(self):
                del self.container.blobs[self.name]

        class FakeContainer:
            def __init__(self):
                self.blobs = {}

            def get_blob_client(self, name):
                return FakeBlob(self, name)

        class FakeBlobService:
            def __init__(self):
                self.containers = {
                    "landing": FakeContainer(),
                    "archive": FakeContainer(),
                }

            def get_container_client(self, name):
                return self.containers[name]

        original_dir = os.getcwd()

        try:
            with tempfile.TemporaryDirectory() as temp_dir:
                os.chdir(temp_dir)
                source_dir = Path(temp_dir) / "generated"
                source_dir.mkdir()
                loaded_path = source_dir / "loaded.csv"
                failed_path = source_dir / "failed.csv"
                loaded_path.write_text("value\n1\n", encoding="utf-8")
                failed_path.write_text("value\n2\n", encoding="utf-8")

                uploads = [
                    {
                        "landing_folder": "TABLE_A",
                        "blob_name": "TABLE_A/loaded.csv",
                        "local_path": loaded_path,
                    },
                    {
                        "landing_folder": "TABLE_B",
                        "blob_name": "TABLE_B/failed.csv",
                        "local_path": failed_path,
                    },
                ]
                statuses = {
                    "TABLE_A/loaded.csv": "SUCCESS",
                    "TABLE_B/failed.csv": "FAILED",
                }
                blob_service = FakeBlobService()
                blob_service.containers["landing"].blobs = {
                    "TABLE_A/loaded.csv": b"loaded",
                    "TABLE_B/failed.csv": b"failed",
                }

                with patch.object(generator, "MODE", "INITIAL"):
                    with patch.object(generator, "run_id", "test-run"):
                        archived = generator.archive_successful_uploads(
                            uploads,
                            statuses,
                            blob_service,
                        )

                self.assertEqual(archived, 1)
                self.assertEqual(
                    blob_service.containers["archive"].blobs,
                    {"TABLE_A/loaded.csv": b"value\n1\n"},
                )
                self.assertEqual(
                    blob_service.containers["landing"].blobs,
                    {"TABLE_B/failed.csv": b"failed"},
                )
                self.assertTrue(
                    Path(
                        "data/archive/INITIAL_test-run/"
                        "TABLE_A/loaded.csv"
                    ).is_file()
                )
        finally:
            os.chdir(original_dir)


class IngestionPreflightOrderTests(unittest.TestCase):
    def test_missing_prerequisites_fail_before_upload_or_run_audit(self):
        connection = Mock()
        with (
            patch.object(
                generator,
                "connect_to_snowflake",
                return_value=connection,
            ),
            patch.object(generator, "get_pipeline_config", return_value=[]),
            patch.object(
                generator,
                "validate_ingestion_prerequisites",
                side_effect=RuntimeError("Run 03 and 04 first."),
            ),
            patch.object(generator, "start_pipeline_audit") as start_audit,
            patch.object(
                generator,
                "create_blob_service_client",
            ) as create_blob_client,
            patch.object(generator, "upload_to_azure") as upload,
        ):
            with self.assertRaisesRegex(RuntimeError, "Run 03 and 04"):
                generator.main()

        start_audit.assert_not_called()
        create_blob_client.assert_not_called()
        upload.assert_not_called()


if __name__ == "__main__":
    unittest.main()
