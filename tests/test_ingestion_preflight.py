import unittest

from timber_pipeline.preflight import validate_ingestion_prerequisites


class FakeCursor:
    def __init__(self, rows_by_query):
        self.rows_by_query = rows_by_query
        self.active_query = None

    def execute(self, query):
        self.active_query = query

    def fetchall(self):
        if "INFORMATION_SCHEMA.TABLES" in self.active_query:
            return self.rows_by_query["tables"]
        if "INFORMATION_SCHEMA.PROCEDURES" in self.active_query:
            return self.rows_by_query["procedures"]
        if "INFORMATION_SCHEMA.PIPES" in self.active_query:
            return self.rows_by_query["pipes"]
        raise AssertionError("Unexpected preflight query.")

    def close(self):
        pass


class FakeConnection:
    def __init__(self, rows_by_query):
        self.cursor_instance = FakeCursor(rows_by_query)

    def cursor(self, cursor_class):
        self.cursor_class = cursor_class
        return self.cursor_instance


class IngestionPreflightTests(unittest.TestCase):
    def test_missing_objects_report_required_setup_files(self):
        connection = FakeConnection({
            "tables": [{"TABLE_NAME": "PIPELINE_RUN_LOG"}],
            "procedures": [],
            "pipes": [],
        })
        configurations = [{
            "TARGET_TABLE": "DELIVERY_NOTES",
        }]

        with self.assertRaises(RuntimeError) as error:
            validate_ingestion_prerequisites(
                connection,
                configurations,
            )

        self.assertIn("SP_SYNC_SNOWPIPE_FILE_AUDIT", str(error.exception))
        self.assertIn("PIPE_DELIVERY_NOTES", str(error.exception))
        self.assertIn("04_data-ingress-update.sql", str(error.exception))
        self.assertIn("no files were uploaded", str(error.exception))

    def test_accepts_existing_objects_for_active_source_pipes(self):
        connection = FakeConnection({
            "tables": [
                {"TABLE_NAME": "PIPELINE_RUN_LOG"},
                {"TABLE_NAME": "PIPELINE_FILE_AUDIT"},
            ],
            "procedures": [
                {"PROCEDURE_NAME": "SP_SYNC_SNOWPIPE_FILE_AUDIT"},
            ],
            "pipes": [
                {"PIPE_NAME": "PIPE_DELIVERY_NOTES"},
            ],
        })

        validate_ingestion_prerequisites(
            connection,
            [{"TARGET_TABLE": "DELIVERY_NOTES"}],
        )


if __name__ == "__main__":
    unittest.main()
