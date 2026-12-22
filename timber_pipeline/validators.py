from pathlib import Path

import pandas as pd

from .configuration import (
    convert_date_format,
    get_incremental_column,
    get_load_type,
)


SOURCE_DIR = Path("data/source")


def validate_source_files(configurations, source_dir=SOURCE_DIR):
    print("\n" + "=" * 60)
    print("VALIDATING SOURCE FILES")
    print("=" * 60)

    missing_files = []
    missing_columns = []

    for config in configurations:
        file_name = config["SOURCE_FILE"]
        date_column = config["DATE_COLUMN"]
        load_type = get_load_type(config)
        incremental_column = get_incremental_column(config)
        source_path = source_dir / file_name

        if not source_path.is_file():
            missing_files.append(file_name)
            print(f"MISSING FILE: {file_name}")
            continue

        source_columns = pd.read_csv(
            source_path,
            nrows=0,
        ).columns
        required_columns = {date_column}
        if load_type == "INCREMENTAL":
            required_columns.add(incremental_column)

        for column in required_columns:
            if column not in source_columns:
                missing_columns.append(f"{file_name} -> {column}")
                print(f"MISSING COLUMN: {file_name} -> {column}")
            else:
                print(f"OK: {file_name} -> {column}")

        convert_date_format(config["DATE_FORMAT"])
        if load_type == "INCREMENTAL":
            convert_date_format(
                config.get("INCREMENTAL_FORMAT")
                or config["DATE_FORMAT"]
            )

    problems = []
    if missing_files:
        problems.append("Missing files: " + ", ".join(missing_files))
    if missing_columns:
        problems.append("Missing columns: " + ", ".join(missing_columns))
    if problems:
        raise ValueError(
            "Input validation failed. " + " ".join(problems)
        )
