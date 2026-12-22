from pathlib import Path

from .connectors import SOURCE_CONTAINER


SOURCE_DIR = Path("data/source")


def download_sources_from_azure(
    configurations,
    blob_service_client,
    source_dir=SOURCE_DIR,
):
    print("\n" + "=" * 60)
    print("DOWNLOADING SOURCE FILES FROM AZURE")
    print("=" * 60)

    source_container = blob_service_client.get_container_client(
        SOURCE_CONTAINER
    )
    source_dir.mkdir(parents=True, exist_ok=True)
    missing_blobs = []

    for config in configurations:
        file_name = config["SOURCE_FILE"]
        blob_client = source_container.get_blob_client(file_name)
        if not blob_client.exists():
            missing_blobs.append(file_name)
            print(f"MISSING IN AZURE: {file_name}")
            continue

        local_path = source_dir / file_name
        with open(local_path, "wb") as file:
            file.write(blob_client.download_blob().readall())
        print(f"Downloaded: {file_name}")

    if missing_blobs:
        raise FileNotFoundError(
            "Missing Azure source blobs: "
            + ", ".join(missing_blobs)
        )
