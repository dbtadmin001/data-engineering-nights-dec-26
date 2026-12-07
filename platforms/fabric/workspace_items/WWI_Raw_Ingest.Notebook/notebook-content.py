# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# CELL ********************

%%configure -f
{
  "defaultLakehouse": {
    "name": "worldimporters001"
  }
}

# MARKDOWN ********************

# # WWI raw ingestion
#
# Downloads a bounded set of public Wide World Importers Parquet files into the
# selected Lakehouse Files area, then registers the source datasets as Bronze
# Delta tables. Re-running this notebook skips unchanged raw files and existing
# Bronze tables. The first configuration cell selects the development Lakehouse.

# CELL ********************

from __future__ import annotations

import json
import shutil
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path


BLOB_ACCOUNT = "https://fabrictutorialdata.blob.core.windows.net"
CONTAINER = "sampledata"
SOURCE_ROOT = "WideWorldImportersDW/parquet/full"
RAW_ROOT = Path("/lakehouse/default/Files/wwi-raw-data")
MANIFEST_PATH = RAW_ROOT / ".source_manifest.json"

# The one-year sales sample keeps the first Fabric development load bounded.
# These are the dimensions referenced by the WWI Sale fact.
DATASETS = {
    "fact_sale_1y_full": {
        "source_folder": "fact_sale_1y_full",
        "table_name": "dbo.bronze_wwi_fact_sale_1y_full",
    },
    "dimension_city": {
        "source_folder": "dimension_city",
        "table_name": "dbo.bronze_wwi_dimension_city",
    },
    "dimension_customer": {
        "source_folder": "dimension_customer",
        "table_name": "dbo.bronze_wwi_dimension_customer",
    },
    "dimension_date": {
        "source_folder": "dimension_date",
        "table_name": "dbo.bronze_wwi_dimension_date",
    },
    "dimension_stock_item": {
        "source_folder": "dimension_stock_item",
        "table_name": "dbo.bronze_wwi_dimension_stock_item",
    },
    "dimension_employee": {
        "source_folder": "dimension_employee",
        "table_name": "dbo.bronze_wwi_dimension_employee",
    },
}


def _list_parquet_blobs(prefix: str) -> list[dict[str, object]]:
    """List parquet blobs under a public container prefix, following markers."""
    marker = ""
    blobs: list[dict[str, object]] = []
    while True:
        query = {
            "restype": "container",
            "comp": "list",
            "prefix": prefix,
        }
        if marker:
            query["marker"] = marker
        url = f"{BLOB_ACCOUNT}/{CONTAINER}?{urllib.parse.urlencode(query)}"
        request = urllib.request.Request(url, headers={"User-Agent": "pos-retail-fabric-ingest/1.0"})
        with urllib.request.urlopen(request, timeout=60) as response:
            root = ET.fromstring(response.read())

        for blob in root.findall(".//Blob"):
            name = blob.findtext("Name", default="")
            if not name.lower().endswith(".parquet"):
                continue
            properties = blob.find("Properties")
            if properties is None:
                continue
            blobs.append(
                {
                    "name": name,
                    "etag": properties.findtext("Etag", default=""),
                    "size": int(properties.findtext("Content-Length", default="0")),
                }
            )

        marker = root.findtext("NextMarker", default="")
        if not marker:
            break
    return blobs


def _download_blob(blob: dict[str, object], dataset: str, manifest: dict[str, object]) -> None:
    name = str(blob["name"])
    etag = str(blob["etag"])
    expected_size = int(blob["size"])
    relative_path = name.removeprefix(f"{SOURCE_ROOT}/")
    destination = RAW_ROOT / relative_path
    destination.parent.mkdir(parents=True, exist_ok=True)

    previous = manifest.get(name, {})
    if (
        destination.exists()
        and destination.stat().st_size == expected_size
        and isinstance(previous, dict)
        and previous.get("etag") == etag
    ):
        return

    encoded_name = urllib.parse.quote(name, safe="/")
    url = f"{BLOB_ACCOUNT}/{CONTAINER}/{encoded_name}"
    partial = destination.with_name(destination.name + ".partial")
    request = urllib.request.Request(url, headers={"User-Agent": "pos-retail-fabric-ingest/1.0"})
    last_error = None
    for attempt in range(1, 4):
        try:
            with urllib.request.urlopen(request, timeout=180) as response, partial.open("wb") as output:
                shutil.copyfileobj(response, output, length=1024 * 1024)
            actual_size = partial.stat().st_size
            if actual_size != expected_size:
                raise IOError(f"Size mismatch for {name}: expected {expected_size}, got {actual_size}")
            partial.replace(destination)
            manifest[name] = {"etag": etag, "size": expected_size, "dataset": dataset}
            return
        except Exception as error:
            last_error = error
            partial.unlink(missing_ok=True)
            if attempt < 3:
                time.sleep(attempt * 2)
    raise RuntimeError(f"Could not download {name} after 3 attempts") from last_error


RAW_ROOT.mkdir(parents=True, exist_ok=True)
if MANIFEST_PATH.exists():
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
else:
    manifest = {}

downloaded = 0
skipped = 0
for dataset, config in DATASETS.items():
    source_folder = str(config["source_folder"])
    prefix = f"{SOURCE_ROOT}/{source_folder}/"
    blobs = _list_parquet_blobs(prefix)
    if not blobs:
        raise RuntimeError(f"No Parquet files found for WWI dataset: {dataset}")
    for blob in blobs:
        path_before = RAW_ROOT / str(blob["name"]).removeprefix(f"{SOURCE_ROOT}/")
        already_current = (
            path_before.exists()
            and path_before.stat().st_size == int(blob["size"])
            and isinstance(manifest.get(str(blob["name"])), dict)
            and manifest[str(blob["name"])].get("etag") == blob["etag"]
        )
        _download_blob(blob, dataset, manifest)
        if already_current:
            skipped += 1
        else:
            downloaded += 1

    print(f"{dataset}: discovered {len(blobs)} Parquet file(s)")

manifest_tmp = MANIFEST_PATH.with_suffix(".tmp")
manifest_tmp.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
manifest_tmp.replace(MANIFEST_PATH)
print(f"Raw landing complete: {downloaded} downloaded, {skipped} unchanged")

# CELL ********************

# Create each table once. Existing Bronze tables are left intact on reruns.
# This makes the initial load repeatable without overwriting user data.
for dataset, config in DATASETS.items():
    table_name = str(config["table_name"])
    if spark.catalog.tableExists(table_name):
        print(f"Keeping existing table {table_name}; no write performed")
        continue

    source_path = f"Files/wwi-raw-data/{config['source_folder']}"
    frame = spark.read.format("parquet").load(source_path)
    row_count = frame.count()
    if row_count == 0:
        raise RuntimeError(f"WWI dataset {dataset} is empty at {source_path}")
    frame.write.format("delta").mode("errorifexists").saveAsTable(table_name)
    print(f"Created {table_name}: {row_count:,} rows")

print("WWI raw and Bronze ingestion finished")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
