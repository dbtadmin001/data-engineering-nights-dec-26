"""Read-only readiness and snapshot evidence for Iteration 6."""

from __future__ import annotations

import json

from .provision import catalog_properties
from .settings import LakehouseSettings


def collect_evidence(settings: LakehouseSettings) -> dict[str, object]:
    from pyiceberg.catalog import load_catalog

    catalog = load_catalog("flight_lakehouse", **catalog_properties(settings))
    tables: dict[str, object] = {}
    for table_name in (settings.enriched_table, settings.quarantine_table, settings.failure_table):
        identifier = (settings.namespace, table_name)
        table = catalog.load_table(identifier)
        snapshot = table.current_snapshot()
        tables[table_name] = {
            "location": table.location(),
            "schema_id": table.schema().schema_id,
            "partition_spec": str(table.spec()),
            "snapshot_id": snapshot.snapshot_id if snapshot else None,
            "snapshot_timestamp_ms": snapshot.timestamp_ms if snapshot else None,
        }
    return {"namespace": settings.namespace, "tables": tables}


def main() -> None:
    print(json.dumps(collect_evidence(LakehouseSettings.from_environment()), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
