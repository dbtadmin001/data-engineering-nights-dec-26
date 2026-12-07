"""Idempotently create the aviation namespace and Iceberg tables."""

from __future__ import annotations

from .schemas import TABLE_FIELDS, Field
from .settings import LakehouseSettings


def _iceberg_type(field: Field):
    from pyiceberg.types import (
        BooleanType, DoubleType, IntegerType, LongType, StringType, TimestamptzType,
    )

    mapping = {
        "boolean": BooleanType,
        "double": DoubleType,
        "int": IntegerType,
        "long": LongType,
        "string": StringType,
        "timestamptz": TimestamptzType,
    }
    return mapping[field.iceberg_type]()


def build_schema(fields: tuple[Field, ...]):
    from pyiceberg.schema import Schema
    from pyiceberg.types import NestedField

    return Schema(
        *(
            NestedField(
                field_id=field.field_id,
                name=field.name,
                field_type=_iceberg_type(field),
                required=field.required,
            )
            for field in fields
        )
    )


def day_partition_spec(event_time_field_id: int):
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.transforms import DayTransform

    return PartitionSpec(
        PartitionField(
            source_id=event_time_field_id,
            field_id=1000,
            transform=DayTransform(),
            name="event_day",
        )
    )


def catalog_properties(settings: LakehouseSettings) -> dict[str, str]:
    return {
        "type": "rest",
        "uri": settings.catalog_uri,
        "warehouse": settings.warehouse,
        "s3.endpoint": settings.s3_endpoint,
        "s3.access-key-id": settings.s3_access_key,
        "s3.secret-access-key": settings.s3_secret_key,
        "s3.region": settings.s3_region,
        "s3.path-style-access": str(settings.s3_path_style_access).lower(),
    }


def provision(settings: LakehouseSettings) -> list[str]:
    from pyiceberg.catalog import load_catalog

    catalog = load_catalog("flight_lakehouse", **catalog_properties(settings))
    try:
        catalog.create_namespace(settings.namespace)
    except Exception as error:
        if "already exists" not in str(error).lower():
            raise

    names = {
        settings.enriched_table: TABLE_FIELDS["flight_events_enriched"],
        settings.quarantine_table: TABLE_FIELDS["flight_events_quarantine"],
        settings.failure_table: TABLE_FIELDS["flight_enrichment_failures"],
    }
    created: list[str] = []
    existing = set(catalog.list_tables(settings.namespace))
    for table_name, fields in names.items():
        identifier = (settings.namespace, table_name)
        if identifier not in existing:
            event_time_id = next(field.field_id for field in fields if field.name == "event_time")
            catalog.create_table(
                identifier,
                schema=build_schema(fields),
                partition_spec=day_partition_spec(event_time_id),
                properties={
                    "format-version": "2",
                    "write.format.default": "parquet",
                    "write.target-file-size-bytes": str(settings.target_file_size_bytes),
                    "write.distribution-mode": settings.distribution_mode,
                },
            )
            created.append(".".join(identifier))
        else:
            table = catalog.load_table(identifier)
            existing_names = {field.name for field in table.schema().fields}
            missing_fields = [field for field in fields if field.name not in existing_names]
            if missing_fields:
                with table.update_schema() as update:
                    for field in missing_fields:
                        if field.required:
                            raise ValueError(f"cannot add required field {field.name} to existing table")
                        update.add_column(field.name, _iceberg_type(field))
    return created


def main() -> None:
    for table in provision(LakehouseSettings.from_environment()):
        print(f"created {table}")


if __name__ == "__main__":
    main()
