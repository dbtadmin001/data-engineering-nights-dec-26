"""Environment-neutral Iceberg REST and MinIO configuration."""

from __future__ import annotations

import os
from dataclasses import dataclass

from projects.flight_ops_intelligence.modules.settings import ConfigurationError


@dataclass(frozen=True)
class LakehouseSettings:
    catalog_uri: str
    warehouse: str
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_region: str
    s3_path_style_access: bool
    namespace: str
    enriched_table: str
    quarantine_table: str
    failure_table: str
    target_file_size_bytes: int
    distribution_mode: str

    def __post_init__(self) -> None:
        required = (
            self.catalog_uri,
            self.warehouse,
            self.s3_endpoint,
            self.s3_access_key,
            self.s3_secret_key,
            self.namespace,
        )
        if not all(required):
            raise ConfigurationError("Iceberg and MinIO configuration cannot be empty")
        if not self.warehouse.startswith("s3://"):
            raise ConfigurationError("ICEBERG_WAREHOUSE must use an s3:// URI")
        if self.target_file_size_bytes <= 0:
            raise ConfigurationError("ICEBERG_TARGET_FILE_SIZE_BYTES must be positive")
        if self.distribution_mode not in {"none", "hash", "range"}:
            raise ConfigurationError("ICEBERG_WRITE_DISTRIBUTION_MODE must be none, hash, or range")

    @classmethod
    def from_environment(cls) -> LakehouseSettings:
        try:
            target_size = int(os.getenv("ICEBERG_TARGET_FILE_SIZE_BYTES", "134217728"))
        except ValueError as error:
            raise ConfigurationError("ICEBERG_TARGET_FILE_SIZE_BYTES must be an integer") from error
        return cls(
            catalog_uri=os.getenv("ICEBERG_REST_URI", "http://localhost:8181"),
            warehouse=os.getenv("ICEBERG_WAREHOUSE", "s3://flight-lakehouse/"),
            s3_endpoint=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
            s3_access_key=os.getenv("MINIO_ACCESS_KEY", ""),
            s3_secret_key=os.getenv("MINIO_SECRET_KEY", ""),
            s3_region=os.getenv("MINIO_REGION", "us-east-1"),
            s3_path_style_access=os.getenv("MINIO_PATH_STYLE_ACCESS", "true").lower() in {"1", "true", "yes"},
            namespace=os.getenv("ICEBERG_NAMESPACE", "aviation"),
            enriched_table=os.getenv("ICEBERG_ENRICHED_TABLE", "flight_events_enriched"),
            quarantine_table=os.getenv("ICEBERG_QUARANTINE_TABLE", "flight_events_quarantine"),
            failure_table=os.getenv("ICEBERG_FAILURE_TABLE", "flight_enrichment_failures"),
            target_file_size_bytes=target_size,
            distribution_mode=os.getenv("ICEBERG_WRITE_DISTRIBUTION_MODE", "hash"),
        )
