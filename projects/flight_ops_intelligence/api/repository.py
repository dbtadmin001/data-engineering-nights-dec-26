from __future__ import annotations

import threading
from collections.abc import Callable, Sequence
from datetime import datetime
from time import monotonic
from typing import Any

from .settings import ApiSettings


class RepositoryError(RuntimeError):
    code = "TRINO_QUERY_FAILED"


class RepositoryUnavailable(RepositoryError):
    code = "TRINO_UNAVAILABLE"


class RepositoryTimeout(RepositoryError):
    code = "QUERY_TIMEOUT"


class ResultLimitExceeded(RepositoryError):
    code = "RESULT_LIMIT_EXCEEDED"


class MappingFailure(RepositoryError):
    code = "RESULT_MAPPING_FAILED"


class TrinoRepository:
    """Fixed-query repository. User values are always DB-API parameters."""

    def __init__(self, settings: ApiSettings, connect_factory: Callable | None = None) -> None:
        self.settings = settings
        self._semaphore = threading.BoundedSemaphore(settings.maximum_connections)
        self._connect_factory = connect_factory or self._connect
        self.query_count = 0
        self.timeout_count = 0
        self.total_query_ms = 0.0
        self.total_rows = 0
        self.active_connections = 0

    def _connect(self):
        from trino.dbapi import connect
        return connect(
            host=self.settings.trino_host,
            port=self.settings.trino_port,
            user=self.settings.trino_user,
            catalog=self.settings.trino_catalog,
            schema=self.settings.trino_schema,
            http_scheme=self.settings.trino_http_scheme,
            request_timeout=self.settings.query_timeout_seconds,
            session_properties={"query_max_execution_time": f"{int(self.settings.query_timeout_seconds)}s"},
        )

    @staticmethod
    def _cancel_safely(cursor: Any) -> None:
        """Best-effort cancellation must never replace the original error."""
        if cursor is None or not hasattr(cursor, "cancel"):
            return
        try:
            cursor.cancel()
        except Exception:
            # Trino may be restarting or the request may already be gone.
            pass

    def query(self, sql: str, parameters: Sequence[Any] = (), maximum_rows: int | None = None) -> list[dict[str, Any]]:
        if not self._semaphore.acquire(timeout=self.settings.query_timeout_seconds):
            self.timeout_count += 1
            raise RepositoryTimeout("no Trino connection became available")
        started = monotonic()
        connection = cursor = None
        self.active_connections += 1
        try:
            connection = self._connect_factory()
            cursor = connection.cursor()
            cursor.execute(sql, tuple(parameters))
            columns = tuple(item[0] for item in cursor.description)
            rows = cursor.fetchall()
            if maximum_rows is not None and len(rows) > maximum_rows:
                raise ResultLimitExceeded(f"query returned more than {maximum_rows} rows")
            try:
                result = [dict(zip(columns, row, strict=True)) for row in rows]
            except (TypeError, ValueError) as error:
                raise MappingFailure("Trino result columns did not match rows") from error
            self.total_rows += len(result)
            return result
        except RepositoryError:
            raise
        except TimeoutError as error:
            self.timeout_count += 1
            self._cancel_safely(cursor)
            raise RepositoryTimeout("Trino query timed out") from error
        except Exception as error:
            self._cancel_safely(cursor)
            raise RepositoryUnavailable("Trino query failed") from error
        finally:
            if connection is not None:
                connection.close()
            self.query_count += 1
            self.total_query_ms += (monotonic() - started) * 1000
            self.active_connections -= 1
            self._semaphore.release()

    def overview(self) -> list[dict[str, Any]]:
        return self.query("SELECT * FROM current_operational_summary", maximum_rows=1)

    def ready(self) -> bool:
        rows = self.query(
            """SELECT count(*) AS view_count
            FROM information_schema.views
            WHERE table_schema = ? AND table_name IN (
              'current_operational_summary', 'recent_enriched_events',
              'current_demo_alerts', 'pipeline_data_quality',
              'enrichment_performance', 'historical_airport_analysis', 'event_evidence'
            )""",
            (self.settings.trino_schema,),
            maximum_rows=1,
        )
        return bool(rows and rows[0]["view_count"] == 7)

    def recent_events(
        self, start: datetime, end: datetime, limit: int, offset: int,
        aircraft_id: str | None, airport_code: str | None, enrichment_status: str | None,
    ) -> list[dict[str, Any]]:
        clauses = [
            "event_time >= CAST(? AS TIMESTAMP(6) WITH TIME ZONE)",
            "event_time < CAST(? AS TIMESTAMP(6) WITH TIME ZONE)",
        ]
        params: list[Any] = [start, end]
        for value, clause in (
            (aircraft_id, "aircraft_id = ?"),
            (airport_code, "nearest_airport_code = ?"),
            (enrichment_status, "weather_enrichment_status = ?"),
        ):
            if value is not None:
                clauses.append(clause)
                params.append(value)
        params.extend((offset, limit))
        return self.query(
            f"""SELECT * FROM recent_enriched_events
            WHERE {' AND '.join(clauses)}
            ORDER BY event_time DESC OFFSET ? ROWS FETCH NEXT ? ROWS ONLY""",
            params,
            maximum_rows=limit,
        )

    def map_events(
        self, start: datetime, end: datetime, limit: int,
        aircraft_id: str | None, airport_code: str | None, enrichment_status: str | None,
        source: str | None,
    ) -> list[dict[str, Any]]:
        clauses = [
            "event_time >= CAST(? AS TIMESTAMP(6) WITH TIME ZONE)",
            "event_time < CAST(? AS TIMESTAMP(6) WITH TIME ZONE)",
            "latitude IS NOT NULL",
            "longitude IS NOT NULL",
        ]
        params: list[Any] = [start, end]
        for value, clause in (
            (aircraft_id, "aircraft_id = ?"),
            (airport_code, "nearest_airport_code = ?"),
            (enrichment_status, "weather_enrichment_status = ?"),
            (source, "source = ?"),
        ):
            if value is not None:
                clauses.append(clause)
                params.append(value)
        params.append(limit)
        return self.query(
            f"""WITH latest_aircraft AS (
              SELECT *,
                row_number() OVER (
                  PARTITION BY aircraft_id ORDER BY event_time DESC, event_id DESC
                ) AS aircraft_rank
              FROM recent_enriched_events
              WHERE {' AND '.join(clauses)}
            ), spatially_ranked AS (
              SELECT *,
                row_number() OVER (
                  PARTITION BY
                    CAST(floor((latitude + 90.0) / 10.0) AS INTEGER),
                    CAST(floor((longitude + 180.0) / 10.0) AS INTEGER)
                  ORDER BY event_time DESC, aircraft_id
                ) AS spatial_rank
              FROM latest_aircraft
              WHERE aircraft_rank = 1
            )
            SELECT * FROM spatially_ranked
            ORDER BY spatial_rank, event_time DESC, aircraft_id
            LIMIT ?""",
            params,
            maximum_rows=limit,
        )

    def regional_coverage(self, start: datetime, end: datetime) -> list[dict[str, Any]]:
        return self.query(
            """WITH latest_aircraft AS (
              SELECT latitude, longitude, event_time,
                row_number() OVER (
                  PARTITION BY aircraft_id ORDER BY event_time DESC, event_id DESC
                ) AS aircraft_rank
              FROM recent_enriched_events
              WHERE event_time >= CAST(? AS TIMESTAMP(6) WITH TIME ZONE)
                AND event_time < CAST(? AS TIMESTAMP(6) WITH TIME ZONE)
                AND source = 'opensky'
                AND latitude IS NOT NULL
                AND longitude IS NOT NULL
            ), classified AS (
              SELECT event_time,
                CASE
                  WHEN latitude BETWEEN -35 AND 15 AND longitude BETWEEN -20 AND 52
                    THEN 'SUB_SAHARAN_AFRICA'
                  WHEN latitude > 15 AND latitude <= 37 AND longitude BETWEEN -20 AND 52
                    THEN 'NORTH_AFRICA'
                  WHEN latitude BETWEEN 35 AND 72 AND longitude BETWEEN -25 AND 45
                    THEN 'EUROPE'
                  WHEN latitude BETWEEN 5 AND 85 AND longitude BETWEEN -170 AND -50
                    THEN 'NORTH_AMERICA'
                  WHEN latitude BETWEEN -60 AND 15 AND longitude BETWEEN -90 AND -30
                    THEN 'SOUTH_AMERICA'
                  WHEN latitude BETWEEN -50 AND 10 AND longitude BETWEEN 110 AND 180
                    THEN 'OCEANIA'
                  WHEN latitude BETWEEN -10 AND 80 AND longitude > 45 AND longitude <= 180
                    THEN 'ASIA'
                  ELSE 'OTHER_OR_OCEANIC'
                END AS region
              FROM latest_aircraft
              WHERE aircraft_rank = 1
            )
            SELECT region, count(*) AS aircraft_count, max(event_time) AS data_through,
              CASE
                WHEN count(*) < 5 THEN 'LIMITED_OBSERVATIONS'
                WHEN count(*) < 25 THEN 'SPARSE'
                ELSE 'OBSERVED'
              END AS observation_status
            FROM classified
            GROUP BY region
            ORDER BY aircraft_count DESC, region""",
            (start, end),
            maximum_rows=8,
        )

    def alerts(self, start: datetime, end: datetime, limit: int, offset: int, alert_class: str | None):
        clause, params = "", [start, end]
        if alert_class:
            clause, params = " AND alert_class = ?", [start, end, alert_class]
        params.extend((offset, limit))
        return self.query(
            f"""SELECT * FROM current_demo_alerts
            WHERE event_time >= CAST(? AS TIMESTAMP(6) WITH TIME ZONE)
              AND event_time < CAST(? AS TIMESTAMP(6) WITH TIME ZONE){clause}
            ORDER BY event_time DESC OFFSET ? ROWS FETCH NEXT ? ROWS ONLY""",
            params,
            maximum_rows=limit,
        )

    def windowed_view(self, view: str, time_column: str, start: datetime, end: datetime, limit: int):
        allowed = {
            ("enrichment_performance", "event_hour"),
            ("historical_airport_analysis", "event_date"),
        }
        if (view, time_column) not in allowed:
            raise ValueError("unsupported governed view")
        return self.query(
            f"""SELECT * FROM {view}
            WHERE {time_column} >= CAST(? AS TIMESTAMP(6) WITH TIME ZONE)
              AND {time_column} < CAST(? AS TIMESTAMP(6) WITH TIME ZONE)
            ORDER BY {time_column} DESC LIMIT ?""",
            (start, end, limit),
            maximum_rows=limit,
        )

    def data_quality(self):
        return self.query("SELECT * FROM pipeline_data_quality", maximum_rows=1)

    def trace(self, event_id: str):
        return self.query(
            "SELECT * FROM event_evidence WHERE event_id = ? ORDER BY evidence_time, evidence_type",
            (event_id,),
            maximum_rows=100,
        )
