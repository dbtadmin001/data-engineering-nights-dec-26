from __future__ import annotations

from datetime import UTC, datetime

from projects.flight_ops_intelligence.api.repository import TrinoRepository

from .test_api import settings


class Cursor:
    description = (("event_id",),)
    def __init__(self):
        self.executed = None
    def execute(self, sql, parameters):
        self.executed = (sql, parameters)
    def fetchall(self):
        return [("evt-1",)]
    def cancel(self):
        pass


class Connection:
    def __init__(self, cursor):
        self._cursor = cursor
    def cursor(self):
        return self._cursor
    def close(self):
        pass


def test_user_values_are_parameters_not_sql():
    cursor = Cursor()
    repository = TrinoRepository(settings(), connect_factory=lambda: Connection(cursor))
    start, end = datetime(2026, 7, 30, tzinfo=UTC), datetime(2026, 7, 31, tzinfo=UTC)
    malicious = "abc' OR 1=1 --"
    repository.recent_events(start, end, 10, 0, malicious, None, None)
    sql, parameters = cursor.executed
    assert malicious not in sql
    assert malicious in parameters
    assert "aircraft_id = ?" in sql
    assert sql.count("?") == len(parameters)


def test_trace_is_parameterized_and_bounded():
    cursor = Cursor()
    repository = TrinoRepository(settings(), connect_factory=lambda: Connection(cursor))
    repository.trace("evt-1")
    sql, parameters = cursor.executed
    assert sql.count("?") == 1
    assert parameters == ("evt-1",)
    assert "evt-1" not in sql


def test_map_query_is_latest_per_aircraft_and_spatially_ranked():
    cursor = Cursor()
    repository = TrinoRepository(settings(), connect_factory=lambda: Connection(cursor))
    start, end = datetime(2026, 7, 30, tzinfo=UTC), datetime(2026, 7, 31, tzinfo=UTC)
    repository.map_events(start, end, 10, None, None, None, "opensky")
    sql, parameters = cursor.executed
    assert "PARTITION BY aircraft_id" in sql
    assert "floor((latitude + 90.0) / 10.0)" in sql
    assert parameters == (start, end, "opensky", 10)
