# Entry Points

`flight_ops_intelligence` uses `python_wheel_task` entry points (see
`platforms/databricks/bundles/flight_ops_intelligence/resources/flight_ops_intelligence.job.yml`),
not notebooks. The actual entry points are the functions in
`modules/medallion_job.py` (`source_probe`, `run_bronze`, `run_silver`,
`run_gold`), matching `chess_grandmaster`/`seismic_risk_monitor`'s pattern.
