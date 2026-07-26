# Entry Points

`seismic_risk_monitor` uses `python_wheel_task` entry points (see
`platforms/databricks/bundles/seismic_risk_monitor/resources/seismic_risk_monitor.job.yml`),
not notebooks. The actual entry points are the functions in
`modules/medallion_job.py` (`source_probe`, `run_bronze`, `run_silver`,
`run_gold`), matching `chess_grandmaster`'s pattern.
