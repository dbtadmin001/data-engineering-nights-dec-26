# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # POS Retail Fabric environment check
#
# Read-only smoke check. This notebook does not read or write project data.

# CELL ********************

assert spark is not None, "Fabric Spark session was not initialized."

runtime_version = spark.version
probe_rows = spark.range(1).count()

assert probe_rows == 1, f"Spark smoke check returned {probe_rows} rows."

print(f"Fabric Spark environment is ready. Spark version: {runtime_version}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
