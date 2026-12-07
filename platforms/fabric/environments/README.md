# Fabric environment settings

Keep non-secret differences between Fabric development, test, and production
here: workspace and item names, database/schema names, and feature flags.
Use separate values for each stage and do not commit credentials or tokens.

The current `POS-RETAIL` trial workspace is development. Add test and production
settings only when those workspaces exist. Avoid using a development workspace
identifier or data target as a production default.
