# Fabric orchestration items

Fabric Data Factory pipelines and other orchestration items belong here as
Fabric-native item definitions once the POS Retail data path is established.
Use these items to orchestrate ingestion and transformation; keep reusable
business transformations in shared code or dbt models rather than embedding
them in deployment scripts.

The first increment is the read-only Spark notebook smoke check under
`workspace_items/`. No ingestion or data-writing pipeline is configured yet.
