# Fabric orchestration

The first data movement step is implemented in the version-controlled
`WWI_Raw_Ingest` Fabric notebook. It downloads the bounded WWI sample directly
from Microsoft's public Blob endpoint into the attached Lakehouse `Files`
area, then creates Bronze Delta tables from those raw Parquet files. It does
not require a Data Factory Copy activity or a portal-created source connection.

To run the notebook programmatically from a developer terminal:

1. Sign in with the Azure CLI: `az login`.
2. Get the Fabric workspace and notebook IDs from their Fabric item URLs. The
   notebook explicitly selects `worldimporters001` as its default Lakehouse;
   pass `--lakehouse-id` only if you need to override that selection.
3. Run:

   ```powershell
   python platforms/fabric/scripts/run_notebook_job.py `
     --workspace-id <workspace-guid> `
     --notebook-id <notebook-guid>
   ```

The runner submits a Fabric Spark notebook job, passes the development
Spark execution mode and polls Fabric until the run completes. The notebook's
first configuration cell selects the default Lakehouse by its hard-coded
development name. The notebook stages files with temporary names, validates their
sizes, and atomically renames them into the raw landing area. A manifest records
source ETags so unchanged files are skipped. Bronze tables are created only if
they do not already exist, making reruns safe for an existing development
workspace.

This is the initial bounded load: the one-year `fact_sale_1y_full` sample and
the five dimensions referenced by its sales fact. The notebook is stored under
`workspace_items/` so Fabric Git integration can sync the same reviewed source
into the development workspace.
