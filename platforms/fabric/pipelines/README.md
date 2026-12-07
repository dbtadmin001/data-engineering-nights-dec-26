# Fabric orchestration

The first data movement step is implemented in the version-controlled
`WWI_Raw_Ingest` Fabric notebook. It downloads the bounded WWI sample directly
from Microsoft's public Blob endpoint into the attached Lakehouse `Files`
area, then creates Bronze Delta tables from those raw Parquet files. It does
not require a Data Factory Copy activity or a portal-created source connection.

To run the notebook programmatically from a developer terminal:

1. Sign in with the Azure CLI: `az login`.
2. Get the Fabric workspace, notebook, and development Lakehouse IDs from the
   Fabric item URLs.
3. Run:

   ```powershell
   python platforms/fabric/scripts/run_notebook_job.py `
     --workspace-id <workspace-guid> `
     --notebook-id <notebook-guid> `
     --lakehouse-id <lakehouse-guid>
   ```

The runner submits a Fabric Spark notebook job, passes the development
Lakehouse as the run's default Lakehouse, and polls Fabric until the run
completes. The notebook stages files with temporary names, validates their
sizes, and atomically renames them into the raw landing area. A manifest records
source ETags so unchanged files are skipped. Bronze tables are created only if
they do not already exist, making reruns safe for an existing development
workspace.

This is the initial bounded load: the one-year `fact_sale_1y_full` sample and
the five dimensions referenced by its sales fact. The notebook is stored under
`workspace_items/` so Fabric Git integration can sync the same reviewed source
into the development workspace.
