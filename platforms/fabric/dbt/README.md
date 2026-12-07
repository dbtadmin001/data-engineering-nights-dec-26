# POS Retail dbt on Fabric

The dbt project will target a Fabric Warehouse for transformations and tests.
Fabric Lakehouse SQL analytics endpoints are read-only for dbt transformation
workloads, so they are not used as the dbt target.

Keep the project configuration and profile template here. Use the `dbt-fabric`
adapter and a pinned ODBC driver in the local/CI development image. The local
profile must use VS Code/Azure CLI authentication or environment-based
authentication; CI must use a protected service principal or workload identity.
Never commit `profiles.yml` or credential values.

Create sources from the POS Retail contracts, then add staging and mart models
and schema/business tests. Test transformed outputs against the development
Warehouse. A local parse/compile verifies project structure and Jinja, but only
a Fabric Warehouse run verifies adapter SQL and engine behavior.

See `projects/pos_retail/contracts/schemas.yml` for shared expectations and
`PLATFORM_BRANCHING.md` for the promotion flow.
