# Fabric validation layers

Use different checks for different boundaries:

1. Local unit and contract checks for shared transformations and schemas.
2. Local dbt parse/compile checks using the same pinned toolchain as pull request
   CI.
3. Fabric integration checks in the development workspace for Spark runtime,
   item binding, Warehouse SQL, and service behavior.
4. Test and production promotion checks using the same reviewed release commit.

Keep PR checks bounded and read-only against Fabric. Any test that writes data
must use an isolated development schema or disposable workspace with a cleanup
plan. The environment check notebook is read-only and can be run first to
confirm remote Spark execution.
