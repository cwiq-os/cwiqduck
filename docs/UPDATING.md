# Extension updating 
When cloning this template, the target version of DuckDB should be the latest stable release of DuckDB. However, there 
will inevitably come a time when a new DuckDB is released and the extension repository needs updating. This process goes
as follows:

- Bump submodules
  - `./duckdb` should be set to latest tagged release (e.g. `v2.0.1`)
  - `./extension-ci-tools` should be set to the branch matching that DuckDB release series. Since v1.5, these
    branches are named `v<major>.<minor>-<codename>` (e.g. `v2.0-cyanoptera` for v2.0.x, `v1.5-variegata` for v1.5.x),
    not after the exact release tag. Older releases used per-release branches such as `v1.1.0`. To find the branch, list
    the branches with `git ls-remote https://github.com/duckdb/extension-ci-tools.git`, or copy the submodule commit
    that [duckdb/extension-template](https://github.com/duckdb/extension-template) pins on `main`.
- Bump versions in `.github/workflows/MainDistributionPipeline.yml`, for both the `duckdb-stable-build` and
  `code-quality-check` jobs:
  - `duckdb_version` should be set to latest tagged release (e.g. `v2.0.1`)
  - `ci_tools_version` and the `@<ref>` on the reusable `duckdb/extension-ci-tools/.github/workflows/_extension_*.yml`
    workflow should both be set to the `extension-ci-tools` branch above (e.g. `@v2.0-cyanoptera`)
  - also update the version shown in the `duckdb-stable-build` job's `name`
  - leave the `duckdb-1-4-0-backport-build` job alone; it keeps the v1.4.0 code path compiling

# API changes
DuckDB extensions built with this extension template are built against the internal C++ API of DuckDB. This API is not guaranteed to be stable.
What this means for extension development is that when updating your extensions DuckDB target version using the above steps, you may run into the fact that your extension no longer builds properly.

Currently, DuckDB does not (yet) provide a specific change log for these API changes, but it is generally not too hard to figure out what has changed.

For figuring out how and why the C++ API changed, we recommend using the following resources:
- DuckDB's [Release Notes](https://github.com/duckdb/duckdb/releases)
- DuckDB's history of [Core extension patches](https://github.com/duckdb/duckdb/commits/main/.github/patches/extensions)
- The git history of the relevant C++ Header file of the API that has changed