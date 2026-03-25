# databricks_sdp_dab

Databricks Asset Bundle (DAB) implementing a medallion pipeline using Lakeflow Spark Declarative Pipelines (SDP). Ingests sales orders from ADLS Gen2 into Unity Catalog via Bronze → Silver → Gold layers.

## Key commands

```bash
databricks bundle validate --target dev         # validate config
databricks bundle deploy --target dev           # deploy to dev workspace
databricks bundle run databricks_sdp_dab_etl --target dev   # run pipeline
databricks bundle destroy --target dev          # tear down dev resources
```

## Architecture

```
ADLS Gen2 (landing/)
    └── Auto Loader (cloudFiles)
            └── orders_bronze    @dp.table          streaming table — raw, no transforms
                    └── orders_silver    @dp.table  streaming table — cleansed, validated
                            ├── daily_revenue_gold   @dp.materialized_view
                            └── product_revenue_gold @dp.materialized_view
```

**Rule:** Use `@dp.table` (streaming) for ingestion and row-level transforms. Use `@dp.materialized_view` for aggregations — they always reflect the full correct state of upstream data.

## Naming convention

`{domain}_{layer}` — e.g. `orders_bronze`, `orders_silver`, `daily_revenue_gold`.

## Data quality expectations

| Decorator | Policy | Use for |
|---|---|---|
| `@dp.expect` | warn — keep record, flag in metrics | non-critical fields |
| `@dp.expect_or_drop` | drop invalid records silently | fields required for analytics |
| `@dp.expect_or_fail` | stop pipeline on violation | critical integrity checks |

## Project structure

```
resources/
  databricks_sdp_dab_etl.pipeline.yml   # DLT pipeline (serverless, Unity Catalog)
src/databricks_sdp_dab_etl/transformations/
  bronze.py   # Auto Loader ingestion → orders_bronze
  silver.py   # Cleanse + validate → orders_silver
  gold.py     # Aggregates → daily_revenue_gold, product_revenue_gold
.azure/pipeline.yml                     # ADO CI/CD (validate → deploy → run)
scripts/upload_sample_data.sh           # One-time ADLS seeding (not in git)
```

## Targets

| Target | Catalog | Schema | Workspace | Behaviour |
|---|---|---|---|---|
| dev | <your-dev-catalog> | dev | <your-dev-workspace-url> | `mode: development` — resources prefixed `[dev username]`, schedules paused |
| prod | <your-prod-catalog> | prod | <your-prod-workspace-url> | `mode: production` — requires manual approval gate in ADO |

## Workspace deployment paths

- **dev:** `/Workspace/Users/${workspace.current_user.userName}/dev/.bundle/databricks_sdp_dab/` (per-developer isolation)
- **prod:** `/Workspace/Shared/.bundle/databricks_sdp_dab/prod/` (team-shared, deployed by service principal)

## Azure resources

| Resource | Name | Resource Group |
|---|---|---|
| Dev Databricks workspace | databricks-dev | <your-dev-resource-group> |
| Dev ADLS Gen2 | <your-dev-adls> | <your-dev-resource-group> |
| Dev Access Connector | <your-dev-access-connector> | <your-dev-resource-group> |
| Prod Databricks workspace | databricks-prod | <your-prod-resource-group> |
| Prod Access Connector | <your-prod-access-connector> | <your-prod-resource-group> |
| Prod ADLS Gen2 | <your-prod-adls> | <your-prod-resource-group> |
| Subscription | — | <your-subscription-id> |

## Unity Catalog

**Dev workspace:**
- **Storage Credential:** `<your-dev-adls>-credential` — backed by `<your-dev-access-connector>` managed identity
- **External Location:** `<your-dev-adls>-landing` → `abfss://landing@<your-dev-adls>.dfs.core.windows.net/`

**Prod workspace:**
- **Storage Credential:** `<your-prod-adls>-credential` — backed by `<your-prod-access-connector>` managed identity
- **External Location:** `<your-prod-adls>-landing` → `abfss://landing@<your-prod-adls>.dfs.core.windows.net/`

## Service principal

- **Name:** `sp-databricks-sdp-cicd`
- **App ID:** `<your-sp-app-id>`
- **Auth method:** Azure client secret (OAuth M2M)
- **RBAC:** Contributor on `<your-dev-resource-group>` and `<your-prod-resource-group>`
- **Prod `run_as`:** pipeline executes as this SP in production

## CI/CD (Azure DevOps)

- ADO project: `<your-ado-org>/<your-ado-project>`, pipeline: `databricks-sdp-dab` (ID: 2)
- **Auth:** Service principal via `ARM_CLIENT_ID`, `ARM_CLIENT_SECRET`, `ARM_TENANT_ID`
- PR to `dev` → ValidateDev (validate only, no deploy)
- PR to `main` → ValidateProd (validate only, no deploy)
- Merge to `dev` → DeployDev → RunDev
- Merge to `main` → DeployProd (requires manual approval on `databricks-prod` environment)
- Variable group `databricks-sdp-dev` → `DATABRICKS_HOST`, `ARM_CLIENT_ID`, `ARM_CLIENT_SECRET`, `ARM_TENANT_ID`
- Variable group `databricks-sdp-prod` → `DATABRICKS_HOST`, `ARM_CLIENT_ID`, `ARM_CLIENT_SECRET`, `ARM_TENANT_ID`

## Git branching model

```
feature/xxx  →  PR to dev  →  PR to main
                    ↓              ↓
               Deploy dev     Deploy prod (approval gate)
```

- `main` and `dev` are protected — no direct pushes, PRs only
- Feature branches are created from `dev`

## Code style rules

**Comments**
- Only add a comment when the logic is non-obvious — explain *why*, never *what*
- Do not add docstrings to functions whose purpose is clear from the name and signature
- Do not add inline comments that restate what the next line of code does
- Do not add section dividers, TODO stubs, or boilerplate headers to files you modify

**Deployment hygiene**
- Before suggesting or running `databricks bundle deploy`, verify that `sync.exclude` in `databricks.yml` covers all non-runtime paths
- Only these paths belong in the deployed workspace: `src/`, `resources/`, `databricks.yml`, `pyproject.toml`, `uv.lock`
- Everything else (`.azure`, `.vscode`, `.git`, `tests`, `fixtures`, `scripts`, `data`, `explorations`, `CLAUDE.md`, `README.md`, `.claude`) must be excluded
- If a new top-level directory is created, add it to `sync.exclude` before deploying

## Known gotchas

- Use `_metadata.file_path` instead of `input_file_name()` — Unity Catalog does not support `input_file_name()`
- `sync.exclude` in `databricks.yml` keeps `.azure`, `.vscode`, `scripts`, `tests`, docs out of the workspace

## Known gotchas (CI/CD)

- Azure Databricks uses `ARM_CLIENT_ID`/`ARM_CLIENT_SECRET`/`ARM_TENANT_ID` (not `DATABRICKS_CLIENT_ID`/`DATABRICKS_CLIENT_SECRET`)
- Git Bash on Windows converts `/subscriptions/...` paths — use `MSYS_NO_PATHCONV=1` prefix

## What stays out of git

- `data/` — upload via `scripts/upload_sample_data.sh`
- `*.ipynb` — managed in Databricks workspace
- `explorations/` — local dev work
- `.databricks/`, `build/`, `dist/`
