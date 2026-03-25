# databricks-sdp-dab

Production-grade Databricks Asset Bundle (DAB) implementing a **medallion pipeline** (Bronze / Silver / Gold) using **Lakeflow Spark Declarative Pipelines (SDP)** on Azure Databricks.

Ingests sales order CSVs from ADLS Gen2, processes them through three layers, and serves aggregated metrics via Unity Catalog — all deployed and managed through CI/CD.

## Architecture

```
ADLS Gen2 (landing/)
    |
    v
Auto Loader (cloudFiles)
    |
    v
orders_bronze         @dp.table               Streaming table - raw CSV, no transforms
    |
    v
orders_silver         @dp.table               Streaming table - cleansed, validated, typed
    |
    +---> daily_revenue_gold    @dp.materialized_view   Revenue + order count per day
    |
    +---> product_revenue_gold  @dp.materialized_view   Revenue + units sold per product
```

### Layer Details

| Layer | Table | Type | Description |
|---|---|---|---|
| Bronze | `orders_bronze` | Streaming table | Raw CSV ingestion via Auto Loader. Adds `_ingested_at` and `_source_file` metadata. |
| Silver | `orders_silver` | Streaming table | Deduplicates by `order_id`, filters cancelled orders, casts types, computes `revenue`. Enforces data quality via `@dp.expect_or_drop`. |
| Gold | `daily_revenue_gold` | Materialized view | Daily `total_revenue` and `order_count`, grouped by `order_date`. |
| Gold | `product_revenue_gold` | Materialized view | Lifetime `total_revenue`, `total_units_sold`, and `order_count` per product. |

### Data Quality Rules (Silver)

| Rule | Policy | Expression |
|---|---|---|
| `valid_order_id` | Drop | `order_id IS NOT NULL` |
| `valid_quantity` | Drop | `quantity > 0` |
| `valid_unit_price` | Drop | `unit_price > 0` |
| `valid_status` | Drop | `status IS NOT NULL` |

## Project Structure

```
databricks-sdp-dab/
├── .azure/
│   └── pipeline.yml                          # Azure DevOps CI/CD pipeline
├── resources/
│   └── databricks_sdp_dab_etl.pipeline.yml   # DLT pipeline definition (serverless, Unity Catalog)
├── src/databricks_sdp_dab_etl/transformations/
│   ├── bronze.py                             # Auto Loader ingestion
│   ├── silver.py                             # Cleansing + validation
│   └── gold.py                               # Aggregations
├── tests/
│   ├── conftest.py                           # Pytest fixtures (Databricks Connect)
│   ├── test_silver.py                        # 12 tests for silver layer
│   └── test_gold.py                          # 9 tests for gold layer
├── fixtures/
│   └── orders.csv                            # Sample test data
├── scripts/
│   └── upload_sample_data.sh                 # Upload CSVs to ADLS landing zone
├── databricks.yml                            # Bundle config (targets, variables)
├── pyproject.toml                            # Python project metadata
└── uv.lock                                   # Dependency lock file
```

## Tech Stack

| Component | Technology |
|---|---|
| Pipeline framework | Lakeflow Spark Declarative Pipelines (SDP) |
| Compute | Serverless |
| Catalog | Unity Catalog |
| Storage | ADLS Gen2 |
| Ingestion | Auto Loader (cloudFiles) |
| Deployment | Databricks Asset Bundles (DAB) |
| CI/CD | Azure DevOps Pipelines |
| Auth | Azure Service Principal (OAuth M2M) |
| Testing | pytest + Databricks Connect |
| Package manager | uv |

## CI/CD Pipeline

```
feature/xxx  -->  PR to dev  -->  PR to main
                      |               |
                ValidateDev     ValidateProd
                      |               |
                 (merge)          (merge)
                      |               |
                DeployDev        DeployProd (approval gate)
                      |
                  RunDev
```

| Trigger | Stage | Action |
|---|---|---|
| PR to `dev` | ValidateDev | `databricks bundle validate --target dev` |
| PR to `main` | ValidateProd | `databricks bundle validate --target prod` |
| Merge to `dev` | DeployDev + RunDev | Deploy and run the pipeline on dev workspace |
| Merge to `main` | DeployProd | Deploy to prod (manual approval required) |

Authentication uses a **service principal** with `ARM_CLIENT_ID`, `ARM_CLIENT_SECRET`, and `ARM_TENANT_ID` stored in ADO variable groups.

## Targets

| Target | Catalog | Schema | Workspace Path | Mode |
|---|---|---|---|---|
| `dev` | `<your-dev-catalog>` | `dev` | `/Workspace/Shared/.bundle/databricks_sdp_dab/dev/` | Default |
| `prod` | `<your-prod-catalog>` | `prod` | `/Workspace/Shared/.bundle/databricks_sdp_dab/prod/` | Production (`run_as` SP) |

## Prerequisites

### Azure Resources
- 2 Databricks workspaces (dev + prod) with Unity Catalog enabled
- 2 ADLS Gen2 storage accounts with a `landing` container
- 2 Databricks Access Connectors with `Storage Blob Data Contributor` on their respective ADLS accounts
- Unity Catalog Storage Credentials and External Locations configured in both workspaces

### Service Principal
- Azure AD App Registration with client secret
- `Contributor` role on both workspace resource groups
- Added to both Databricks workspaces with `workspace-access` and `databricks-sql-access` entitlements
- Unity Catalog grants: `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE`, `CREATE MATERIALIZED VIEW`, `READ FILES`

### Azure DevOps
- Pipeline connected to the repository
- Variable groups `databricks-sdp-dev` and `databricks-sdp-prod` with: `DATABRICKS_HOST`, `ARM_CLIENT_ID`, `ARM_CLIENT_SECRET`, `ARM_TENANT_ID`
- `databricks-prod` environment with approval gate

## Getting Started

### 1. Clone and install dependencies

```bash
git clone <repo-url>
cd databricks-sdp-dab
uv sync --dev
```

### 2. Configure Databricks CLI

```bash
databricks configure --profile dev
```

### 3. Upload sample data to ADLS

```bash
bash scripts/upload_sample_data.sh dev
```

### 4. Validate and deploy

```bash
databricks bundle validate --target dev
databricks bundle deploy --target dev
databricks bundle run databricks_sdp_dab_etl --target dev
```

### 5. Run tests

```bash
uv run pytest
```

Tests run against a remote Databricks cluster via Databricks Connect (serverless compute).

## Key Design Decisions

- **`@dp.table` for Bronze/Silver**: Streaming tables process data incrementally via Auto Loader — only new files are ingested on each run.
- **`@dp.materialized_view` for Gold**: Aggregations are fully recomputed on each run to always reflect the correct state of upstream data.
- **`_metadata.file_path` over `input_file_name()`**: Unity Catalog does not support `input_file_name()`.
- **No `mode: development` on shared dev**: The dev target is CI/CD-owned under `/Workspace/Shared/`, not per-developer isolation.
- **Service principal for CI/CD**: Both dev and prod deployments use SP auth (`azure-client-secret`), not personal PATs.
- **Deploy-only for prod**: CI/CD deploys to prod but does not auto-run the pipeline — runs are triggered manually or by schedule.

## License

This project is provided as a reference implementation. Use and modify freely.
