# TPC-H sales pipeline in Snowflake

The [raw load scripts](../ingestion/raw/) copy January 1995 orders, their line items and customers, and the nation lookup from `SNOWFLAKE_SAMPLE_DATA.TPCH_SF1` into `DCM_TPCH.RAW`. Each script loads one source table and enables change tracking. DEV and PROD share this demo source snapshot and use the existing `COMPUTE_WH`.

| Layer | DEV | PROD | Grain and responsibility |
| --- | --- | --- | --- |
| Raw | `DCM_TPCH.RAW` | `DCM_TPCH.RAW` | Native copies that preserve source column names and grain |
| [Bronze](../sources/definitions/bronze/) | `DBT_TESTER.SHUBHAM` | `PROD_BRONZE.SALES` | One source-aligned dynamic table per raw table |
| [Staging](../sources/definitions/staging/) | `DBT_TESTER.SHUBHAM` | `PROD_SILVER.SALES` | One `STG_*.sql` per source to rename, type and clean fields |
| [Intermediate](../sources/definitions/int/) | `DBT_TESTER.SHUBHAM` | `PROD_SILVER.SALES` | Calculate sales and tax per order line, then sum to one row per order |
| [Fact](../sources/definitions/fact/) and [dimension](../sources/definitions/dim/) | `DBT_TESTER.SHUBHAM` | `PROD_GOLD.SALES` | One row per order in `FCT_ORDERS` and one current row per customer in `DIM_CUSTOMER` |
| [Mart](../sources/definitions/mart/) | `DBT_TESTER.SHUBHAM` | `PROD_MART.SALES` | One row per month, segment and nation with order counts, units and sales |

The fact retains the source order header total. The mart uses line measures. `NET_SALES` is the extended price after discount and before tax. Net sales are rounded per line. If the customer segment or nation changes, historical order totals move to the current group on refresh.

## First deployment

1. In Snowsight, run all statements in [`ingestion/01_setup.sql`](../ingestion/01_setup.sql) as `ACCOUNTADMIN`. It creates the `DCM_TPCH` database and its `RAW` schema, sets up the schemas inside the existing layer databases, and provisions the scoped `DCM_TPCH_CI` role and GitHub service user if needed. It reuses `SYSADMIN` for DEV and `COMPUTE_WH` for both targets.
2. Run [`orders.sql`](../ingestion/raw/orders.sql) first. Then run [`lineitem.sql`](../ingestion/raw/lineitem.sql), [`customer.sql`](../ingestion/raw/customer.sql) and [`nation.sql`](../ingestion/raw/nation.sql). The scripts preserve existing raw tables created by an earlier load. Complete all four loads before planning DCM.
3. Open [`manifest.yml`](../manifest.yml) in Snowsight with `SYSADMIN` and `COMPUTE_WH`. Select **DEV**, run **Plan**, review the thirteen dynamic table definitions, then choose **Deploy**. If prompted, create `DBT_TESTER.SHUBHAM.TPCH_SALES_PIPELINE` as `SYSADMIN`.
4. In GitHub, open **Settings → Secrets and variables → Actions**, verify Actions is enabled, and add the repository secret `SNOWFLAKE_ACCOUNT` in `ORG-ACCOUNT` format. Snowsight returns the value from `SELECT CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME();`. The deployment identity trusts this repo's `main` branch via GitHub OIDC.
5. Merge the reviewed PR into `main` and check **TPC-H sales DCM** in GitHub Actions. You can also run the workflow manually from `main` after setup. Check the mart in Snowsight.

```sql
SELECT * FROM PROD_MART.SALES.MART_MONTHLY_SALES
ORDER BY ORDER_MONTH, MARKET_SEGMENT, NATION_NAME;

SHOW DYNAMIC TABLES IN SCHEMA PROD_MART.SALES;
```

Use `DBT_TESTER.SHUBHAM.MART_MONTHLY_SALES` for the DEV result. The new layout uses its own DCM project objects. If an earlier version was deployed under `DCM_TPCH.DEV_PROJECTS` or `DCM_TPCH.PROD_PROJECTS`, that deployment stays separate.

## Code releases and data refreshes

GitHub runs fixture tests on PRs. A merge to `main` reruns the tests, plans the merged revision as the scoped service user, blocks DROP operations, deploys the PROD definitions, and checks the fact, dimension and mart in Snowflake.

Snowflake refreshes the dynamic table graph when the raw snapshot changes. The mart has a one-hour freshness target. Its dependencies use `DOWNSTREAM`, so they refresh to meet the mart's target. The demo snapshot is static until updated in the local raw tables.
