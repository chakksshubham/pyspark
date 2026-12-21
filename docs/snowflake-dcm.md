# TPC-H sales pipeline in Snowflake

This demo uses Snowflake's shared `SNOWFLAKE_SAMPLE_DATA.TPCH_SF1` data. The ingestion script copies January 1995 orders, their line items and customers, and the nation reference table into `DCM_TPCH.RAW`. The local sources have change tracking enabled. The seed is static until someone changes the local raw data.

| Folder | Model and grain | What it does |
| --- | --- | --- |
| [ingestion](../ingestion/) | ORDERS, LINEITEM, CUSTOMER, NATION | Take a small source snapshot and keep source column names |
| [staging](../sources/definitions/staging/) | One dynamic table per source | Rename columns, assign types and clean strings while keeping the source grain |
| [int](../sources/definitions/int/) | `INT_ORDER_LINES` at line grain and `INT_ORDER_TOTALS` at order grain | Calculate discounted sales and tax at line grain, then aggregate before joining to the order header |
| [fact](../sources/definitions/fact/) | `FCT_ORDERS`, one row per order | Join order headers to line totals. An order header can arrive before its lines |
| [dim](../sources/definitions/dim/) | `DIM_CUSTOMER`, one row per customer | Add customer segment and nation using Type 1 behavior |
| [mart](../sources/definitions/mart/) | `MART_MONTHLY_SALES`, one row per month, segment and nation | Aggregate order counts, lines, units, gross sales, discounts, net sales and tax |

Each fact keeps the source header total as its own field. The mart uses the derived line measures. `NET_SALES` is the extended price after the line discount and before tax. Net sales are rounded at line grain, and tax is calculated from that rounded amount. If the customer's segment or nation changes, historical order totals move to the customer's current grouping on refresh.

## First deployment

1. In the Snowflake Git workspace, switch to the branch that contains this project. Run all statements in [01_setup.sql](../ingestion/01_setup.sql) as `ACCOUNTADMIN`, then run all statements in [02_load_tpch.sql](../ingestion/02_load_tpch.sql). The second script returns row counts for the four sources.
2. To try DEV first, use the `DCM_TPCH_DEV` role and `DCM_TPCH_WH` warehouse. Have your Snowflake administrator assign you the role if it isn't in your role selector. Open [manifest.yml](../manifest.yml), select `DEV`, run **Plan**, review the nine dynamic tables, then choose **Deploy**. The first deployment creates the DEV DCM object if needed. If prompted to create it separately, create `DCM_TPCH.DEV_PROJECTS.SALES_PIPELINE` with the DEV role.
3. In GitHub, open **Settings → Secrets and variables → Actions** and add the repository secret `SNOWFLAKE_ACCOUNT` with the Snowflake account identifier in `ORG-ACCOUNT` format. Obtain it from `SELECT CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME();` in Snowsight. The workflow's Snowflake service user uses GitHub OIDC and accepts an identity from this repository's `main` ref.
4. Check that GitHub Actions is enabled, review the PR and merge into this repository's `main`. Open the **TPC-H sales DCM** workflow in **Actions** and review both jobs. The merge is the first PROD deployment. If you set up Snowflake after your first merge, rerun the workflow from `main`.
5. Check the mart and the refresh configuration in Snowsight:

```sql
SELECT * FROM DCM_TPCH.PROD_MART.MART_MONTHLY_SALES
ORDER BY ORDER_MONTH, MARKET_SEGMENT, NATION_NAME;

SHOW DYNAMIC TABLES IN DATABASE DCM_TPCH;
```

Replace `PROD_MART` with `DEV_MART` to look at your DEV deployment. DEV and PROD have separate model schemas and DCM objects and share the demo source snapshot and an X-Small warehouse.

## Normal development and deployment

- **Open or update a PR.** GitHub executes the model queries against an in-memory fixture. The test covers both target configurations, grain, the order-to-line rollup, missing order lines, segmentation and pricing. This job uses no Snowflake credential.
- **Merge into main.** GitHub reruns the tests, authenticates as the scoped Snowflake service user, plans the exact merged revision and blocks DROP operations. DCM deploys the definitions for `PROD` and Snowflake runs the data checks for unique orders and customers, relationships and mart reconciliation. The workflow also supports an explicit retry from `main`. A smoke test failure fails the workflow after deployment. A revert merged into `main` can restore a prior definition when its plan passes.
- **Change the raw data.** Snowflake refreshes the graph independently of GitHub. The mart has a one-hour freshness target. Its dependencies use `DOWNSTREAM`, so they refresh as part of meeting the mart's target. A target lag is a freshness goal, so observe actual refresh results in Snowsight. Source ingestion and the one-time setup scripts are outside DCM.

The one-time scripts create demo account objects and consume warehouse compute to seed the sources. The warehouse suspends after 60 seconds idle.
