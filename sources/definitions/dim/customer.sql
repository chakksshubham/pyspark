DEFINE DYNAMIC TABLE {{ gold_schema }}.DIM_CUSTOMER
    TARGET_LAG = DOWNSTREAM
    WAREHOUSE = {{ refresh_warehouse }}
    REFRESH_MODE = INCREMENTAL
    INITIALIZE = ON_CREATE
    COMMENT = 'One row per customer with current market segment and country attributes'
AS
SELECT customer.CUSTOMER_ID, customer.CUSTOMER_NAME, customer.MARKET_SEGMENT,
    nation.NATION_NAME
FROM {{ silver_schema }}.STG_CUSTOMER AS customer
LEFT JOIN {{ silver_schema }}.STG_NATION AS nation
    ON customer.NATION_ID = nation.NATION_ID;
