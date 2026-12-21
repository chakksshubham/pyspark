DEFINE DYNAMIC TABLE {{ database }}.{{ layer }}_DIM.DIM_CUSTOMER
    TARGET_LAG = DOWNSTREAM
    WAREHOUSE = {{ refresh_warehouse }}
    REFRESH_MODE = INCREMENTAL
    INITIALIZE = ON_CREATE
    COMMENT = 'One row per customer with current market segment and country attributes'
AS
SELECT customer.CUSTOMER_ID, customer.CUSTOMER_NAME, customer.MARKET_SEGMENT,
    nation.NATION_NAME
FROM {{ database }}.{{ layer }}_STAGING.STG_CUSTOMER AS customer
LEFT JOIN {{ database }}.{{ layer }}_STAGING.STG_NATION AS nation
    ON customer.NATION_ID = nation.NATION_ID;
