DEFINE DYNAMIC TABLE {{ database }}.{{ layer }}_MART.MART_MONTHLY_SALES
    TARGET_LAG = '{{ mart_target_lag }}'
    WAREHOUSE = {{ refresh_warehouse }}
    REFRESH_MODE = INCREMENTAL
    INITIALIZE = ON_CREATE
    COMMENT = 'Monthly order count and sales measures by customer segment and nation'
AS
SELECT CAST(DATE_TRUNC('MONTH', orders.ORDER_DATE) AS DATE) AS ORDER_MONTH,
    customer.MARKET_SEGMENT,
    customer.NATION_NAME,
    COUNT(*) AS ORDER_COUNT,
    SUM(orders.LINE_COUNT) AS LINE_COUNT,
    SUM(orders.UNITS) AS UNITS,
    SUM(orders.GROSS_SALES) AS GROSS_SALES,
    SUM(orders.DISCOUNT_AMOUNT) AS DISCOUNT_AMOUNT,
    SUM(orders.NET_SALES) AS NET_SALES,
    SUM(orders.TAX_AMOUNT) AS TAX_AMOUNT
FROM {{ database }}.{{ layer }}_FACT.FCT_ORDERS AS orders
INNER JOIN {{ database }}.{{ layer }}_DIM.DIM_CUSTOMER AS customer
    ON orders.CUSTOMER_ID = customer.CUSTOMER_ID
GROUP BY 1, 2, 3;
