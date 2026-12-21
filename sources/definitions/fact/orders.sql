DEFINE DYNAMIC TABLE {{ database }}.{{ layer }}_FACT.FCT_ORDERS
    TARGET_LAG = DOWNSTREAM
    WAREHOUSE = {{ refresh_warehouse }}
    REFRESH_MODE = INCREMENTAL
    INITIALIZE = ON_CREATE
    COMMENT = 'One row per order with customer key, source header total and derived line measures'
AS
SELECT orders.ORDER_ID, orders.CUSTOMER_ID, orders.ORDER_DATE, orders.ORDER_STATUS,
    orders.HEADER_TOTAL,
    COALESCE(lines.LINE_COUNT, 0) AS LINE_COUNT,
    COALESCE(lines.UNITS, 0) AS UNITS,
    COALESCE(lines.GROSS_SALES, 0) AS GROSS_SALES,
    COALESCE(lines.DISCOUNT_AMOUNT, 0) AS DISCOUNT_AMOUNT,
    COALESCE(lines.NET_SALES, 0) AS NET_SALES,
    COALESCE(lines.TAX_AMOUNT, 0) AS TAX_AMOUNT
FROM {{ database }}.{{ layer }}_STAGING.STG_ORDERS AS orders
LEFT JOIN {{ database }}.{{ layer }}_INT.INT_ORDER_TOTALS AS lines
    ON orders.ORDER_ID = lines.ORDER_ID;
