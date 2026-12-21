-- Execute after each deployment with the target layer (DEV or PROD).
EXECUTE IMMEDIATE $$
DECLARE
    failures NUMBER;
    bad_fact EXCEPTION (-20001, 'Orders do not match source grain or contain invalid sales amounts');
    bad_customer EXCEPTION (-20002, 'Customer keys are duplicated, missing, or have missing attributes');
    bad_mart EXCEPTION (-20003, 'Monthly mart does not reconcile to the fact and dimension');
BEGIN
    SELECT IFF(COUNT(*) = 0 OR COUNT(*) <> COUNT(DISTINCT ORDER_ID)
            OR COUNT(*) <> (SELECT COUNT(*) FROM DCM_TPCH.RAW.ORDERS), 1, 0)
        + COALESCE(COUNT_IF(ORDER_DATE IS NULL OR CUSTOMER_ID IS NULL OR LINE_COUNT = 0
            OR NET_SALES < 0 OR NET_SALES IS DISTINCT FROM GROSS_SALES - DISCOUNT_AMOUNT), 0)
    INTO :failures
    FROM DCM_TPCH.{{ layer }}_FACT.FCT_ORDERS;
    IF (failures > 0) THEN
        RAISE bad_fact;
    END IF;

    SELECT COUNT(*) - COUNT(DISTINCT CUSTOMER_ID)
        + COALESCE(COUNT_IF(NULLIF(MARKET_SEGMENT, '') IS NULL OR NATION_NAME IS NULL), 0)
    INTO :failures
    FROM DCM_TPCH.{{ layer }}_DIM.DIM_CUSTOMER;
    IF (failures > 0) THEN
        RAISE bad_customer;
    END IF;

    SELECT COUNT(*) INTO :failures
    FROM DCM_TPCH.{{ layer }}_FACT.FCT_ORDERS AS orders
    LEFT JOIN DCM_TPCH.{{ layer }}_DIM.DIM_CUSTOMER AS customer
        ON orders.CUSTOMER_ID = customer.CUSTOMER_ID
    WHERE customer.CUSTOMER_ID IS NULL;
    IF (failures > 0) THEN
        RAISE bad_customer;
    END IF;

    WITH expected AS (
        SELECT DATE_TRUNC('MONTH', orders.ORDER_DATE) AS ORDER_MONTH,
            customer.MARKET_SEGMENT, customer.NATION_NAME,
            COUNT(*) AS ORDER_COUNT, SUM(orders.LINE_COUNT) AS LINE_COUNT,
            SUM(orders.NET_SALES) AS NET_SALES
        FROM DCM_TPCH.{{ layer }}_FACT.FCT_ORDERS AS orders
        JOIN DCM_TPCH.{{ layer }}_DIM.DIM_CUSTOMER AS customer
            ON orders.CUSTOMER_ID = customer.CUSTOMER_ID
        GROUP BY 1, 2, 3
    ), actual AS (
        SELECT ORDER_MONTH, MARKET_SEGMENT, NATION_NAME,
            COUNT(*) AS ROWS_PER_KEY, MIN(ORDER_COUNT) AS ORDER_COUNT,
            MIN(LINE_COUNT) AS LINE_COUNT, MIN(NET_SALES) AS NET_SALES
        FROM DCM_TPCH.{{ layer }}_MART.MART_MONTHLY_SALES GROUP BY 1, 2, 3
    )
    SELECT COUNT(*) INTO :failures
    FROM actual
    FULL OUTER JOIN expected USING (ORDER_MONTH, MARKET_SEGMENT, NATION_NAME)
    WHERE actual.ROWS_PER_KEY IS DISTINCT FROM 1
       OR actual.ORDER_COUNT IS DISTINCT FROM expected.ORDER_COUNT
       OR actual.LINE_COUNT IS DISTINCT FROM expected.LINE_COUNT
       OR actual.NET_SALES IS DISTINCT FROM expected.NET_SALES;
    IF (failures > 0) THEN
        RAISE bad_mart;
    END IF;

    RETURN 'TPC-H pipeline smoke tests passed';
END;
$$;
