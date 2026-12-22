import re
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb
import yaml
from jinja2 import Environment, StrictUndefined

ROOT = Path(__file__).resolve().parents[1]
DEFINITION = re.compile(
    r"^DEFINE DYNAMIC TABLE ([\w.]+)\s+(.*?)^AS\s+((?:SELECT|WITH)\b.*?);",
    re.MULTILINE | re.DOTALL,
)
LAYERS = ("bronze", "staging", "int", "fact", "dim", "mart")


class SalesPipelineTest(unittest.TestCase):
    def test_orders_do_not_fan_out_and_sales_use_line_grain_rounding(self):
        manifest = yaml.safe_load((ROOT / "manifest.yml").read_text())
        templating = manifest["templating"]
        jinja = Environment(undefined=StrictUndefined)

        for target in manifest["targets"].values():
            config = templating["configurations"][target["templating_config"]]
            variables = templating["defaults"] | config
            with self.subTest(target=target["templating_config"]), duckdb.connect() as db:
                schemas = set(variables[key] for key in (
                    "raw_schema", "bronze_schema", "silver_schema", "gold_schema", "mart_schema"
                ))
                for database in sorted({schema.split(".")[0] for schema in schemas}):
                    db.execute(f"ATTACH ':memory:' AS {database}")
                for schema in sorted(schemas):
                    db.execute(f"CREATE SCHEMA {schema}")
                db.execute("""
                    CREATE TABLE DCM_TPCH.RAW.ORDERS AS SELECT * FROM (VALUES
                        (1, 10, ' O ', 121.34, DATE '1995-01-02'),
                        (2, 10, 'F', 0.00, DATE '1995-01-31'),
                        (3, 20, 'F', 11.00, DATE '1995-02-02')
                    ) AS s(O_ORDERKEY, O_CUSTKEY, O_ORDERSTATUS, O_TOTALPRICE, O_ORDERDATE);
                    CREATE TABLE DCM_TPCH.RAW.LINEITEM AS SELECT * FROM (VALUES
                        (1, 1, 2, 100.00, 0.10, 0.05),
                        (1, 2, 1, 25.00, 0.01, 0.08),
                        (3, 1, 1, 10.00, 0.00, 0.10)
                    ) AS s(L_ORDERKEY, L_LINENUMBER, L_QUANTITY, L_EXTENDEDPRICE, L_DISCOUNT, L_TAX);
                    CREATE TABLE DCM_TPCH.RAW.CUSTOMER AS SELECT * FROM (VALUES
                        (10, ' Alice ', 1, ' building '), (20, 'Bob', 2, 'AUTOMOBILE')
                    ) AS s(C_CUSTKEY, C_NAME, C_NATIONKEY, C_MKTSEGMENT);
                    CREATE TABLE DCM_TPCH.RAW.NATION AS SELECT * FROM (VALUES
                        (1, ' CANADA '), (2, 'GERMANY')
                    ) AS s(N_NATIONKEY, N_NAME);
                """)

                model_count = 0
                for layer in LAYERS:
                    for path in sorted((ROOT / "sources/definitions" / layer).glob("*.sql")):
                        sql = jinja.from_string(path.read_text()).render(variables)
                        definitions = DEFINITION.findall(sql)
                        self.assertEqual(len(definitions), sql.count("DEFINE DYNAMIC TABLE"), path)
                        for name, options, query in definitions:
                            self.assertIn("REFRESH_MODE = INCREMENTAL", options)
                            self.assertIn("WAREHOUSE = COMPUTE_WH", options)
                            placement = {
                                "bronze": "bronze_schema", "staging": "silver_schema",
                                "int": "silver_schema", "fact": "gold_schema",
                                "dim": "gold_schema", "mart": "mart_schema",
                            }
                            self.assertTrue(name.startswith(variables[placement[layer]] + "."), name)
                            lag = "'1 hour'" if layer == "mart" else "DOWNSTREAM"
                            self.assertIn(f"TARGET_LAG = {lag}", options)
                            db.execute(f"CREATE VIEW {name} AS {query}")
                            model_count += 1
                self.assertEqual(model_count, 13)

                gold_schema = variables["gold_schema"]
                facts = db.execute(f"""
                    SELECT ORDER_ID, ORDER_STATUS, HEADER_TOTAL, LINE_COUNT, NET_SALES
                    FROM {gold_schema}.FCT_ORDERS ORDER BY ORDER_ID
                """).fetchall()
                self.assertEqual(facts, [
                    (1, "O", Decimal("121.34"), 2, Decimal("114.75")),
                    (2, "F", Decimal("0.00"), 0, Decimal("0.00")),
                    (3, "F", Decimal("11.00"), 1, Decimal("10.00")),
                ])

                mart_schema = variables["mart_schema"]
                mart = db.execute(f"""
                    SELECT ORDER_MONTH, MARKET_SEGMENT, NATION_NAME, ORDER_COUNT, LINE_COUNT,
                        DISCOUNT_AMOUNT, NET_SALES, TAX_AMOUNT
                    FROM {mart_schema}.MART_MONTHLY_SALES ORDER BY ORDER_MONTH
                """).fetchall()
                self.assertEqual(mart, [
                    (date(1995, 1, 1), "BUILDING", "CANADA", 2, 2,
                     Decimal("10.25"), Decimal("114.75"), Decimal("6.48")),
                    (date(1995, 2, 1), "AUTOMOBILE", "GERMANY", 1, 1,
                     Decimal("0.00"), Decimal("10.00"), Decimal("1.00")),
                ])


if __name__ == "__main__":
    unittest.main()
