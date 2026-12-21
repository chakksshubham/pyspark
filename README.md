# PySpark Practice Repository

A collection of PySpark notebooks and scripts covering Apache Spark fundamentals, DataFrame operations, transformations, aggregations, joins, and a TPCH analytics example.

## Snowflake DCM project

Build a TPC-H sales pipeline with native Snowflake dynamic tables and deploy model changes on GitHub merges. See the [pipeline, first deployment, and CI/CD guide](docs/snowflake-dcm.md).

## Topics

- Big data and Apache Hadoop/Spark introduction
- SparkSession and Spark execution model
- DataFrames, tables, RDDs, SQL, and data types
- Column transformations and user-defined functions (UDFs)
- Filters, aggregations, joins, and window operations
- TPCH data flattening and business metric calculations

## Repository Layout

- `big data intro/` - Big data, Hadoop, and Apache Spark concepts
- `spark intro/` - SparkSession setup and core Spark APIs
- `spark transformations/` - DataFrame transformations, UDFs, aggregations, and joins
- `tpch/` - TPCH flattened reporting dataset and business requirements
- `welcome.py` - Small Spark DataFrame smoke-test example

## Prerequisites

- Python 3
- Apache Spark
- Java (required by Spark)
- PySpark and pandas
- Jupyter Notebook or JupyterLab

Install the Python packages:

```bash
pip install pyspark pandas jupyter
```

## Quick Start

Clone the repository and open a notebook:

```bash
git clone https://github.com/chakksshubham/pyspark.git
cd pyspark
jupyter notebook
```

Run the smoke-test script:

```bash
python welcome.py
```

The script creates a local Spark session, converts a pandas DataFrame to a Spark DataFrame, and prints the first rows.

Run an existing session example:

```bash
python "spark intro/1. creating spark session.py"
```

## TPCH Example

The script in `tpch/flattened_tpch_cx.py` reads TPCH tables from the Databricks `samples.tpch` catalog, joins the source datasets, calculates sales and profitability metrics, and builds a flattened analytics view.

Run it in a Spark environment that provides the `samples.tpch` tables:

```bash
python tpch/flattened_tpch_cx.py
```

## Learning Resources

- [Apache Spark Documentation](https://spark.apache.org/docs/latest/api/python/)
- [PySpark SQL Functions](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/functions.html)
- [TPCH Documentation](https://www.tpc.org/tpch/)
