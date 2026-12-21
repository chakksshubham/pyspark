
ü
(spark intro/1. creating spark session.py£# the files informs about creating a spark session

from pyspark.sql import SparkSession

if __name__ == "__main__":
    # create a spark session

    spark = SparkSession.builder \
        .appName("My first spark session") \
        .master("local[*]") \
        .getOrCreate()
    
    # it is a singleton object and each app can have only one active spark session 
    # because it is driver and we cannot have more than 1
    # builder method gives us a builder object which we can use to configure the spark session
    # appName method is used to set the name of the application

    # DO
    # THE
    # TRANSFORMATIONS
    # HERE
    print('Spark session created successfully')
    config = spark.sparkContext.getConf().getAll()  # get all the configurations of the spark session
    for key, value in config:
        print('{}: {}'.format(key, value))
    # print the configurations of the spark session
    print('The spark version is {}'.format(spark.version))  # print the version of the spark session


    spark.stop()  # stop the spark session*
Â¤Ù 4c39a88e19861cd9f166a5032c383aad
ÊI
tpch/flattened_tpch_cx.py€Ifrom pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import *

def columnPrefixRemove(dataframe,prefix_raw):
    '''
    This function takes dataframe and col prefix to normalize the column names and returns a new df
    '''
    prefix = prefix_raw + '_'
    columns = dataframe.columns
    renamed_cols = [i[len(prefix):]for i in columns if i.startswith(prefix)]
    return dataframe.toDF(*renamed_cols)
    # we dont need to register this function as Spark UDF as this a dataframe level transformation and not a row and column wise transformations

if __name__ == '__main__':

    spark = (
        SparkSession.builder
                    .appName('tpchFlattenedView')
                    .getOrCreate()
    )

    # Loading required datasets
    
    customer_df = (
        spark.read.table('samples.tpch.customer')
    )

    order_df = (
        spark.read.table('samples.tpch.orders')
    )

    lineitem_df = (
        spark.read.table('samples.tpch.lineitem')
    )

    part_df = (
        spark.read.table('samples.tpch.part')
    )

    supplier_df = (
        spark.read.table('samples.tpch.supplier')
    )

    region_df = (
        spark.read.table('samples.tpch.region')
    )

    nation_df = (
        spark.read.table('samples.tpch.nation')
    )

    # Since all the columns in the dataframes has a prefix of the table name we would want to write a function to remove those
    
    customerDF = columnPrefixRemove(customer_df, 'c')
    orderDF = columnPrefixRemove(order_df, 'o')
    lineitemDF = columnPrefixRemove(lineitem_df, 'l')
    partDF = columnPrefixRemove(part_df, 'p')
    supplierDF = columnPrefixRemove(supplier_df, 's')
    regionDF = columnPrefixRemove(region_df, 'r')
    nationDF = columnPrefixRemove(nation_df, 'n')

    #########################################################################################################################################################
    # CREATING CONSOLIDATED COUNTRY_DF FROM REGION AND NATION
    #########################################################################################################################################################

    # Assign aliases to DataFrames as we have same column names in both the dataframes
    aliasnationDF = nationDF.alias("nation")
    aliasregionDF = regionDF.alias("region")

    join_expr = aliasnationDF.regionkey == aliasregionDF.regionkey
    join_type = 'inner'

    countryDF = aliasnationDF.join(
        broadcast(aliasregionDF),
        join_expr,
        join_type
    ).select(
        col("nation.nationkey"),               
        col("region.regionkey").alias("regionKey"),  
        col("nation.name").alias("nationname"),      
        col("region.name").alias("regionname")      
    )

    #########################################################################################################################################################
    # STAGING FLATTENED VIEW
    #########################################################################################################################################################
    
    # repartitioning large tables to optimize join operation
    lineitemDF = lineitemDF.repartition("orderkey")
    orderDF = orderDF.repartition("orderkey")

    # aliasing for join ease
    aliascustomerDF = customerDF.alias('customer')
    aliasorderDF = orderDF.alias('order')
    aliaslineitemDF = lineitemDF.alias('lineitem')
    aliaspartDF = partDF.alias('part')
    aliassupplierDF = supplierDF.alias('supplier')
    aliascountryDF = countryDF.alias('country')

    # Calculate max year of orders to take only last 2 years of data for reporting purposes
    max_order_date = lineitemDF.agg(
        max(year(col('receiptdate'))).alias('max_year')
    ).collect()[0]['max_year']

    # Create stg1 dataset for all joining operations

    stg1_orders = aliaslineitemDF.filter(
        year(col('receiptdate')) == max_order_date - 2  # Focus on the last 2 years of data
    ).join(
        aliasorderDF,
        aliaslineitemDF.orderkey == aliasorderDF.orderkey,
        'inner'
    ).join(
        aliassupplierDF,
        aliaslineitemDF.suppkey == aliassupplierDF.suppkey,
        'right'
    ).join(
        aliaspartDF,
        aliaslineitemDF.partkey == aliaspartDF.partkey,
        'right'
    ).join(
        aliascustomerDF,
        aliasorderDF.custkey == aliascustomerDF.custkey,
        'right'
    ).join(
        broadcast(aliascountryDF),
        aliascustomerDF.nationkey == aliascountryDF.nationkey,
        'inner'
    ).select(
        col('customer.custkey').alias('customerKey'),
        col('customer.name').alias('customerName'),
        col('customer.nationkey').alias('customerNationKey'),
        col('country.nationname').alias('customerNation'),  # Customer nation name
        col('country.regionname').alias('customerRegion'),
        col('customer.mktsegment').alias('customerSegment'),
        col('part.partkey').alias('partKey'),
        col('part.name').alias('partName'),
        col('part.mfgr').alias('partManufacturer'),
        col('part.brand').alias('partBrand'),
        col('part.type').alias('partType'),  
        col('supplier.suppkey').alias('supplierKey'),
        col('supplier.name').alias('supplierName'),
        col('supplier.nationkey').alias('supplierNationKey'),
        col('order.orderkey').alias('orderKey'),
        col('order.orderdate').alias('orderDate'),
        col('lineitem.shipdate').alias('shipDate'),
        col('lineitem.commitdate').alias('expectedShipDate'),
        col('lineitem.receiptdate').alias('DeliveryDate'),
        col('order.orderpriority').alias('orderPriority'),
        col('order.orderstatus').alias('orderStatus'),
        col('order.shippriority').alias('shipPriority'),
        round(col('lineitem.quantity'), 2).alias('quantity'), 
        round(col('part.retailprice'), 2).alias('partRetailPrice'),
        round(col('lineitem.extendedprice'), 2).alias('extendedPrice'),
        round(col('lineitem.discount'), 2).alias('discountRate'),
        round(col('lineitem.tax'), 2).alias('taxRate'),
        col('lineitem.returnflag').alias('isReturned')
    )
    stg1_orders.persist()

    # Creating a stg2 dataset to join back with country df for supplier nation

    stg2_orders = stg1_orders.alias('staging').join(
        broadcast(aliascountryDF),
        stg1_orders.supplierNationKey == aliascountryDF.nationkey,
        'inner'
    ).select(
        'staging.*',
        col('country.nationname').alias('supplierNation'),
        col('country.regionname').alias('supplierRegion')
    )

    # Creating a stg3 dataset for all the metric calculations for analytics purposes
    # delayed shiping
    # delayed delivery based on order status taking hypothetical numbers
    # calculate accounting metrics 

    stg3_orders = stg2_orders.withColumn(
        'isDelayedShipping',
        when(
            col('shipDate') > col('expectedShipDate'),
            'true'
        ).otherwise(
            'false'
        )
    ).withColumn( # some hypothetical numbers to evaluate 
        'isDelayedDelivery',
        when(
            (col('orderPriority') == '1-URGENT') & (col('deliveryDate') > date_add(col('shipDate'),30)),
            True
        ).when(
            (col('orderPriority') == '2-HIGH') & (col('deliveryDate') > date_add(col('shipDate'),45)),
            True
        ).when(
            (col('orderPriority') == '3-MEDIUM') & (col('deliveryDate') > date_add(col('shipDate'),60)),
            True
        ).otherwise(
            False
        )
    ).withColumn(
        'discountAmount',
        col('extendedPrice')*col('discountRate')
    ).withColumn(
        'netSaleBeforeTax',
        col('extendedPrice') - col('discountAmount')
    ).withColumn(
        'taxAmount',
        col('netSaleBeforeTax')*col('taxRate')
    ).withColumn(
        'netSaleAfterTax',
        col('netSaleBeforeTax') - col('taxAmount')
    ).withColumn(
        'profit',
        col('netSaleAfterTax') - col('partRetailPrice')
    ).withColumn(
        'profitMarginPercent',
        (col('profit')/col('netSaleAfterTax')) * 100
    )
    stg3_orders.persist()
    
    #########################################################################################################################################################
    # VIZ LAYER FLATTENED VIEW
    #########################################################################################################################################################

    flattened_tpch = stg3_orders.select(
        'customerKey',
        'customerName',
        'customerNation',
        'customerRegion',
        'customerSegment',
        'partType',
        'partName',
        'supplierKey',
        'supplierNation',
        'supplierRegion',
        'orderKey',
        'orderPriority',
        'orderDate',
        'shipDate',
        'expectedShipDate',
        'isDelayedShipping',
        'deliveryDate',
        'isDelayedDelivery',
        'quantity',
        col('partRetailPrice').alias('unitPrice'),
        col('extendedPrice').alias('grossSale'),
        'discountAmount',
        'netSaleBeforeTax',
        'taxAmount',
        'netSaleAfterTax',
        'profit',
        'profitMarginPercent'
    )*
Â¤Ù 6296131474bea75ebb6026f515da4e3e
¯

welcome.pyô# sample intro spark code to check if the pyspark is working

if __name__ == "__main__":
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    import pandas as pd

    # Create a Spark session
    spark = SparkSession.builder \
        .appName("Spark App") \
        .master("local[*]") \
        .getOrCreate()

    # Create a simple DataFrame
    data = {
        "Serial_Id": [1, 2, 3],
        "Name": ["Alice", "Bob", "Cathy"],
        "Id": [101, 102, 103],
        "Age": [23, 25, 22],
        "City": ["New York", "Los Angeles", "Chicago"],
        "Country": ["USA", "USA", "USA"]
    }

    # Create a pandas DataFrame as spark method create dataframe only takes pandas df or list or tuple not
    df=pd.DataFrame(data)

    #convrting to spark df for parallel processing
    spark_df = spark.createDataFrame(df, ["Serial_Id","Name", "Id", "Age", "City", "Country"])

    # Show the DataFrame
    spark_df.show(5, False)

    # Stop the Spark session
    spark.stop()*
Â¤Ù 65c64f0a092af8ab031eab5fbde46445
B
	README.md	# pyspark*
Â¤Ù b89006b0b5a5519b1165e9a6c70c868d
ý
tpch/tpch_readme.md¹%md

# ðŸ“¦ Real-World Business Problem (Based on TPCH Data)

## ðŸ¢ Scenario
You work for a global supply chain company.  
You are asked to build a reporting dataset that will be used by business analysts to:  
- Track sales performance of parts.  
- Understand supplier efficiency.  
- See customer purchase trends over time.  
- Calculate profitability after discounts and taxes.  
- Analyze regional sales trends.  

You are building this dataset for the analytics team who will then build dashboards and reports on it.

## ðŸŽ¯ Requirements

### 1. Business Metrics to Calculate

| Metric          | Description                                         |
|------------------|-----------------------------------------------------|
| **Gross Sales** | `SUM(lineitem.extendedPrice)`                        |
| **Discount Amount** | `SUM(lineitem.extendedPrice * lineitem.discount)` |
| **Tax Amount**  | `SUM(net sales * lineitem.tax)`                      |
| **Net Sales**   | `SUM(lineitem.extendedPrice - (discount + tax))`       |
| **Profit** | `Net Sales - Unit Price`                           |
| **Profit Margin** | `(Final Revenue - total cost) / Final Revenue`     |
*(Total cost can be assumed from supplier if you want extra difficulty.)*

### 2. Columns to Output
- `orderDate`
- `customerName`
- `customerSegement`
- `supplierName`
- `nationName`
- `regionName`
- `partType`
- `partName`
- `orderPriority`
- `grossSales`
- `discountAmount`
- `taxAmount`
- `netSales`
- `profit`
- `profitMargin`
- `customerRunningRevenue` (running sum per customer by order date)

### 3. Data Modeling Rules
Start from **orders** (primary grain = order line level).  
Join to:
- **customer** (`customerKey`)
- **lineitem** (`orderKey`)
- **part** (`partKey`)
- **supplier** (`supplierKey`)
- **nation** â†’ **region** (`nationKey`, `regionKey`)  

---

## ðŸ›  Technical Requirements

| Requirement        | How                                                   |
|---------------------|-------------------------------------------------------|
| **Joins**          | Multiple joins, proper keys                           |
| **Column transformations** | Compute net sales, tax, etc                    |
| **Window functions** | Running total per customer                          |
| **Aggregations**   | Sum at the order-customer level                        |
| **Filters**        | Year, part type, region                               |

---

## ðŸ§  Design Flow Suggestion

1. Start from **orders**.  
2. Join **customer**.  
3. Join **lineitem**.  
4. Join **part** (for part type filter).  
5. Join **supplier**.  
6. Join **nation + region**.  
7. Apply filters.  
8. Add computed columns.  
9. Add window functions.  
10. Final select.*
Â¤Ù 888659a8697f856f954145e1a574ad46
Ü$
)big data intro/1. intro to big data.ipynb‚${
 "cells": [
  {
   "cell_type": "markdown",
   "id": "1fc5b24e",
   "metadata": {},
   "source": [
    "# Understanding Big Data, Challenges, and the Hadoop Platform\n",
    "\n",
    "## Evolution of Big Data\n",
    "\n",
    "- Initially, data was structured and manageable using traditional systems.\n",
    "- As data formats expanded (JSON, XML, images, videos, documents), traditional RDBMS began to struggle.\n",
    "- This led to the need for classifying data into:\n",
    "  - **Structured:** Follows rows and columns (e.g., relational databases).\n",
    "  - **Semi-structured:** Uses key-value pairs but not strictly tabular (e.g., JSON, XML).\n",
    "  - **Unstructured:** No defined pattern (e.g., PDFs, images, videos, text files).\n",
    "\n",
    "## Problems with Big Data and Their Solutions\n",
    "\n",
    "### The Emerging Big Data Challenges (The 3 Vs):\n",
    "\n",
    "- **Variety:** Different types of data accumulated (structured, semi-structured, unstructured).\n",
    "- **Volume:** Massive size of the data being generated.\n",
    "- **Velocity:** High speed at which data is generated and collected.\n",
    "\n",
    "### Solutions to Big Data Problems\n",
    "\n",
    "#### Monolithic Approach\n",
    "\n",
    "- One large and robust system (e.g., Teradata).\n",
    "- Centralized infrastructure with vast resources (CPU, RAM, storage).\n",
    "\n",
    "**Limitations:**\n",
    "\n",
    "- **Scalability:** Vertical scaling required (adding more powerful hardware).\n",
    "- **Fault Tolerance:** Single point of failure â€” if it crashes, the entire system goes down.\n",
    "- **Cost:** High initial investment, even when not fully needed. Difficult to maintain.\n",
    "\n",
    "#### Distributed Approach\n",
    "\n",
    "- Many smaller systems working together in a cluster.\n",
    "- Each node contributes to storage and processing.\n",
    "\n",
    "**Advantages:**\n",
    "\n",
    "- **Scalability:** Horizontal scaling â€” add more machines to the cluster as needed.\n",
    "- **Fault Tolerance:** Failure of a single node doesnâ€™t affect the whole system.\n",
    "- **Cost-Effective:** Start small, use commodity hardware, rent infrastructure (e.g., cloud services).\n",
    "\n",
    "---\n",
    "\n",
    "## Hadoop Platform\n",
    "\n",
    "- An open-source framework for distributed storage and processing of large datasets.\n",
    "- Designed to address the volume, velocity, and variety of big data.\n",
    "- Uses commodity hardware and enables horizontal scalability.\n",
    "- Key components:\n",
    "  - **HDFS (Hadoop Distributed File System):** For storing big data across multiple machines.\n",
    "  - **MapReduce:** A programming model for processing data in parallel.\n",
    "  - **YARN (Yet Another Resource Negotiator):** Manages computing resources in clusters.\n",
    "\n",
    "---\n",
    "\n",
    "# Broad Classes of Software Types\n",
    "\n",
    "1. System Software\n",
    "- Operating systems and utility programs that manage hardware and software.\n",
    "\n",
    "2. Programming Languages\n",
    "- Tools to write software (e.g., Java, Python, C++).\n",
    "\n",
    "3. Desktop Applications\n",
    "- Standalone software installed on personal computers (e.g., MS Office, Photoshop).\n",
    "\n",
    "4. Data Processing Technologies\n",
    "- Early example: **COBOL** â€” one of the first serious attempts at data processing.\n",
    "- Allowed storing and processing data in files.\n",
    "\n",
    "5. RDBMS (Relational Database Management Systems)\n",
    "- Examples: MySQL, SQL Server, Teradata.\n",
    "- Provided features like:\n",
    "  - SQL for querying.\n",
    "  - Scripting with PL/SQL, T-SQL.\n",
    "  - ODBC and JDBC for programming language interaction.\n",
    "\n",
    "6. Internet-Led Innovations\n",
    "- Led to development of websites and web applications.\n",
    "\n",
    "7. Platform Development\n",
    "- Tools and environments for building and running applications (e.g., Java Platform, .NET).\n",
    "\n",
    "8. Cloud Computing\n",
    "- On-demand delivery of computing resources via the internet (e.g., AWS, Azure, Google Cloud).\n",
    "\n",
    "9. Machine Learning and AI\n",
    "- Advanced techniques to make systems intelligent and data-driven.\n",
    "- Applications in data analysis, prediction, automation, and more.\n"
   ]
  },
  {
   "cell_type": "markdown",
   "id": "e1be3dee",
   "metadata": {},
   "source": []
  }
 ],
 "metadata": {
  "language_info": {
   "name": "python"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
*
Â¤Ù 1099904e0775434927ec661ceb55bfcb
³7
'big data intro/2. intro to hadoop.ipynbÛ6{
 "cells": [
  {
   "cell_type": "markdown",
   "id": "abb9991b",
   "metadata": {},
   "source": [
    "# Hadoop Distributed Platform\n",
    "\n",
    "## Overview\n",
    "\n",
    "- A solution to new data processing problems.\n",
    "- Designed in layers:\n",
    "  - **YARN** â€“ Cluster operating system.\n",
    "  - **HDFS** â€“ Distributed file system.\n",
    "  - **MapReduce** â€“ Distributed computing using Java.\n",
    "\n",
    "- Hadoop was created as an operating system for distributed cluster systems.\n",
    "- Clusters need an OS to manage CPU, memory, and disk â€” Hadoop fulfills this by enabling the use of a cluster as a single large computer.\n",
    "\n",
    "### Key Components\n",
    "\n",
    "#### YARN (Yet Another Resource Negotiator)\n",
    "\n",
    "- Works as a cluster manager for managing distributed clusters and resource allocation.\n",
    "\n",
    "#### HDFS (Hadoop Distributed File System)\n",
    "\n",
    "- Provides distributed storage for large files across cluster storage systems.\n",
    "\n",
    "#### MapReduce\n",
    "\n",
    "- Allows writing processing applications in Java and executing them across clusters in parallel.\n",
    "- You can write the data processing logic as you would for a monolithic system, but Hadoop distributes and parallelizes the execution.\n",
    "\n",
    "---\n",
    "\n",
    "## Hadoop Architecture\n",
    "\n",
    "### Topics to Cover\n",
    "\n",
    "- What is Hadoop and how it works.\n",
    "- Where it originated.\n",
    "- Challenges it faces.\n",
    "- Introduction to Apache Spark and how it solves Hadoopâ€™s limitations.\n",
    "\n",
    "---\n",
    "\n",
    "## What is Hadoop?\n",
    "\n",
    "A distributed data processing platform that includes three core components:\n",
    "\n",
    "### YARN\n",
    "\n",
    "- **Yet Another Resource Manager** â€“ the cluster resource manager, often referred to as a cluster OS.\n",
    "- Allows running multiple applications by sharing resources among them.\n",
    "- Uses a **master-slave architecture**.\n",
    "\n",
    "#### Components\n",
    "\n",
    "- **Resource Manager (RM)** â€“ Installed on the master node.\n",
    "- **Node Manager (NM)** â€“ Installed on slave nodes.\n",
    "- **Application Master (AM)** â€“ Runs per application to manage its lifecycle.\n",
    "\n",
    "#### Architecture\n",
    "\n",
    "- Suppose we create a cluster with 5 computers.\n",
    "- Install Hadoop on all five systems.\n",
    "- One system becomes the **master** with RM, others become **slaves** with NMs.\n",
    "- NMs continuously send status updates to the RM.\n",
    "- Applications are submitted to YARN (the RM).\n",
    "- RM assigns the job to an NM, which creates a **container** for the app.\n",
    "- A container holds the required resources (CPU, memory) for the application.\n",
    "- Each application runs in a separate AM container.\n",
    "\n",
    "---\n",
    "\n",
    "### HDFS\n",
    "\n",
    "- **Hadoop Distributed File System** â€“ Handles distributed storage.\n",
    "\n",
    "#### Components\n",
    "\n",
    "- **Name Node (NN)** â€“ Installed on the master.\n",
    "- **Data Node (DN)** â€“ Installed on slave nodes.\n",
    "\n",
    "#### Architecture\n",
    "\n",
    "- HDFS stores and retrieves large files in a distributed fashion.\n",
    "- Example: copying a large dataset\n",
    "  - The command goes to NN, which sends instructions to DNs.\n",
    "  - The data is split into smaller **blocks**, distributed across DNs.\n",
    "  - NN stores metadata (filename, directory, block IDs, etc.).\n",
    "- When reading, NN fetches metadata and arranges the file from blocks stored in DNs.\n",
    "\n",
    "---\n",
    "\n",
    "### MapReduce Programming Model and Framework\n",
    "\n",
    "#### Programming Model\n",
    "\n",
    "- A conceptual approach for writing distributed computation code.\n",
    "- Breaks a program into two stages:\n",
    "  - **Map**: Processes and computes data at the block level.\n",
    "  - **Reduce**: Aggregates and summarizes the outputs from map functions.\n",
    "\n",
    "#### Programming Framework\n",
    "\n",
    "- The actual infrastructure and libraries that run the distributed MapReduce code.\n",
    "- Though considered outdated now, understanding it is still important.\n",
    "\n",
    "#### Example Use Case\n",
    "\n",
    "- Reading a 20TB file might take days sequentially (e.g., 3â€“4 hours per TB).\n",
    "- Using MapReduce:\n",
    "  - Each node processes its own block in parallel.\n",
    "  - Map function counts rows in each file block.\n",
    "  - Reduce function sums up all block-level counts to get the total.\n",
    "\n",
    "---\n",
    "\n",
    "### MapReduce Execution in Practice\n",
    "\n",
    "- A MapReduce job request is submitted to the RM.\n",
    "- RM tells NM to start an AM and launch the job.\n",
    "- The framework coordinates with RM to:\n",
    "  - Launch multiple AM containers (e.g., 14 for 14 nodes).\n",
    "  - Run the **Map** phase in parallel across nodes.\n",
    "  - Gather the results and initiate the **Reduce** phase.\n",
    "- The framework ensures efficient distribution and fault tolerance across the cluster.\n",
    "\n",
    "---\n",
    "\n",
    "## Summary\n",
    "\n",
    "Hadoop revolutionized data processing by shifting from monolithic systems to distributed computing. It provides a scalable, cost-effective solution to big data challenges using its core components: YARN, HDFS, and MapReduce. While newer tools like Apache Spark offer performance improvements, Hadoop's design remains foundational to understanding modern distributed data systems.\n",
    "\n",
    "---\n",
    "## Problems with Hadoop\n",
    "\n",
    "- Performance (hivesql which was introduced to solve developer hardship to write base map reduce program were slow).\n",
    "- Hard to develop as map reduce was hard to write.\n",
    "- Only avl in Java.\n",
    "- Cloud platform emerged that led to easier storage increasing as for hadoop physical systems were needed where as cloud was digital and was cheap.\n",
    "- Industry also developed other container techs like docker kubernetes.\n",
    "-  Thats where Apache Spark came into existence\n",
    "    - faster performance\n",
    "    - offered sql but faster\n",
    "    - ease of development with scala, python, java\n",
    "    - supported cloud like S3\n",
    "    - designed in way to work with multiple RM and Container.\n",
    "\n",
    "- Spark was initally used as improvement to hadoop but later solved all the issues with hadoop and thus became stand alone.\n",
    "- Now spark can be used with Hadoop and without Hadoop including evertyhing that hadoop has to offer."
   ]
  },
  {
   "cell_type": "markdown",
   "id": "b6b00191",
   "metadata": {},
   "source": []
  }
 ],
 "metadata": {
  "language_info": {
   "name": "python"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
*
Â¤Ù a65b5c77c950d582fcf8209c849746bc
‡ 
-big data intro/3. intro to apache spark.ipynb©{
 "cells": [
  {
   "cell_type": "markdown",
   "id": "245861ff",
   "metadata": {},
   "source": [
    "# Spark intro:\n",
    "- Unified engine for large scale data analytics.\n",
    "- Its a distributed data processing framework.\n",
    "\n",
    "## Data Lake flow architecture\n",
    "- We collect data from various sources and store that, initially in RDBMS.\n",
    "- Later as discussed due to 3V of big data challenge we started using cluster computing.\n",
    "- In the onset, we stored all the structured, semi structured, and unstructured data into data lake (initially HDFS now cloud)\n",
    "- We peformed tranformation  (initially using Hadoop map reduce and now Spark) and saved it in the lake itself \n",
    "- from there we used the data from reporting and ML \n",
    "- had 2 challenges that it was slow for reporting purposes and didnt have consistency\n",
    "- So we introduced DW in between, where (Data Lakehouse)\n",
    "    - we stored all data to lake\n",
    "    - transformed using spark\n",
    "    - for BI and reporting we add the finished sets to DW\n",
    "    - for ML and AI they still load from lake or DW \n",
    "\n",
    "## Modern day lake components \n",
    "- Data collection and ingestion: procuring data from multiple sources (eg tools kafka, informatica, talend)\n",
    "- Data storage and Management: Onpremise Hadoop or cloud servers like S3, Azure Blob, Google cloud storage\n",
    "- Data processing and trasformation: all computation happens like quality check, transformation, aggreagation adn extracting business logic (Apache spark)\n",
    "- Data Access and Retrieval: Usage for the real life business logics (applications, dashboards, APIs)\n",
    "\n",
    "## Spark ecosystem:\n",
    "- layers \n",
    "    - spark core\n",
    "    - DSL/library and APIs\n",
    "\n",
    "### core layer:\n",
    "- Core apis in python, java, scala, r\n",
    "- Spark computing engine\n",
    "- Cluster management\n",
    "- storage system\n",
    "- whole runs on cluster to give parallel computings.\n",
    "- doesnt own the cluster management and storage management like hadoop so we need another cluster management tool. (YARN, Mesos, kubernetes) and storage manageement (S3, GCS, Azure blob, HDFS, CFS)\n",
    "- Its only \"RUN/MANAGE DATA PROCESSING WORKLOAD\" owned by spark engine here rest all can be done with different tools.\n",
    "\n",
    "    #### core APIs:\n",
    "    - programming interface offering programing in 4 main language\n",
    "    - to write data processing logic in initial days\n",
    "    - based on RDDs which is hard to learn lack performance optimizations. \n",
    "    - Offers highest flexibilities\n",
    "\n",
    "    #### DSL/Libraries:\n",
    "    - set of libraries and DSL \n",
    "    - developed by spark community over core api for ease and based on core apis \n",
    "    - widely used.\n",
    "    - So the working is done on the top layer (dsl/libraries)\n",
    "    - this is based on the core apis\n",
    "    - the core apis in turn use the spark engine for computations in colab with RM, Cluster, Storage management\n",
    "    Components (avl in 4 languages as discussed)\n",
    "        - Spark SQL & Spark Data frames (allows sql to process and dataframes)\n",
    "        - streaming (streaming data problems)\n",
    "        - Mllib (for machine learning)\n",
    "        - GraphX (for graph proessing)\n",
    "\n",
    "## Benefits of spark:\n",
    "- abstraction: with its libs its easy to use and hides the underlying complexities of code and cluster computing. Its almost similar like that of working with single programming with python or java\n",
    "- unified platform: Sql, ML, Storage management all in fav language\n",
    "- ease of use "
   ]
  },
  {
   "cell_type": "markdown",
   "id": "2298cb60",
   "metadata": {},
   "source": []
  }
 ],
 "metadata": {
  "language_info": {
   "name": "python"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
*
Â¤Ù a12f5525e55ed0cc080f5859fb2d23d9
ð9
/spark intro/2. spark dataframe and tables.ipynb9{
 "cells": [
  {
   "cell_type": "markdown",
   "id": "c9c2d77a",
   "metadata": {},
   "source": [
    "## Spark Storage:\n",
    "Spark stores data in 2 ways \n",
    "- Spark table\n",
    "- Spark dataframe\n",
    "\n",
    "A Table has 3 components \n",
    "- metadata\n",
    "- storage layer \n",
    "- coputing layer (sql)\n",
    "When we query something SQL first check in metadata if the schema information is correct else throws error. Then it takes the same data from the storage and return\n",
    "\n",
    "Spark also works the same way\n",
    "\n",
    "## Spark Dataframe:\n",
    "- Spark dataframe is a distributed collection of data organised in rows and columns.\n",
    "- its a temporary object thats runs during spark session and then terminates.\n",
    "- It is immutable, we cannot change structure. We need to define new variable and save the mutted dataframe to that.\n",
    "- Spark dataframe is similar to that of a table only difference is it doesnt have a metadata rather a catalog which stores the metadata info only during the runtime and terminates once spark app terminates\n",
    "- It is an in memory object. IT runs when the application runs and terminates post closure thus its temporary object\n",
    "- Dataframe cannot be empty as it initially loads data then defines schema unlike table where we degine schema then load data. \n",
    "- Dataframe offers apis and not sql expressions.\n",
    "\n",
    "## Spark tables:\n",
    "- Spark table is a distributed collection of data stored in rows and columns which is a persistent database object.\n",
    "- It enables schema enforcement.\n",
    "- Can be queried using SQL.\n",
    "- It stores Metadata, storage files and computing using sql and not apis.\n",
    "\n",
    "    ### Types:\n",
    "    - Temp view:\n",
    "    - Global temp view\n",
    "    - Maanged tables\n",
    "    - External table\n",
    "    - Delta table\n",
    "\n",
    "    #### Temp view: \n",
    "    availabe only for the current session\n",
    "    not saved any form of data metadata or actual data\n",
    "    #### Global temp view:\n",
    "    available across multiple spark sessions\n",
    "    stored in global_temp database\n",
    "    ends only when app stops\n",
    "    #### managed table:\n",
    "    works like a proper table\n",
    "    #### external table:\n",
    "    spark only manages the metadata and gets the data from other sources like s3 etc.\n",
    "\n",
    "| Type               | Data Persisted | Session Scope     | ACID | Path Control     |\n",
    "|--------------------|----------------|-------------------|------|------------------|\n",
    "| Temp Table         | No             | Current only      | âŒ   | No               |\n",
    "| Global Temp Table  | No             | All sessions      | âŒ   | No               |\n",
    "| Managed Table      | Yes            | Permanent         | âŒ   | Spark-managed    |\n",
    "| External Table     | Yes            | Permanent         | âŒ   | User-managed     |\n",
    "| Delta Table        | Yes            | Permanent         | âœ…   | Flexible         |\n",
    "\n",
    "spark dataframe and tables are interchangeable. You can convert table to dataframe and dataframe to table.\n"
   ]
  },
  {
   "cell_type": "markdown",
   "id": "60e47a25",
   "metadata": {},
   "source": [
    "Typical data processing is 3 steps :\n",
    "- Read data\n",
    "- Process data\n",
    "- Write the data\n",
    "\n",
    "Dataframe details:\n",
    "- Dataframe is 2D table like structure inspired by pandas df\n",
    "- They are distributed table with named columna nd well defined schema \n",
    "- Dataframe must have a column name and schema"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "c0965443",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+----------+----------+-------+------------+------------------------------+----------------+----------+----+----------+----------+------+----+\n",
      "|booking_id|doj       |day    |booking_date|booking_route                 |route_type      |seat_count|fare|ry_user_id|phone_no  |gender|age |\n",
      "+----------+----------+-------+------------+------------------------------+----------------+----------+----+----------+----------+------+----+\n",
      "|4231262   |12/12/2023|Tuesday|12/13/2023  |Vellore-Bangalore (Bengaluru) |sub/sector_route|1         |592 |73006237  |9514576721|M     |35  |\n",
      "|4231263   |12/12/2023|Tuesday|12/13/2023  |Delhi-Lucknow                 |primary         |1         |499 |51671687  |7908882499|M     |NULL|\n",
      "|4231264   |12/12/2023|Tuesday|12/13/2023  |Hyderabad-Guntur              |primary         |1         |522 |74522222  |9398969525|F     |33  |\n",
      "|4231272   |12/12/2023|Tuesday|12/13/2023  |Tirupati-Bangalore (Bengaluru)|sub/sector_route|1         |499 |48241626  |9985998594|M     |34  |\n",
      "|4231280   |12/12/2023|Tuesday|12/13/2023  |Trichy-Chennai                |sub/sector_route|1         |592 |38520311  |9790479005|M     |28  |\n",
      "+----------+----------+-------+------------+------------------------------+----------------+----------+----+----------+----------+------+----+\n",
      "only showing top 5 rows\n",
      "\n",
      "root\n",
      " |-- booking_id: integer (nullable = true)\n",
      " |-- doj: string (nullable = true)\n",
      " |-- day: string (nullable = true)\n",
      " |-- booking_date: string (nullable = true)\n",
      " |-- booking_route: string (nullable = true)\n",
      " |-- route_type: string (nullable = true)\n",
      " |-- seat_count: integer (nullable = true)\n",
      " |-- fare: integer (nullable = true)\n",
      " |-- ry_user_id: integer (nullable = true)\n",
      " |-- phone_no: string (nullable = true)\n",
      " |-- gender: string (nullable = true)\n",
      " |-- age: integer (nullable = true)\n",
      "\n"
     ]
    }
   ],
   "source": [
    "# Data frame example:\n",
    "\n",
    "# Read the data \n",
    "\n",
    "from pyspark.sql import SparkSession\n",
    "import pyspark.sql.functions as F\n",
    "\n",
    "if __name__==\"__main__\":\n",
    "    spark = SparkSession.builder\\\n",
    "        .appName(\"Read Data\")\\\n",
    "        .master(\"local[*]\")\\\n",
    "        .getOrCreate()\n",
    "    \n",
    "    # Read the data\n",
    "    spark_df = spark.read.csv(\n",
    "        r\"C:\\Users\\shubh\\OneDrive\\Desktop\\validating data.csv\", \n",
    "        header=True, #check the first row to infer column row\n",
    "        inferSchema=True # make intelligent guess of the data type of each column\n",
    "        )\n",
    "    \n",
    "    spark_df.show(5, False)\n",
    "    spark_df.printSchema()\n",
    "\n",
    "    spark.stop()"
   ]
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {
    "name": "ipython",
    "version": 3
   },
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.11.9"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
*
Â¤Ù e8e6d6e378f3ea9a96f1d90f64d422fa
±J
*spark intro/3. spark execution model.ipynbÖI{
 "cells": [
  {
   "cell_type": "markdown",
   "id": "679e2c4b",
   "metadata": {},
   "source": [
    "# DataFrame partition and distribution process\n",
    "- In distributed storage systems (like HDFS, S3, etc.), data is stored as blocks across multiple nodes, which are naturally partitioned.\n",
    "\n",
    "- When we read data into Spark, it's loaded into memory as partitions â€” think of each partition as a smaller, manageable chunk of the overall DataFrame that can be processed independently and in parallel.\n",
    "\n",
    "- The Driver program (your main Spark application entry point) sends a read command, and based on metadata from the cluster manager and storage system, it constructs a logical plan for the DataFrame and determines how it will be partitioned.\n",
    "\n",
    "- At this stage (before any action), the DataFrame is lazily evaluated â€” Spark only builds the execution plan (DAG) and knows what needs to be done, but nothing is executed yet.\n",
    "\n",
    "- When you trigger an action (e.g., show(), collect(), write(), etc.), the Driver requests resources (containers/executors) from the cluster manager (like YARN or Spark Standalone).\n",
    "\n",
    "- The cluster manager launches executors on worker nodes, and each executor is assigned one or more partitions of the DataFrame to process.\n",
    "\n",
    "- The Driver coordinates the task execution across nodes and eventually collects the results (if required).\n",
    "\n",
    "- You can control the number of partitions using .repartition() or .coalesce() for better performance tuning.\n",
    "\n",
    "- The number of partitions affects parallelism: more partitions = better parallelism (to an extent), but also more overhead.\n",
    "\n",
    "# Spark Operations:\n",
    "\n",
    "## Transformations\n",
    "- Transformations are operations that create a new DataFrame from an existing one without modifying the original. They are lazy, meaning they don't trigger execution until an action is called.\n",
    "- There are two types of transformations:\n",
    "    - Narrow Dependency Transformations\n",
    "        - Each output partition depends on only one input partition.\n",
    "        - Transformations can be performed independently on each partition.\n",
    "        - These are faster and do not require data shuffling.\n",
    "        - Examples: filter, select, where, union\n",
    "\n",
    "    - Wide Dependency Transformations\n",
    "        - Each output partition may depend on multiple input partitions.\n",
    "        - These transformations require data to be shuffled across the network (expensive).\n",
    "        - Spark needs to redistribute and group data before applying the transformation.\n",
    "        - Examples: groupBy, distinct, join\n",
    "\n",
    "## Actions\n",
    "- Actions are operations that trigger execution of the computation graph (DAG) built by transformations.\n",
    "- They either return a result to the driver or write it to external storage.\n",
    "- Actions launch a Spark job and use the defined transformations to compute the result.\n",
    "- Examples: show(), count(), collect(), write()"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 1,
   "id": "5e8af322",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+----------+---+\n",
      "|ry_user_id|age|\n",
      "+----------+---+\n",
      "|73006237  |35 |\n",
      "|74522222  |33 |\n",
      "|48241626  |34 |\n",
      "|38520311  |28 |\n",
      "|74805610  |25 |\n",
      "+----------+---+\n",
      "only showing top 5 rows\n",
      "\n",
      "root\n",
      " |-- ry_user_id: integer (nullable = true)\n",
      " |-- age: integer (nullable = true)\n",
      "\n"
     ]
    }
   ],
   "source": [
    "# Transformation and action example:\n",
    "\n",
    "# Read the data \n",
    "\n",
    "from pyspark.sql import SparkSession\n",
    "import pyspark.sql.functions as F\n",
    "\n",
    "if __name__==\"__main__\":\n",
    "    spark = SparkSession.builder\\\n",
    "        .appName(\"Read Data\")\\\n",
    "        .master(\"local[*]\")\\\n",
    "        .getOrCreate()\n",
    "    \n",
    "    # Read the data\n",
    "    spark_df = spark.read.csv(\n",
    "        r\"C:\\Users\\shubh\\OneDrive\\Desktop\\validating data.csv\", \n",
    "        header=True, #check the first row to infer column row\n",
    "        inferSchema=True # make intelligent guess of the data type of each column\n",
    "        )\n",
    "    \n",
    "    # we can chain multiple transformations together and assign the result to a new variable\n",
    "    transformed_df = spark_df.where('age between 20 and 40')\\\n",
    "                            .select('ry_user_id','age')\n",
    "\n",
    "    transformed_df.show(5, False)\n",
    "    transformed_df.printSchema()\n",
    "\n",
    "    spark.stop()"
   ]
  },
  {
   "cell_type": "markdown",
   "id": "b6fcef39",
   "metadata": {},
   "source": [
    "# Spark transformation and execution model\n",
    "\n",
    "## Spark Transformation Logic\n",
    "- In Spark, transformations form a Directed Acyclic Graph (DAG) of operations:\n",
    "- Example: read >> where >> select >> group >> count >> show\n",
    "- Unlike traditional programming, Spark doesn't execute operations line by line.\n",
    "- Instead, all transformations are sent to the driver, which plans the optimal execution path and sends the instructions to executors.\n",
    "- Since transformations donâ€™t run immediately, this is known as lazy evaluation â€” theyâ€™re only triggered by an action.\n",
    "\n",
    "## Spark Execution Theory\n",
    "- Spark behaves like a compiler: it takes the logical plan (from your code) and compiles it into a physical execution plan.\n",
    "- When an action is called, Spark creates a job.\n",
    "- For example, reading a CSV (with schema inference) is an action and results in a job.\n",
    "- Each job is divided into stages, and each stage is broken down into tasks.\n",
    "- Every action triggers at least one job, which may contain atleast stages and tasks.\n",
    "- Spark builds a DAG of stages for each action to determine how to process the data.\n",
    "- Then spark will execute the DAG with jobs, stages and tasks etc\n",
    "\n",
    "#### Summary:\n",
    "Each action will result in job each white transformation will result in separate stage and exvery stage executes tasks in paralled depending on the number of partitions and executor cores. If there are less executors then partitions then tasks are queued.\n",
    "\n",
    "## Execution Plan Example\n",
    "\n",
    "    spark_df = spark.read.csv(\n",
    "        r\"C:\\Users\\shubh\\OneDrive\\Desktop\\validating data.csv\", \n",
    "        header=True,         # Use first row as header\n",
    "        inferSchema=True     # Infer column types automatically\n",
    "    )\n",
    "    Action 1:\n",
    "        - Triggers Job 0: Read the CSV file from disk.\n",
    "        - Triggers Job 1: Infer schema from the data.\n",
    "    transformed_df = spark_df.where('age between 20 and 40').select('ry_user_id', 'age')\n",
    "    transformed_df.show(5, False)\n",
    "    Action 2:\n",
    "        - Triggers Job 2: Apply filter and select transformations and Execute .show() to return 5 records to the driver. Since all the transforamtions are executed with only 1 action  (.show()) it will create 1 job."
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 2,
   "id": "c19f3b5a",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+----------+---+\n",
      "|ry_user_id|age|\n",
      "+----------+---+\n",
      "|73006237  |35 |\n",
      "|74522222  |33 |\n",
      "|48241626  |34 |\n",
      "|38520311  |28 |\n",
      "|74805610  |25 |\n",
      "+----------+---+\n",
      "only showing top 5 rows\n",
      "\n",
      "press enter to continue\n"
     ]
    }
   ],
   "source": [
    "# exectuion plan example\n",
    "\n",
    "from pyspark.sql import SparkSession\n",
    "\n",
    "spark = SparkSession.builder\\\n",
    "    .appName(\"Read Data\")\\\n",
    "    .master(\"local[*]\")\\\n",
    "    .getOrCreate()    \n",
    "spark_df = spark.read.csv(\n",
    "        r\"C:\\Users\\shubh\\OneDrive\\Desktop\\validating data.csv\", \n",
    "        header=True, #check the first row to infer column row\n",
    "        inferSchema=True\n",
    "        )     \n",
    "transformed_df = spark_df.where('age between 20 and 40').select('ry_user_id','age')\n",
    "transformed_df.show(5, False)\n",
    "print('press enter to continue') # holding the program until user presses enter to check the spark dag\n",
    "# check the dag at localhost:4040"
   ]
  },
  {
   "cell_type": "markdown",
   "id": "9c964f4f",
   "metadata": {},
   "source": [
    "![alt text](image.png)"
   ]
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {
    "name": "ipython",
    "version": 3
   },
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.11.9"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
*
Â¤Ù 1987bdd563722866748acbe0182eb03f
ÿ.
(spark intro/4. spark APIs and RDDs.ipynb¦.{
 "cells": [
  {
   "cell_type": "markdown",
   "id": "d1bf3e61",
   "metadata": {},
   "source": [
    "# RDD\n",
    "- RDD is the underlying data structure beneath both spark tables and dataframe.\n",
    "- Using the APIs whatever transformation we do they convert into RDDs and then processes using spark engine. \n",
    "- Stands for resilient distributed datset.\n",
    "- Is a dataset, data structure to hold data similar to dataframe.\n",
    "- Unlike dataframe these are language naitve object and dont have row column structure and schema.\n",
    "- Rdds are broken internally as partitions for distributed process.\n",
    "- They are resilient as they are fault tolerant as they store data about how it was created.\n",
    "    example while loading a partition if one core fails then driver allocates the assigned partitions to other core and they create the partition as the partition has the details on how to create it."
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 23,
   "id": "e2917a33",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "orders(order_id='1007', order_date='01/18/2023', item_type='Clothes', unit_price=132.45, unit_cost=90.1, total_revenue=13245.0, total_cost=9010.0, total_profit=4235.0)\n",
      "orders(order_id='1012', order_date='01/23/2023', item_type='Clothes', unit_price=145.9, unit_cost=112.0, total_revenue=14590.0, total_cost=11200.0, total_profit=3390.0)\n",
      "orders(order_id='1017', order_date='01/28/2023', item_type='Clothes', unit_price=110.25, unit_cost=85.0, total_revenue=11025.0, total_cost=8500.0, total_profit=2525.0)\n",
      "orders(order_id='1022', order_date='02/02/2023', item_type='Clothes', unit_price=128.4, unit_cost=101.3, total_revenue=12840.0, total_cost=10130.0, total_profit=2710.0)\n"
     ]
    }
   ],
   "source": [
    "from collections import namedtuple\n",
    "from webbrowser import get\n",
    "\n",
    "\n",
    "if __name__ == \"__main__\":\n",
    "    from pyspark import SparkContext, SparkConf\n",
    "    from pyspark.sql import SparkSession\n",
    "    import pyspark.sql.functions as F\n",
    "\n",
    "    conf= SparkConf().setAppName(\"RDD\").setMaster(\"local[*]\")\n",
    "    \n",
    "    # dataframe apis are based on spark session whereas RDD apis are based on spark context\n",
    "    # description of what spark context is:\n",
    "    # SparkContext is the entry point to Spark functionality. \n",
    "    # It is the main entry point for Spark functionality and is responsible for coordinating the execution of tasks across the cluster.\n",
    "    # It allows the Spark application to access the cluster, create RDDs, and perform operations on them.\n",
    "    \n",
    "    # 2 methods to get spark context\n",
    "\n",
    "    #sc = SparkContext(conf=conf) # directly creating a spark context object\n",
    "    \n",
    "    spark = (SparkSession\n",
    "             .builder\n",
    "             .appName('Hello RDD')\n",
    "             .master('local[*]')\n",
    "             .getOrCreate())\n",
    "    sc2= spark.sparkContext \n",
    "    # creating spark context using spark session\n",
    "    # Spark session is higher level object created on top of context for improvement and still holds context and uses internally\n",
    "    \n",
    "\n",
    "    # creating an RDD from a list of tuples\n",
    "    linesrdd = sc2.textFile (r\"C:\\Users\\shubh\\OneDrive\\Desktop\\orders.txt\")\n",
    "    # each record in RDD is line of text from from.\n",
    "    # spark context helps read text, binary, sequence, hadoop and object file it means that are raw and fundamental.\n",
    "    # doesn't let you work with files like csv, excel etc.\n",
    "    # it is a low level API and gives you more control over the data and how it is processed.\n",
    "\n",
    "\n",
    "    # How to process RDD.\n",
    "    # RDDs offered only basic transformation like map, reduce, filter.\n",
    "    # most of the transformations were done by lambda functions taking custom code leaving the user to do the heavy lifting.\n",
    "\n",
    "    partitionedrdd= linesrdd.repartition(2)\n",
    "    structuredrdd = partitionedrdd.map(lambda line : line.replace('\"','').split(',')) # since the data file is loaded as line of text in txt file we need to restructure the data\n",
    "    # with this the input was line of text and the result is list of text\n",
    "    # the txt files should not have header in it as if there then transforamtion breaks\n",
    "    # if header is present remove the first row\n",
    "\n",
    "        # # Extract header\n",
    "        # header = rawRDD.first()\n",
    "\n",
    "        # # Remove the header\n",
    "        # dataRDD = rawRDD.filter(lambda line: line != header)\n",
    "\n",
    "    orders = namedtuple('orders',[\"order_id\",\"order_date\",\"item_type\",\"unit_price\",\"unit_cost\",\"total_revenue\",\"total_cost\",\"total_profit\"])\n",
    "    # this tuple helps create a schema for the data and gives a name to each column in the data.\n",
    "\n",
    "    # couple of transformations:\n",
    "    selectRDD = structuredrdd.map(lambda x: orders(x[0],x[1],x[2],float(x[3]),float(x[4]),float(x[5]),float(x[6]),float(x[7])))\n",
    "    filteredRDD = selectRDD.filter(lambda x: x.item_type == 'Clothes')\n",
    "    \n",
    "    for i in filteredRDD.take(10):\n",
    "        print(i)\n"
   ]
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {
    "name": "ipython",
    "version": 3
   },
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.11.9"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
*
Â¤Ù 4863e0627c4c4652dfd8971ef2c677c2
·&
spark intro/5. sparkSQL.ipynbé%{
 "cells": [
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "ab267fc6",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+----------+----------+-------+------------+------------------------------+----------------+----------+----+----------+----------+------+----+\n",
      "|booking_id|doj       |day    |booking_date|booking_route                 |route_type      |seat_count|fare|ry_user_id|phone_no  |gender|age |\n",
      "+----------+----------+-------+------------+------------------------------+----------------+----------+----+----------+----------+------+----+\n",
      "|4231262   |12/12/2023|Tuesday|12/13/2023  |Vellore-Bangalore (Bengaluru) |sub/sector_route|1         |592 |73006237  |9514576721|M     |35  |\n",
      "|4231263   |12/12/2023|Tuesday|12/13/2023  |Delhi-Lucknow                 |primary         |1         |499 |51671687  |7908882499|M     |NULL|\n",
      "|4231264   |12/12/2023|Tuesday|12/13/2023  |Hyderabad-Guntur              |primary         |1         |522 |74522222  |9398969525|F     |33  |\n",
      "|4231272   |12/12/2023|Tuesday|12/13/2023  |Tirupati-Bangalore (Bengaluru)|sub/sector_route|1         |499 |48241626  |9985998594|M     |34  |\n",
      "|4231280   |12/12/2023|Tuesday|12/13/2023  |Trichy-Chennai                |sub/sector_route|1         |592 |38520311  |9790479005|M     |28  |\n",
      "+----------+----------+-------+------------+------------------------------+----------------+----------+----+----------+----------+------+----+\n",
      "only showing top 5 rows\n",
      "\n",
      "+--------------------+-------------+\n",
      "|       booking_route|booking_count|\n",
      "+--------------------+-------------+\n",
      "|       Lucknow-Delhi|         2572|\n",
      "|       Delhi-Lucknow|         2505|\n",
      "|Chennai-Bangalore...|         1852|\n",
      "|Bangalore (Bengal...|         1787|\n",
      "|Hyderabad-Bangalo...|         1296|\n",
      "|Bangalore (Bengal...|         1082|\n",
      "|        Delhi-Manali|          939|\n",
      "|     Chennai-Madurai|          930|\n",
      "|      Delhi-Amritsar|          842|\n",
      "|        Manali-Delhi|          828|\n",
      "+--------------------+-------------+\n",
      "\n"
     ]
    }
   ],
   "source": [
    "from pyspark.sql import SparkSession\n",
    "import pyspark.sql.functions as F\n",
    "\n",
    "if __name__ == \"__main__\":\n",
    "\n",
    "   spark = (\n",
    "      SparkSession.builder\n",
    "      .appName(\"spark-sql\")\n",
    "      .master (\"local[*]\")\n",
    "      .getOrCreate()\n",
    "   )\n",
    "\n",
    "   spark_df = spark.read.csv(\n",
    "      path = r\"C:\\Users\\shubh\\OneDrive\\Desktop\\validating data.csv\",\n",
    "        header = True,\n",
    "        inferSchema = True  \n",
    "   )\n",
    "\n",
    "   spark_df.show(5,truncate = False)\n",
    "\n",
    "   #spark sql only runs on view or table and spark can help you convert df to view\n",
    "\n",
    "   spark.conf.set(\"spark.sql.legacy.timeParserPolicy\", \"LEGACY\")\n",
    "   spark_view = spark_df.createOrReplaceTempView(\"spark_view\")    \n",
    "\n",
    "   spark.sql(\n",
    "      \"\"\"\n",
    "      WITH transformed_doj AS (\n",
    "         SELECT\n",
    "               *,\n",
    "               to_date(doj, 'MM/dd/yyyy') AS transformed_doj\n",
    "         FROM spark_view\n",
    "      )\n",
    "      SELECT\n",
    "         booking_route,\n",
    "         COUNT(*) AS booking_count\n",
    "      FROM transformed_doj\n",
    "      WHERE age BETWEEN 18 AND 30\n",
    "      GROUP BY booking_route\n",
    "      ORDER BY booking_count DESC\n",
    "      LIMIT 10\n",
    "      \"\"\"\n",
    "   ).show()\n",
    "\n",
    "   # the spark sql and data frame apis are perfoming on top of spark sql engine which acts as catalyst\n",
    "   # The catalyst :\n",
    "      # analyse the code and checkes for errors\n",
    "      # optimizes the code and generates the execution plan\n",
    "      # executes the code and returns the result\n",
    "   # The catalyst is the core of spark sql and it is responsible for query optimization and execution\n",
    "\n"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "ffcfddde",
   "metadata": {},
   "outputs": [],
   "source": []
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {
    "name": "ipython",
    "version": 3
   },
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.11.9"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
*
Â¤Ù 58e968515e515645a7638ad046dfd5e4
û3
%spark intro/6. spark data types.ipynb¥3{
 "cells": [
  {
   "cell_type": "markdown",
   "id": "cf3c9689",
   "metadata": {},
   "source": [
    "# Spark Datatypes:\n",
    "- integer type (int)\n",
    "- longtype  (long) example 1000000000 (bigint in sql)\n",
    "- floattype (float)\n",
    "- doubletype (float) example 3.1356334643 \n",
    "- stringtype (string)\n",
    "- datetype (datetime.date)\n",
    "- timestamptype (datetime.datetime)\n",
    "- arraytype (list tuple array)\n",
    "- maptype (dict)\n",
    "\n",
    "We define spark dataframe scheama using spark datatypes.\n",
    "\n",
    "schema in spark can be defined in 2 ways \n",
    "- implicit (using infer schema)\n",
    "- explicit using structtype and structfield to manually define each column type"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 16,
   "id": "8486cd86",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+----------+----------+-------+----------------+--------------------+----------------+----------+----+----------+----------+------+----+----------+------------+\n",
      "|booking_id|   doj_raw|    day|booking_date_raw|       booking_route|      route_type|seat_count|fare|ry_user_id|  phone_no|gender| age|       doj|booking_date|\n",
      "+----------+----------+-------+----------------+--------------------+----------------+----------+----+----------+----------+------+----+----------+------------+\n",
      "|   4231262|12/12/2023|Tuesday|      12/13/2023|Vellore-Bangalore...|sub/sector_route|         1| 592|  73006237|9514576721|     M|  35|2023-12-12|  2023-12-13|\n",
      "|   4231263|12/12/2023|Tuesday|      12/13/2023|       Delhi-Lucknow|         primary|         1| 499|  51671687|7908882499|     M|NULL|2023-12-12|  2023-12-13|\n",
      "|   4231264|12/12/2023|Tuesday|      12/13/2023|    Hyderabad-Guntur|         primary|         1| 522|  74522222|9398969525|     F|  33|2023-12-12|  2023-12-13|\n",
      "|   4231272|12/12/2023|Tuesday|      12/13/2023|Tirupati-Bangalor...|sub/sector_route|         1| 499|  48241626|9985998594|     M|  34|2023-12-12|  2023-12-13|\n",
      "|   4231280|12/12/2023|Tuesday|      12/13/2023|      Trichy-Chennai|sub/sector_route|         1| 592|  38520311|9790479005|     M|  28|2023-12-12|  2023-12-13|\n",
      "+----------+----------+-------+----------------+--------------------+----------------+----------+----+----------+----------+------+----+----------+------------+\n",
      "only showing top 5 rows\n",
      "\n",
      "root\n",
      " |-- booking_id: string (nullable = true)\n",
      " |-- doj_raw: string (nullable = true)\n",
      " |-- day: string (nullable = true)\n",
      " |-- booking_date_raw: string (nullable = true)\n",
      " |-- booking_route: string (nullable = true)\n",
      " |-- route_type: string (nullable = true)\n",
      " |-- seat_count: integer (nullable = true)\n",
      " |-- fare: integer (nullable = true)\n",
      " |-- ry_user_id: string (nullable = true)\n",
      " |-- phone_no: string (nullable = true)\n",
      " |-- gender: string (nullable = true)\n",
      " |-- age: integer (nullable = true)\n",
      " |-- doj: date (nullable = true)\n",
      " |-- booking_date: date (nullable = true)\n",
      "\n"
     ]
    }
   ],
   "source": [
    "from os import path\n",
    "from pyspark.sql import SparkSession\n",
    "from pyspark.sql import functions as F\n",
    "from pyspark.sql.types import StructType, StructField, StringType, DateType, IntegerType, TimestampType\n",
    "\n",
    "if __name__ == \"__main__\":\n",
    "    \n",
    "    spark = (\n",
    "        SparkSession.builder\n",
    "        .appName(\"Spark schema infer\")\n",
    "        .master(\"local[2]\")\n",
    "        .getOrCreate()\n",
    "    )\n",
    "\n",
    "    spark.conf.set(\"spark.sql.legacy.timeParserPolicy\", \"LEGACY\")\n",
    "\n",
    "    schema = StructType([\n",
    "        StructField(\"booking_id\", StringType(), True),\t\n",
    "        StructField(\"doj_raw\", StringType(), True),\n",
    "        StructField(\"day\", StringType(), True),\n",
    "        StructField(\"booking_date_raw\", StringType(), True),\t\n",
    "        StructField(\"booking_route\", StringType(), True),\t\n",
    "        StructField(\"route_type\", StringType(), True),\t\n",
    "        StructField(\"seat_count\", IntegerType(), True),\t\n",
    "        StructField(\"fare\", IntegerType(), True),\t\n",
    "        StructField(\"ry_user_id\", StringType(), True),\t\n",
    "        StructField(\"phone_no\", StringType(), True),\t\n",
    "        StructField(\"gender\", StringType(), True),\t\n",
    "        StructField(\"age\", IntegerType(), True)\n",
    "    ])\n",
    "\n",
    "    spark_df = (\n",
    "        spark.read\n",
    "        .format(\"csv\")\n",
    "        .option(\"header\",\"true\")\n",
    "        .load(\n",
    "            path = r\"C:\\Users\\shubh\\OneDrive\\Desktop\\validating data.csv\",\n",
    "            encoding = 'utf-8', \n",
    "            schema = schema\n",
    "            )\n",
    "    )\n",
    "\n",
    "    def date_transform (dataframe, raw_date_column, new_date_column,format):\n",
    "         \n",
    "        for raw_col, new_col in zip(raw_date_column, new_date_column):\n",
    "            dataframe = dataframe.withColumn(new_col, F.to_date(F.col(raw_col), format))\n",
    "        \n",
    "        return dataframe\n",
    "\n",
    "    transformed_df = date_transform(spark_df, [\"doj_raw\",\"booking_date_raw\"], [\"doj\",\"booking_date\"], \"MM/dd/yyyy\")\n",
    "\n",
    "    transformed_df.show(5)\n",
    "    transformed_df.printSchema()\n",
    "\n",
    "\n",
    "    # to save the transformations\n",
    "    # spark_df.write\\\n",
    "    #         .mode(\"overwrite\")\\\n",
    "    #         .format('csv')\\\n",
    "    #         .bucketBy(10,'booking_route')\\\n",
    "    #         .saveAsTable(\"ry_booking_data\")"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "787d9e63",
   "metadata": {},
   "outputs": [],
   "source": []
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {
    "name": "ipython",
    "version": 3
   },
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.11.9"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
*
Â¤Ù fb50604397716e7f11112db60b7f7a82
Çd
4spark transformations/1. Column transformation.ipynbâc{
 "cells": [
  {
   "cell_type": "markdown",
   "id": "35bdbc1c",
   "metadata": {},
   "source": [
    "%md \n",
    "# Defining transformations:\n",
    "- creating a new dataset with \n",
    "    - combining 2 or more dataframes\n",
    "    - aggregating and summarizing data\n",
    "    - applying various functions\n",
    "\n",
    "- Two forms of transformations:\n",
    "    - rows\n",
    "    - columns \n",
    "\n",
    "- Columns are spark object of type column\n",
    "- Column cannot be referenced outside the dataframe and manipulate indipendently \n",
    "- Columns are always used within transformation\n",
    "\n",
    "## Accessing columns \n",
    "- 2 ways to refer to a column in a dataframe\n",
    "  - col string \n",
    "    - simplest method to access col (df.select()).\n",
    "    -  spark gives bunch of transformations that take column string as transformations like select, drop, order by, group by.\n",
    "  - col object \n",
    "    - second way is to access using column object.\n",
    "    - the simplest form is using the col or column function but there are other ways as well.\n",
    "    - we can use column string and col method in same transformation as well.\n",
    "    - most of the transforamtion will offer both the options and it depends on personal choice to choose.\n",
    "\n",
    "## Creating Column expressions\n",
    "- Column expressions are formulas or transformations applied to DataFrame columns. They help you manipulate, filter, or create new columns using existing data.\n",
    "- example: \n",
    "    - col(\"age\") + 5\n",
    "    - col(\"name\").substr(1, 3)\n",
    "- In PySpark, there are two main types of column expressions:\n",
    "    - Column String expressions/SQL Expressions\n",
    "        - These are expressions written as strings, often resembling SQL syntax.\n",
    "        - When you want to write familiar SQL-style expressions, especially involving calculations or functions in a concise way.\n",
    "        - df.selectExpr(\"fare * 0.9 as discounted_fare\").show()\n",
    "        - df.withColumn(\"discounted_fare\", expr(\"fare * 0.9\"))\n",
    "    \n",
    "    - Column Object expressions\n",
    "        - These use PySpark functions and column objects (like col(\"column_name\")). \n",
    "        - They are more flexible and more readable for complex transformations.\n",
    "        - df.withColumn(\"uppercase_name\", upper(col(\"name\")))\n",
    "        - df.withColumn(\"adjusted_fare\", (col(\"fare\") * 0.9).cast(\"int\"))\n"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 2,
   "id": "9c73f2f5",
   "metadata": {},
   "outputs": [],
   "source": [
    "# loading the dataset\n",
    "from pyspark.sql import SparkSession\n",
    "from pyspark.sql.functions import *\n",
    "\n",
    "if __name__ == \"__main__\":\n",
    "\n",
    "    spark = (\n",
    "        SparkSession.builder\n",
    "        .appName('Spark col transformation')\n",
    "        .getOrCreate()\n",
    "    )\n",
    "             \n",
    "\n",
    "    flights_df = (\n",
    "        spark.read\n",
    "        .format('csv')\n",
    "        .option('inferSchema','true')\n",
    "        .option('header','true')\n",
    "        .option('samplingRatio','0.001')\n",
    "        .load(\n",
    "            path = r'C:\\Users\\shubh\\OneDrive\\Documents\\Visual Studio 2017\\datasets\\flights.csv', # gotta download the flights dataset to work\n",
    "            encoding = 'utf-8'\n",
    "        )   \n",
    "    )"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 10,
   "id": "635ebcd6",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "100000\n",
      "+----+-----+----------+---------+-------+----------+-------+----------+-------------+---------+-------+-----------------+--------------+-------+--------+--------+------+----+--------+------+-------+---------+----------------+--------+------------+------------+--------+-------------+-----------------+\n",
      "|Year|Month|DayofMonth|DayOfWeek|DepTime|CRSDepTime|ArrTime|CRSArrTime|UniqueCarrier|FlightNum|TailNum|ActualElapsedTime|CRSElapsedTime|AirTime|ArrDelay|DepDelay|Origin|Dest|Distance|TaxiIn|TaxiOut|Cancelled|CancellationCode|Diverted|CarrierDelay|WeatherDelay|NASDelay|SecurityDelay|LateAircraftDelay|\n",
      "+----+-----+----------+---------+-------+----------+-------+----------+-------------+---------+-------+-----------------+--------------+-------+--------+--------+------+----+--------+------+-------+---------+----------------+--------+------------+------------+--------+-------------+-----------------+\n",
      "|2008|    1|         3|        4|   2003|      1955|   2211|      2225|           WN|      335| N712SW|              128|           150|    116|     -14|       8|   IAD| TPA|     810|     4|      8|        0|            NULL|       0|          NA|          NA|      NA|           NA|               NA|\n",
      "|2008|    1|         3|        4|    754|       735|   1002|      1000|           WN|     3231| N772SW|              128|           145|    113|       2|      19|   IAD| TPA|     810|     5|     10|        0|            NULL|       0|          NA|          NA|      NA|           NA|               NA|\n",
      "|2008|    1|         3|        4|    628|       620|    804|       750|           WN|      448| N428WN|               96|            90|     76|      14|       8|   IND| BWI|     515|     3|     17|        0|            NULL|       0|          NA|          NA|      NA|           NA|               NA|\n",
      "|2008|    1|         3|        4|    926|       930|   1054|      1100|           WN|     1746| N612SW|               88|            90|     78|      -6|      -4|   IND| BWI|     515|     3|      7|        0|            NULL|       0|          NA|          NA|      NA|           NA|               NA|\n",
      "|2008|    1|         3|        4|   1829|      1755|   1959|      1925|           WN|     3920| N464WN|               90|            90|     77|      34|      34|   IND| BWI|     515|     3|     10|        0|            NULL|       0|           2|           0|       0|            0|               32|\n",
      "+----+-----+----------+---------+-------+----------+-------+----------+-------------+---------+-------+-----------------+--------------+-------+--------+--------+------+----+--------+------+-------+---------+----------------+--------+------------+------------+--------+-------------+-----------------+\n",
      "only showing top 5 rows\n",
      "\n",
      "root\n",
      " |-- Year: integer (nullable = true)\n",
      " |-- Month: integer (nullable = true)\n",
      " |-- DayofMonth: integer (nullable = true)\n",
      " |-- DayOfWeek: integer (nullable = true)\n",
      " |-- DepTime: string (nullable = true)\n",
      " |-- CRSDepTime: integer (nullable = true)\n",
      " |-- ArrTime: string (nullable = true)\n",
      " |-- CRSArrTime: integer (nullable = true)\n",
      " |-- UniqueCarrier: string (nullable = true)\n",
      " |-- FlightNum: integer (nullable = true)\n",
      " |-- TailNum: string (nullable = true)\n",
      " |-- ActualElapsedTime: string (nullable = true)\n",
      " |-- CRSElapsedTime: integer (nullable = true)\n",
      " |-- AirTime: string (nullable = true)\n",
      " |-- ArrDelay: string (nullable = true)\n",
      " |-- DepDelay: string (nullable = true)\n",
      " |-- Origin: string (nullable = true)\n",
      " |-- Dest: string (nullable = true)\n",
      " |-- Distance: integer (nullable = true)\n",
      " |-- TaxiIn: string (nullable = true)\n",
      " |-- TaxiOut: string (nullable = true)\n",
      " |-- Cancelled: integer (nullable = true)\n",
      " |-- CancellationCode: string (nullable = true)\n",
      " |-- Diverted: integer (nullable = true)\n",
      " |-- CarrierDelay: string (nullable = true)\n",
      " |-- WeatherDelay: string (nullable = true)\n",
      " |-- NASDelay: string (nullable = true)\n",
      " |-- SecurityDelay: string (nullable = true)\n",
      " |-- LateAircraftDelay: string (nullable = true)\n",
      "\n"
     ]
    }
   ],
   "source": [
    "print(flights_df.count())\n",
    "flights_df.show(5)\n",
    "flights_df.printSchema()"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 12,
   "id": "4e383172",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+---------+-------+--------+\n",
      "|FlightNum|AirTime|ArrDelay|\n",
      "+---------+-------+--------+\n",
      "|      335|    116|     -14|\n",
      "|     3231|    113|       2|\n",
      "|      448|     76|      14|\n",
      "|     1746|     78|      -6|\n",
      "|     3920|     77|      34|\n",
      "+---------+-------+--------+\n",
      "only showing top 5 rows\n",
      "\n"
     ]
    }
   ],
   "source": [
    "# Referencing columns using column strings \n",
    "flights_df.select('FlightNum','AirTime','ArrDelay').show(5)"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 13,
   "id": "6162e01f",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+---------+-------+--------+\n",
      "|FlightNum|Airtime|ArrDelay|\n",
      "+---------+-------+--------+\n",
      "|      335|    116|     -14|\n",
      "|     3231|    113|       2|\n",
      "|      448|     76|      14|\n",
      "|     1746|     78|      -6|\n",
      "|     3920|     77|      34|\n",
      "+---------+-------+--------+\n",
      "only showing top 5 rows\n",
      "\n"
     ]
    }
   ],
   "source": [
    "# Referencing a column using a column object \n",
    "\n",
    "flights_df.select(\n",
    "    column('FlightNum'),\n",
    "    col('Airtime'),\n",
    "    'ArrDelay'\n",
    ").show(5)"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 21,
   "id": "abc9b7c2",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+------+----+--------+-----------+\n",
      "|Origin|Dest|Distance|flight_date|\n",
      "+------+----+--------+-----------+\n",
      "|   IAD| TPA|     810| 2008-01-03|\n",
      "|   IAD| TPA|     810| 2008-01-03|\n",
      "|   IND| BWI|     515| 2008-01-03|\n",
      "|   IND| BWI|     515| 2008-01-03|\n",
      "|   IND| BWI|     515| 2008-01-03|\n",
      "+------+----+--------+-----------+\n",
      "only showing top 5 rows\n",
      "\n"
     ]
    }
   ],
   "source": [
    "# creating column expression using column string expression\n",
    "spark.sql(\"SET spark.sql.legacy.timeParserPolicy = LEGACY\")\n",
    "\n",
    "flights_df.select(\n",
    "    'Origin',\n",
    "    'Dest',\n",
    "    'Distance',\n",
    "    expr(\"to_date(concat_ws('-',Year,Month,DayofMonth),'yyyy-MM-dd') as flight_date\") # we have to use expr function as the select transformation only takes col object and not expression thus we need to convert the expression to column object\n",
    ").show(5)"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 27,
   "id": "27559c12",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+------+----+--------+-----------+\n",
      "|Origin|Dest|Distance|flight_date|\n",
      "+------+----+--------+-----------+\n",
      "|   IAD| TPA|     810| 2008-01-03|\n",
      "|   IAD| TPA|     810| 2008-01-03|\n",
      "|   IND| BWI|     515| 2008-01-03|\n",
      "|   IND| BWI|     515| 2008-01-03|\n",
      "|   IND| BWI|     515| 2008-01-03|\n",
      "+------+----+--------+-----------+\n",
      "only showing top 5 rows\n",
      "\n"
     ]
    }
   ],
   "source": [
    "# creating a column object expressions\n",
    "\n",
    "flights_df.select(\n",
    "  'Origin',\n",
    "  'Dest',\n",
    "  'Distance',\n",
    "  to_date(\n",
    "    concat_ws(\n",
    "      \"-\",\n",
    "      col(\"Year\"),\n",
    "      col(\"Month\"),\n",
    "      col(\"DayOfMonth\")\n",
    "    ),\n",
    "    \"yyyy-MM-dd\"\n",
    "  ).alias('flight_date')\n",
    ").show(5)"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "cbfe82ec",
   "metadata": {},
   "outputs": [],
   "source": []
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {
    "name": "ipython",
    "version": 3
   },
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.11.9"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
*
Â¤Ù 88329c35d219cdbfda8919ce5cc0b36a
•C
"spark transformations/2. UDF.ipynbÂB{
 "cells": [
  {
   "cell_type": "markdown",
   "id": "adc260c6",
   "metadata": {},
   "source": [
    "%md\n",
    "# Spark UDF\n",
    "- A User-Defined Function (UDF) in PySpark is used when you need to apply custom logic that cannot be easily expressed using built-in Spark SQL functions.\n",
    "- The functions has to be written in native python and wrapped in pyspark function for distributed usage.\n",
    "- UDFs allow you to wrap any Python function and use it with Spark DataFrames.\n",
    "- Steps\n",
    "  - Define the function:\n",
    "    def upper_case(name):\n",
    "    return name.upper()\n",
    "  - Register as UDF:\n",
    "    upper_udf = udf(upper_case, StringType())\n",
    "  - Apply UDF to DataFrame:\n",
    "    df.withColumn(\"name_upper\", upper_udf(df[\"name\"]))\n",
    "- UDFs are not optimized by Catalyst (Sparkâ€™s optimization engine).\n",
    "- They run in a separate Python process (via Py4J), which slows performance.\n",
    "\n",
    "## Why wrap the function:\n",
    "- PySpark needs to convert a normal Python function into a Spark-compatible expression that can be applied to a DataFrame column.\n",
    "- Spark runs distributed, Your Python function (e.g., upper_case) runs on the driver node.\n",
    "- Data lives on executor nodes.\n",
    "- Spark needs to serialize and ship your logic to all the executors.\n",
    "- So, udf() acts like a translator that Prepares the function for execution on distributed data and Manages type safety \n",
    "\n",
    "## Registering Function:\n",
    "- 2 ways one for dataframe col object and one for sql expression\n",
    "- The registeration process is difference\n",
    "- The dataframe UDF method : complete_date_udf = udf( flight_date_generator,DateType())\n",
    "  - will not register the udf to catalogue\n",
    "  - use this if you want to use the UDF in dataframe\n",
    "- For sql based : spark.udf.register(complete_date_udf,flight_date_generator,DateType())\n",
    "  - Register as sql function and creates entry in the catalogue\n",
    "  - Use this if you want to use the function in SQL expression"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 3,
   "id": "0880a568",
   "metadata": {},
   "outputs": [],
   "source": [
    "# loading the dataset\n",
    "from pyspark.sql import SparkSession\n",
    "from pyspark.sql.functions import *\n",
    "from pyspark.sql.types import *\n",
    "\n",
    "if __name__ == \"__main__\":\n",
    "\n",
    "    spark = (\n",
    "        SparkSession.builder\n",
    "        .appName('Spark col transformation')\n",
    "        .getOrCreate()\n",
    "    )\n",
    "             \n",
    "\n",
    "    flights_df = (\n",
    "        spark.read\n",
    "        .format('csv')\n",
    "        .option('inferSchema','true')\n",
    "        .option('header','true')\n",
    "        .option('samplingRatio','0.001')\n",
    "        .load(\n",
    "            path = r'C:\\Users\\shubh\\OneDrive\\Documents\\Visual Studio 2017\\datasets\\flights.csv', # gotta download the flights dataset to work\n",
    "            encoding = 'utf-8'\n",
    "        )   \n",
    "    )"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 10,
   "id": "4d126162",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+------+----+---------+----------+--------+--------+----+--------+\n",
      "|Origin|Dest|FlightNum|FlightDate|Max Year|Min Year|Year|Distance|\n",
      "+------+----+---------+----------+--------+--------+----+--------+\n",
      "|   IAD| TPA|      335|2008-01-03|    2008|    2008|2008|     810|\n",
      "|   IAD| TPA|     3231|2008-01-03|    2008|    2008|2008|     810|\n",
      "|   IND| BWI|      448|2008-01-03|    2008|    2008|2008|     515|\n",
      "|   IND| BWI|     1746|2008-01-03|    2008|    2008|2008|     515|\n",
      "|   IND| BWI|     3920|2008-01-03|    2008|    2008|2008|     515|\n",
      "|   IND| JAX|      378|2008-01-03|    2008|    2008|2008|     688|\n",
      "|   IND| LAS|      509|2008-01-03|    2008|    2008|2008|    1591|\n",
      "|   IND| LAS|      535|2008-01-03|    2008|    2008|2008|    1591|\n",
      "|   IND| MCI|       11|2008-01-03|    2008|    2008|2008|     451|\n",
      "|   IND| MCI|      810|2008-01-03|    2008|    2008|2008|     451|\n",
      "|   IND| MCO|      100|2008-01-03|    2008|    2008|2008|     828|\n",
      "|   IND| MCO|     1333|2008-01-03|    2008|    2008|2008|     828|\n",
      "|   IND| MDW|      829|2008-01-03|    2008|    2008|2008|     162|\n",
      "|   IND| MDW|     1016|2008-01-03|    2008|    2008|2008|     162|\n",
      "|   IND| MDW|     1827|2008-01-03|    2008|    2008|2008|     162|\n",
      "|   IND| MDW|     2272|2008-01-03|    2008|    2008|2008|     162|\n",
      "|   IND| PHX|      675|2008-01-03|    2008|    2008|2008|    1489|\n",
      "|   IND| PHX|     1144|2008-01-03|    2008|    2008|2008|    1489|\n",
      "|   IND| TPA|        4|2008-01-03|    2008|    2008|2008|     838|\n",
      "|   ISP| BWI|       54|2008-01-03|    2008|    2008|2008|     220|\n",
      "+------+----+---------+----------+--------+--------+----+--------+\n",
      "only showing top 20 rows\n",
      "\n"
     ]
    }
   ],
   "source": [
    "import datetime\n",
    "\n",
    "def flight_date_generator(year, month, day):\n",
    "    try:\n",
    "        return datetime.datetime.strptime(f\"{int(year):04d}{int(month):02d}{int(day):02d}\", \"%Y%m%d\").date()\n",
    "    except:\n",
    "        return None\n",
    "\n",
    "complete_date_udf = udf( flight_date_generator,DateType())\n",
    "\n",
    "transformed_df = (\n",
    "  flights_df.withColumn(\n",
    "    'FlightDate',\n",
    "    complete_date_udf(\n",
    "      flights_df['Year'],\n",
    "      flights_df['Month'],\n",
    "      flights_df['DayofMonth']\n",
    "    )\n",
    "  ).withColumn(\n",
    "      'Max Year', year(col('FlightDate'))\n",
    "  ).withColumn(\n",
    "      'Min Year', year(col('FlightDate'))\n",
    "  ).select(\n",
    "    'Origin',\n",
    "    'Dest',\n",
    "    'FlightNum',\n",
    "    'FlightDate',\n",
    "    'Max Year',\n",
    "    'Min Year',\n",
    "    'Year',\n",
    "    'Distance'\n",
    "  )\n",
    ")\n",
    "\n",
    "transformed_df.show()\n",
    "\n",
    "#learnings:\n",
    "  # the function has to be in core python and not use the pyspark functions\n",
    "  # the withcolumn transformation has to be first as the select is an action\n"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "20040522",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+------+----+---------+----------+----+------+--------+\n",
      "|Origin|Dest|FlightNum|FlightDate|Year|Decade|Distance|\n",
      "+------+----+---------+----------+----+------+--------+\n",
      "|   IAD| TPA|      335|2008-01-03|2008| 2000s|     810|\n",
      "|   IAD| TPA|     3231|2008-01-03|2008| 2000s|     810|\n",
      "|   IND| BWI|      448|2008-01-03|2008| 2000s|     515|\n",
      "|   IND| BWI|     1746|2008-01-03|2008| 2000s|     515|\n",
      "|   IND| BWI|     3920|2008-01-03|2008| 2000s|     515|\n",
      "+------+----+---------+----------+----+------+--------+\n",
      "only showing top 5 rows\n",
      "\n"
     ]
    }
   ],
   "source": [
    "# same transformation using case when and col object\n",
    "transformed_df.withColumn(\n",
    "    'Decade',\n",
    "    expr(\n",
    "        \"\"\"\n",
    "        Case \n",
    "            When Year between 2000 and 2010 Then '2000s'\n",
    "            else NULL\n",
    "        END\n",
    "        \"\"\"\n",
    "    )\n",
    "    ).select(\n",
    "    'Origin',\n",
    "    'Dest',\n",
    "    'FlightNum',\n",
    "    'FlightDate',\n",
    "    'Year',\n",
    "    'Decade',\n",
    "    'Distance'\n",
    ").show(5)"
   ]
  },
  {
   "cell_type": "markdown",
   "id": "97520172",
   "metadata": {},
   "source": []
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {
    "name": "ipython",
    "version": 3
   },
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.11.9"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
*
Â¤Ù 7dfb3569c81ec83f4ed0adfc85ec0b9c
õ”
3spark transformations/3. Misc Transformations.ipynb”{
 "cells": [
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "53910406",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+---------+--------+---+-----------+-----------+\n",
      "|FirstName|LastName|Age|       City|DateOfBirth|\n",
      "+---------+--------+---+-----------+-----------+\n",
      "|    Emily|   Davis| 29|    Houston| 1996-12-25|\n",
      "|     Jane|   Smith| 34|Los Angeles| 2010-12-30|\n",
      "|     John|     Doe| 28|   New York| 2006-12-12|\n",
      "|  Michael| Johnson| 31|    Phoenix| 1998-12-31|\n",
      "|      Sam|   Brown| 22|    Chicago| 1984-12-20|\n",
      "+---------+--------+---+-----------+-----------+\n",
      "\n"
     ]
    }
   ],
   "source": [
    "# Creating quick dataframe\n",
    "# Uniform the year \n",
    "# Drop the Duplicates\n",
    "\n",
    "from pyspark.sql import SparkSession\n",
    "from pyspark.sql.functions import *\n",
    "from pyspark.sql.types import *\n",
    "\n",
    "if __name__ == '__main__':\n",
    "\n",
    "    spark = (\n",
    "        SparkSession.builder\n",
    "        .appName('mis transformations')\n",
    "        .master('local[*]')\n",
    "        .getOrCreate()\n",
    "    )\n",
    "\n",
    "    data = [\n",
    "        ('John', 'Doe', 28, 'New York',2006,12,12),\n",
    "        ('Jane', 'Smith', 34, 'Los Angeles',2010,15,12),\n",
    "        ('Sam', 'Brown', 22, 'Chicago',84,20,12),\n",
    "        ('Emily', 'Davis', 29, 'Houston',96,25,12),\n",
    "        ('Michael', 'Johnson', 31, 'Phoenix',98,31,12),\n",
    "        ('Jane', 'Smith', 34, 'Los Angeles',2010,30,12)\n",
    "    ]\n",
    "\n",
    "    schema = StructType([\n",
    "        StructField('FirstName',StringType()),\n",
    "        StructField('LastName',StringType()),\n",
    "        StructField('Age',IntegerType()),\n",
    "        StructField('City',StringType()),\n",
    "        StructField('Year',IntegerType()),\n",
    "        StructField('Day',IntegerType()),\n",
    "        StructField('Month',IntegerType())\n",
    "    ]\n",
    "    )\n",
    "\n",
    "    spark_df = spark.createDataFrame(\n",
    "        data,\n",
    "        schema = schema\n",
    "    )\n",
    "\n",
    "    # Rectifiy the Date issue; we can see the pattern that if the year is 2 digit then its mostly from 1900s\n",
    "\n",
    "    date_rectified_df = (\n",
    "        spark_df.withColumn(\n",
    "        'Year',\n",
    "        when(\n",
    "            length(col('Year')) == 2,\n",
    "            col('Year') + 1900\n",
    "        ).otherwise(\n",
    "            col('Year')\n",
    "        )\n",
    "    )\n",
    "    )\n",
    "\n",
    "    # Add a incremental unique id\n",
    "\n",
    "    unique_id_df = (\n",
    "        date_rectified_df.withColumn(\n",
    "            'UniqueID',\n",
    "            monotonically_increasing_id()\n",
    "        )\n",
    "    ).select(\n",
    "        'UniqueID',\n",
    "        'FirstName',\n",
    "        'LastName',\n",
    "        'Age',\n",
    "        'City',\n",
    "        'Year'\n",
    "    )\n",
    "\n",
    "    # Showing Type casting error\n",
    "    # Type casting is useful when we inherit the data from files with issues\n",
    "    # when we define the dataframe its good to create the schema as well as we created \n",
    "\n",
    "    data2 = [\n",
    "        ('John', 'Doe', 28, 'New York','2006'),\n",
    "        ('Jane', 'Smith', 34, 'Los Angeles','2010'),\n",
    "        ('Sam', 'Brown', 22, 'Chicago','84'),\n",
    "        ('Emily', 'Davis', 29, 'Houston','96'),\n",
    "        ('Michael', 'Johnson', 31, 'Phoenix','98'),\n",
    "        ('Jane', 'Smith', 34, 'Los Angeles','2010')\n",
    "    ]\n",
    "\n",
    "    spark_df2 = spark.createDataFrame(\n",
    "        data2,\n",
    "        ['FirstName','LastName','Age','City','Year']                \n",
    "        ).withColumn(\n",
    "            'Year',\n",
    "            when (\n",
    "                length(col('Year')) == 2,\n",
    "                col('Year') + 1900\n",
    "            ).otherwise(\n",
    "                col('Year')\n",
    "            )\n",
    "        )\n",
    "#+---------+--------+---+-----------+------+\n",
    "#|FirstName|LastName|Age|       City|  Year|\n",
    "#+---------+--------+---+-----------+------+\n",
    "#|     John|     Doe| 28|   New York|  2006|\n",
    "#|     Jane|   Smith| 34|Los Angeles|  2010|\n",
    "#|      Sam|   Brown| 22|    Chicago|1984.0|\n",
    "#|    Emily|   Davis| 29|    Houston|1996.0|\n",
    "#|  Michael| Johnson| 31|    Phoenix|1998.0|\n",
    "#|     Jane|   Smith| 34|Los Angeles|  2010|\n",
    "#+---------+--------+---+-----------+------+\n",
    "    # The transformation that happenend here as there incorrect datatype and automatic type promotion by spark\n",
    "    # The year is string when we performed arithmetic opetation spark sql engine prtomoted it to float and after opetation the column was demoted to string and decimals wasnt removed  \n",
    "    # Solution is the Casting method\n",
    "\n",
    "# 2 Ways:\n",
    "    # Casting so with transformation so Spark dooest automatically promote or demote the datatype\n",
    "\n",
    "    spark_df2 = spark.createDataFrame(\n",
    "        data2,\n",
    "        ['FirstName','LastName','Age','City','Year']                \n",
    "        ).withColumn(\n",
    "            'Year',\n",
    "            when (\n",
    "                length(col('Year')) == 2,\n",
    "                col('Year').cast(IntegerType()) + 1900\n",
    "            ).otherwise(\n",
    "                col('Year')\n",
    "            )\n",
    "        )\n",
    "\n",
    "# +---------+--------+---+-----------+----+\n",
    "# |FirstName|LastName|Age|       City|Year|\n",
    "# +---------+--------+---+-----------+----+\n",
    "# |     John|     Doe| 28|   New York|2006|\n",
    "# |     Jane|   Smith| 34|Los Angeles|2010|\n",
    "# |      Sam|   Brown| 22|    Chicago|1984|\n",
    "# |    Emily|   Davis| 29|    Houston|1996|\n",
    "# |  Michael| Johnson| 31|    Phoenix|1998|\n",
    "# |     Jane|   Smith| 34|Los Angeles|2010|\n",
    "# +---------+--------+---+-----------+----+\n",
    "    # You dont see the decimals anymore\n",
    "    # Recommended approach\n",
    "\n",
    "    # Second Approach Change the schema format with casting in the beginning post the defining of the dataframe\n",
    "    spark_df2 = spark.createDataFrame(\n",
    "    data2,\n",
    "    ['FirstName','LastName','Age','City','Year']                \n",
    "    ).withColumn(\n",
    "        'FirstName',col('FirstName').cast(StringType())\n",
    "    ).withColumn(\n",
    "        'LastName',col('LastName').cast(StringType())\n",
    "    ).withColumn(\n",
    "        'Age',col('Age').cast(IntegerType())\n",
    "    ).withColumn(\n",
    "        'City',col('City').cast(StringType())\n",
    "    ).withColumn(\n",
    "        'Year',col('Year').cast(IntegerType())\n",
    "    ).withColumn(\n",
    "        'Year',\n",
    "        when (\n",
    "            length(col('Year')) == 2,\n",
    "            col('Year') + 1900\n",
    "        ).otherwise(\n",
    "            col('Year')\n",
    "        )\n",
    "    )\n",
    "\n",
    "# +---------+--------+---+-----------+----+\n",
    "# |FirstName|LastName|Age|       City|Year|\n",
    "# +---------+--------+---+-----------+----+\n",
    "# |     John|     Doe| 28|   New York|2006|\n",
    "# |     Jane|   Smith| 34|Los Angeles|2010|\n",
    "# |      Sam|   Brown| 22|    Chicago|1984|\n",
    "# |    Emily|   Davis| 29|    Houston|1996|\n",
    "# |  Michael| Johnson| 31|    Phoenix|1998|\n",
    "# |     Jane|   Smith| 34|Los Angeles|2010|\n",
    "# +---------+--------+---+-----------+----+\n",
    "\n",
    "    # Adding and removing Columns\n",
    "        #Adding New column by concating the month day and year as date of birth\n",
    "\n",
    "    date_rectified_df.withColumn(\n",
    "        'DateOfBirth',\n",
    "        to_date(\n",
    "            concat_ws(\n",
    "                '-',\n",
    "                col('Year'),\n",
    "                col('Month'),\n",
    "                col('Day')\n",
    "            ),\n",
    "            'yyyy-MM-dd'\n",
    "        )\n",
    "    )\n",
    "\n",
    " # Creating quick dataframe\n",
    "# Uniform the year \n",
    "# Drop the Duplicates\n",
    "\n",
    "from pyspark.sql import SparkSession\n",
    "from pyspark.sql.functions import *\n",
    "from pyspark.sql.types import *\n",
    "\n",
    "if __name__ == '__main__':\n",
    "\n",
    "    spark = (\n",
    "        SparkSession.builder\n",
    "        .appName('mis transformations')\n",
    "        .master('local[*]')\n",
    "        .getOrCreate()\n",
    "    )\n",
    "\n",
    "    data = [\n",
    "        ('John', 'Doe', 28, 'New York',2006,12,12),\n",
    "        ('Jane', 'Smith', 34, 'Los Angeles',2010,30,12),\n",
    "        ('Sam', 'Brown', 22, 'Chicago',84,20,12),\n",
    "        ('Emily', 'Davis', 29, 'Houston',96,25,12),\n",
    "        ('Michael', 'Johnson', 31, 'Phoenix',98,31,12),\n",
    "        ('Jane', 'Smith', 34, 'Los Angeles',2010,30,12)\n",
    "    ]\n",
    "\n",
    "    schema = StructType([\n",
    "        StructField('FirstName',StringType()),\n",
    "        StructField('LastName',StringType()),\n",
    "        StructField('Age',IntegerType()),\n",
    "        StructField('City',StringType()),\n",
    "        StructField('Year',IntegerType()),\n",
    "        StructField('Day',IntegerType()),\n",
    "        StructField('Month',IntegerType())\n",
    "    ]\n",
    "    )\n",
    "\n",
    "    spark_df = spark.createDataFrame(\n",
    "        data,\n",
    "        schema = schema\n",
    "    )\n",
    "\n",
    "    # Rectifiy the Date issue; we can see the pattern that if the year is 2 digit then its mostly from 1900s\n",
    "\n",
    "    date_rectified_df = (\n",
    "        spark_df.withColumn(\n",
    "        'Year',\n",
    "        when(\n",
    "            length(col('Year')) == 2,\n",
    "            col('Year') + 1900\n",
    "        ).otherwise(\n",
    "            col('Year')\n",
    "        )\n",
    "    )\n",
    "    )\n",
    "\n",
    "    # Add a incremental unique id\n",
    "\n",
    "    unique_id_df = (\n",
    "        date_rectified_df.withColumn(\n",
    "            'UniqueID',\n",
    "            monotonically_increasing_id()\n",
    "        )\n",
    "    ).select(\n",
    "        'UniqueID',\n",
    "        'FirstName',\n",
    "        'LastName',\n",
    "        'Age',\n",
    "        'City',\n",
    "        'Year'\n",
    "    )\n",
    "\n",
    "    # Showing Type casting error\n",
    "    # Type casting is useful when we inherit the data from files with issues\n",
    "    # when we define the dataframe its good to create the schema as well as we created \n",
    "\n",
    "    data2 = [\n",
    "        ('John', 'Doe', 28, 'New York','2006'),\n",
    "        ('Jane', 'Smith', 34, 'Los Angeles','2010'),\n",
    "        ('Sam', 'Brown', 22, 'Chicago','84'),\n",
    "        ('Emily', 'Davis', 29, 'Houston','96'),\n",
    "        ('Michael', 'Johnson', 31, 'Phoenix','98'),\n",
    "        ('Jane', 'Smith', 34, 'Los Angeles','2010')\n",
    "    ]\n",
    "\n",
    "    spark_df2 = spark.createDataFrame(\n",
    "        data2,\n",
    "        ['FirstName','LastName','Age','City','Year']                \n",
    "        ).withColumn(\n",
    "            'Year',\n",
    "            when (\n",
    "                length(col('Year')) == 2,\n",
    "                col('Year') + 1900\n",
    "            ).otherwise(\n",
    "                col('Year')\n",
    "            )\n",
    "        )\n",
    "#+---------+--------+---+-----------+------+\n",
    "#|FirstName|LastName|Age|       City|  Year|\n",
    "#+---------+--------+---+-----------+------+\n",
    "#|     John|     Doe| 28|   New York|  2006|\n",
    "#|     Jane|   Smith| 34|Los Angeles|  2010|\n",
    "#|      Sam|   Brown| 22|    Chicago|1984.0|\n",
    "#|    Emily|   Davis| 29|    Houston|1996.0|\n",
    "#|  Michael| Johnson| 31|    Phoenix|1998.0|\n",
    "#|     Jane|   Smith| 34|Los Angeles|  2010|\n",
    "#+---------+--------+---+-----------+------+\n",
    "    # The transformation that happenend here as there incorrect datatype and automatic type promotion by spark\n",
    "    # The year is string when we performed arithmetic opetation spark sql engine prtomoted it to float and after opetation the column was demoted to string and decimals wasnt removed  \n",
    "    # Solution is the Casting method\n",
    "\n",
    "# 2 Ways:\n",
    "    # Casting so with transformation so Spark dooest automatically promote or demote the datatype\n",
    "\n",
    "    spark_df2 = spark.createDataFrame(\n",
    "        data2,\n",
    "        ['FirstName','LastName','Age','City','Year']                \n",
    "        ).withColumn(\n",
    "            'Year',\n",
    "            when (\n",
    "                length(col('Year')) == 2,\n",
    "                col('Year').cast(IntegerType()) + 1900\n",
    "            ).otherwise(\n",
    "                col('Year')\n",
    "            )\n",
    "        )\n",
    "\n",
    "# +---------+--------+---+-----------+----+\n",
    "# |FirstName|LastName|Age|       City|Year|\n",
    "# +---------+--------+---+-----------+----+\n",
    "# |     John|     Doe| 28|   New York|2006|\n",
    "# |     Jane|   Smith| 34|Los Angeles|2010|\n",
    "# |      Sam|   Brown| 22|    Chicago|1984|\n",
    "# |    Emily|   Davis| 29|    Houston|1996|\n",
    "# |  Michael| Johnson| 31|    Phoenix|1998|\n",
    "# |     Jane|   Smith| 34|Los Angeles|2010|\n",
    "# +---------+--------+---+-----------+----+\n",
    "    # You dont see the decimals anymore\n",
    "    # Recommended approach\n",
    "\n",
    "    # Second Approach Change the schema format with casting in the beginning post the defining of the dataframe\n",
    "    spark_df2 = spark.createDataFrame(\n",
    "    data2,\n",
    "    ['FirstName','LastName','Age','City','Year']                \n",
    "    ).withColumn(\n",
    "        'FirstName',col('FirstName').cast(StringType())\n",
    "    ).withColumn(\n",
    "        'LastName',col('LastName').cast(StringType())\n",
    "    ).withColumn(\n",
    "        'Age',col('Age').cast(IntegerType())\n",
    "    ).withColumn(\n",
    "        'City',col('City').cast(StringType())\n",
    "    ).withColumn(\n",
    "        'Year',col('Year').cast(IntegerType())\n",
    "    ).withColumn(\n",
    "        'Year',\n",
    "        when (\n",
    "            length(col('Year')) == 2,\n",
    "            col('Year') + 1900\n",
    "        ).otherwise(\n",
    "            col('Year')\n",
    "        )\n",
    "    )\n",
    "\n",
    "# +---------+--------+---+-----------+----+\n",
    "# |FirstName|LastName|Age|       City|Year|\n",
    "# +---------+--------+---+-----------+----+\n",
    "# |     John|     Doe| 28|   New York|2006|\n",
    "# |     Jane|   Smith| 34|Los Angeles|2010|\n",
    "# |      Sam|   Brown| 22|    Chicago|1984|\n",
    "# |    Emily|   Davis| 29|    Houston|1996|\n",
    "# |  Michael| Johnson| 31|    Phoenix|1998|\n",
    "# |     Jane|   Smith| 34|Los Angeles|2010|\n",
    "# +---------+--------+---+-----------+----+\n",
    "\n",
    "    # Adding and removing Columns and dropping duplicates\n",
    "        #Adding New column by concating the month day and year as date of birth\n",
    "\n",
    "    date_rectified_df.withColumn(\n",
    "        'DateOfBirth',\n",
    "        to_date(\n",
    "            concat_ws(\n",
    "                '-',\n",
    "                col('Year'),\n",
    "                col('Month'),\n",
    "                col('Day')\n",
    "            ),\n",
    "            'yyyy-MM-dd'\n",
    "        )\n",
    "    ).drop(\n",
    "        'Year',\n",
    "        'Month',\n",
    "        'Day'\n",
    "    ).dropDuplicates(\n",
    "        ['FirstName',\n",
    "        'DateOfBirth']\n",
    "    ).sort(\n",
    "        [col('FirstName').asc(),\n",
    "        col('DateOfBirth').asc()]\n",
    "    ).show() \n",
    "\n",
    "# Concatenated transforation result\n",
    "# +---------+--------+---+-----------+----+---+-----+-----------+\n",
    "# |FirstName|LastName|Age|       City|Year|Day|Month|DateOfBirth|\n",
    "# +---------+--------+---+-----------+----+---+-----+-----------+\n",
    "# |     John|     Doe| 28|   New York|2006| 12|   12| 2006-12-12|\n",
    "# |     Jane|   Smith| 34|Los Angeles|2010| 15|   12| 2010-12-15|\n",
    "# |      Sam|   Brown| 22|    Chicago|1984| 20|   12| 1984-12-20|\n",
    "# |    Emily|   Davis| 29|    Houston|1996| 25|   12| 1996-12-25|\n",
    "# |  Michael| Johnson| 31|    Phoenix|1998| 31|   12| 1998-12-31|\n",
    "# |     Jane|   Smith| 34|Los Angeles|2010| 30|   12| 2010-12-30|\n",
    "# +---------+--------+---+-----------+----+---+-----+-----------+\n",
    "\n",
    "#Drop Column and Duplicate results\n",
    "# +---------+--------+---+-----------+-----------+\n",
    "# |FirstName|LastName|Age|       City|DateOfBirth|\n",
    "# +---------+--------+---+-----------+-----------+\n",
    "# |    Emily|   Davis| 29|    Houston| 1996-12-25|\n",
    "# |     Jane|   Smith| 34|Los Angeles| 2010-12-30|\n",
    "# |     John|     Doe| 28|   New York| 2006-12-12|\n",
    "# |  Michael| Johnson| 31|    Phoenix| 1998-12-31|\n",
    "# |      Sam|   Brown| 22|    Chicago| 1984-12-20|\n",
    "# +---------+--------+---+-----------+-----------+\n",
    "\n",
    "# Sorted by first name and date of birth\n",
    "# +---------+--------+---+-----------+-----------+\n",
    "# |FirstName|LastName|Age|       City|DateOfBirth|\n",
    "# +---------+--------+---+-----------+-----------+\n",
    "# |    Emily|   Davis| 29|    Houston| 1996-12-25|\n",
    "# |     Jane|   Smith| 34|Los Angeles| 2010-12-30|\n",
    "# |     John|     Doe| 28|   New York| 2006-12-12|\n",
    "# |  Michael| Johnson| 31|    Phoenix| 1998-12-31|\n",
    "# |      Sam|   Brown| 22|    Chicago| 1984-12-20|\n",
    "# +---------+--------+---+-----------+-----------+\n"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "8d8e87e3",
   "metadata": {},
   "outputs": [],
   "source": []
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {
    "name": "ipython",
    "version": 3
   },
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.11.9"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
*
Â¤Ù 58b442efca31851fb4c5f277b54fc1b6
ç…
2spark transformations/4. Spark Aggreagations.ipynbƒ…{
 "cells": [
  {
   "cell_type": "markdown",
   "id": "6dac64c2",
   "metadata": {},
   "source": [
    "# Aggreagations in Spark:\n",
    "- All agg in the spark are used using built in spark functions\n",
    "- As a rule of thumb remeber to use col() when we are doing any transformation on the col like year, concat, date, arithmetic operation etc but dont use col() when refering it to any function as string like for group by, window, partition by order by etc\n",
    "- Simple Agg:\n",
    "    - Simple agg is summarize the complete dataset\n",
    "    - returns the simgle row of data\n",
    "    - example cpunt, sum, avg, min, max \n",
    "    - general syntax format df.agg(\n",
    "        agg1,\n",
    "        agg2,\n",
    "        agg3\n",
    "    )\n",
    "- Grouping Agg\n",
    "    - this is synonym to the sql group by aggregates \n",
    "    - general syntax df.groupBy(\n",
    "        [col1,\n",
    "        col2]\n",
    "    ).agg(\n",
    "        agg1,\n",
    "        agg2\n",
    "    )\n",
    "- Windowing Agg\n",
    "    - Window aggregation means applying an aggregation function (like sum, avg, count, dense_rank, etc.) across a group of rows that are related to the current row, without collapsing them into a single row (unlike groupBy).\n",
    "    - It keeps the row-level granularity but calculates aggregated values across a defined \"window\" (partition)."
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 1,
   "id": "de616a40",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+----------+----+------+------+---+------+----+\n",
      "|total_bill| tip|   sex|smoker|day|  time|size|\n",
      "+----------+----+------+------+---+------+----+\n",
      "|     16.99|1.01|Female|    No|Sun|Dinner|   2|\n",
      "|     10.34|1.66|  Male|    No|Sun|Dinner|   3|\n",
      "|     21.01| 3.5|  Male|    No|Sun|Dinner|   3|\n",
      "|     23.68|3.31|  Male|    No|Sun|Dinner|   2|\n",
      "|     24.59|3.61|Female|    No|Sun|Dinner|   4|\n",
      "+----------+----+------+------+---+------+----+\n",
      "only showing top 5 rows\n",
      "\n",
      "root\n",
      " |-- total_bill: double (nullable = true)\n",
      " |-- tip: double (nullable = true)\n",
      " |-- sex: string (nullable = true)\n",
      " |-- smoker: string (nullable = true)\n",
      " |-- day: string (nullable = true)\n",
      " |-- time: string (nullable = true)\n",
      " |-- size: integer (nullable = true)\n",
      "\n"
     ]
    }
   ],
   "source": [
    "from pyspark.sql import SparkSession\n",
    "from pyspark.sql.functions import *\n",
    "from pyspark.sql.types import *\n",
    "\n",
    "if __name__ == '__main__':\n",
    "\n",
    "    spark = (\n",
    "        SparkSession.builder\n",
    "        .appName('Spark aggregations')\n",
    "        .master('local[*]')\n",
    "        .getOrCreate()\n",
    "    )\n",
    "\n",
    "    spark_df = (\n",
    "        spark\n",
    "            .read\n",
    "            .format('csv')\n",
    "            .option('header','true')\n",
    "            .option('inferSchema','true')\n",
    "            .load(\n",
    "                path = r'C:\\Users\\shubh\\OneDrive\\Documents\\Visual Studio 2017\\datasets\\tips.csv',\n",
    "                encoder = 'utf-8'\n",
    "            )\n",
    "    )\n",
    "\n",
    "    spark_df.show(5)\n",
    "    spark_df.printSchema()"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 8,
   "id": "f1ef3f58",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+-----------+----------+---------+-------+\n",
      "|recordCount|totalBills|totalTips|avgTips|\n",
      "+-----------+----------+---------+-------+\n",
      "|        244|    4828.0|    732.0|    3.0|\n",
      "+-----------+----------+---------+-------+\n",
      "\n"
     ]
    }
   ],
   "source": [
    "# Simple Aggregation: \n",
    "\n",
    "spark_df.select(\n",
    "    count('*').alias('recordCount'),\n",
    "    round(sum(col('total_bill')),0).alias('totalBills'),\n",
    "    round(sum(col('tip')),0).alias('totalTips'),\n",
    "    round(avg(col('tip')),0).alias('avgTips')\n",
    ").show()"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 9,
   "id": "a7112175",
   "metadata": {},
   "outputs": [
    {
     "ename": "AnalysisException",
     "evalue": "[MISSING_GROUP_BY] The query does not include a GROUP BY clause. Add GROUP BY or turn it into the window functions using OVER clauses.;\nAggregate [total_bill#17, tip#18, sex#19, smoker#20, day#21, time#22, size#23, count(total_bill#17) AS recordCount#281L]\n+- Relation [total_bill#17,tip#18,sex#19,smoker#20,day#21,time#22,size#23] csv\n",
     "output_type": "error",
     "traceback": [
      "\u001b[31m---------------------------------------------------------------------------\u001b[39m",
      "\u001b[31mAnalysisException\u001b[39m                         Traceback (most recent call last)",
      "\u001b[36mCell\u001b[39m\u001b[36m \u001b[39m\u001b[32mIn[9]\u001b[39m\u001b[32m, line 1\u001b[39m\n\u001b[32m----> \u001b[39m\u001b[32m1\u001b[39m \u001b[43mspark_df\u001b[49m\u001b[43m.\u001b[49m\u001b[43mwithColumn\u001b[49m\u001b[43m(\u001b[49m\n\u001b[32m      2\u001b[39m \u001b[43m    \u001b[49m\u001b[33;43m'\u001b[39;49m\u001b[33;43mrecordCount\u001b[39;49m\u001b[33;43m'\u001b[39;49m\u001b[43m,\u001b[49m\u001b[43mcount\u001b[49m\u001b[43m(\u001b[49m\u001b[43mcol\u001b[49m\u001b[43m(\u001b[49m\u001b[33;43m'\u001b[39;49m\u001b[33;43mtotal_bill\u001b[39;49m\u001b[33;43m'\u001b[39;49m\u001b[43m)\u001b[49m\u001b[43m)\u001b[49m\n\u001b[32m      3\u001b[39m \u001b[43m)\u001b[49m.withColumn(\n\u001b[32m      4\u001b[39m     \u001b[33m'\u001b[39m\u001b[33mtotalBillAmount\u001b[39m\u001b[33m'\u001b[39m,\u001b[38;5;28msum\u001b[39m(col(\u001b[33m'\u001b[39m\u001b[33mtotal_bill\u001b[39m\u001b[33m'\u001b[39m))\n\u001b[32m      5\u001b[39m ).withColumn(\n\u001b[32m      6\u001b[39m     \u001b[33m'\u001b[39m\u001b[33mtotalTips\u001b[39m\u001b[33m'\u001b[39m,\u001b[38;5;28msum\u001b[39m(col(\u001b[33m'\u001b[39m\u001b[33mtip\u001b[39m\u001b[33m'\u001b[39m))\n\u001b[32m      7\u001b[39m ).show()\n",
      "\u001b[36mFile \u001b[39m\u001b[32mC:\\spark-3.5.5\\python\\pyspark\\sql\\dataframe.py:5176\u001b[39m, in \u001b[36mDataFrame.withColumn\u001b[39m\u001b[34m(self, colName, col)\u001b[39m\n\u001b[32m   5171\u001b[39m \u001b[38;5;28;01mif\u001b[39;00m \u001b[38;5;129;01mnot\u001b[39;00m \u001b[38;5;28misinstance\u001b[39m(col, Column):\n\u001b[32m   5172\u001b[39m     \u001b[38;5;28;01mraise\u001b[39;00m PySparkTypeError(\n\u001b[32m   5173\u001b[39m         error_class=\u001b[33m\"\u001b[39m\u001b[33mNOT_COLUMN\u001b[39m\u001b[33m\"\u001b[39m,\n\u001b[32m   5174\u001b[39m         message_parameters={\u001b[33m\"\u001b[39m\u001b[33marg_name\u001b[39m\u001b[33m\"\u001b[39m: \u001b[33m\"\u001b[39m\u001b[33mcol\u001b[39m\u001b[33m\"\u001b[39m, \u001b[33m\"\u001b[39m\u001b[33marg_type\u001b[39m\u001b[33m\"\u001b[39m: \u001b[38;5;28mtype\u001b[39m(col).\u001b[34m__name__\u001b[39m},\n\u001b[32m   5175\u001b[39m     )\n\u001b[32m-> \u001b[39m\u001b[32m5176\u001b[39m \u001b[38;5;28;01mreturn\u001b[39;00m DataFrame(\u001b[38;5;28;43mself\u001b[39;49m\u001b[43m.\u001b[49m\u001b[43m_jdf\u001b[49m\u001b[43m.\u001b[49m\u001b[43mwithColumn\u001b[49m\u001b[43m(\u001b[49m\u001b[43mcolName\u001b[49m\u001b[43m,\u001b[49m\u001b[43m \u001b[49m\u001b[43mcol\u001b[49m\u001b[43m.\u001b[49m\u001b[43m_jc\u001b[49m\u001b[43m)\u001b[49m, \u001b[38;5;28mself\u001b[39m.sparkSession)\n",
      "\u001b[36mFile \u001b[39m\u001b[32mC:\\spark-3.5.5\\python\\lib\\py4j-0.10.9.7-src.zip\\py4j\\java_gateway.py:1322\u001b[39m, in \u001b[36mJavaMember.__call__\u001b[39m\u001b[34m(self, *args)\u001b[39m\n\u001b[32m   1316\u001b[39m command = proto.CALL_COMMAND_NAME +\\\n\u001b[32m   1317\u001b[39m     \u001b[38;5;28mself\u001b[39m.command_header +\\\n\u001b[32m   1318\u001b[39m     args_command +\\\n\u001b[32m   1319\u001b[39m     proto.END_COMMAND_PART\n\u001b[32m   1321\u001b[39m answer = \u001b[38;5;28mself\u001b[39m.gateway_client.send_command(command)\n\u001b[32m-> \u001b[39m\u001b[32m1322\u001b[39m return_value = \u001b[43mget_return_value\u001b[49m\u001b[43m(\u001b[49m\n\u001b[32m   1323\u001b[39m \u001b[43m    \u001b[49m\u001b[43manswer\u001b[49m\u001b[43m,\u001b[49m\u001b[43m \u001b[49m\u001b[38;5;28;43mself\u001b[39;49m\u001b[43m.\u001b[49m\u001b[43mgateway_client\u001b[49m\u001b[43m,\u001b[49m\u001b[43m \u001b[49m\u001b[38;5;28;43mself\u001b[39;49m\u001b[43m.\u001b[49m\u001b[43mtarget_id\u001b[49m\u001b[43m,\u001b[49m\u001b[43m \u001b[49m\u001b[38;5;28;43mself\u001b[39;49m\u001b[43m.\u001b[49m\u001b[43mname\u001b[49m\u001b[43m)\u001b[49m\n\u001b[32m   1325\u001b[39m \u001b[38;5;28;01mfor\u001b[39;00m temp_arg \u001b[38;5;129;01min\u001b[39;00m temp_args:\n\u001b[32m   1326\u001b[39m     \u001b[38;5;28;01mif\u001b[39;00m \u001b[38;5;28mhasattr\u001b[39m(temp_arg, \u001b[33m\"\u001b[39m\u001b[33m_detach\u001b[39m\u001b[33m\"\u001b[39m):\n",
      "\u001b[36mFile \u001b[39m\u001b[32mC:\\spark-3.5.5\\python\\pyspark\\errors\\exceptions\\captured.py:185\u001b[39m, in \u001b[36mcapture_sql_exception.<locals>.deco\u001b[39m\u001b[34m(*a, **kw)\u001b[39m\n\u001b[32m    181\u001b[39m converted = convert_exception(e.java_exception)\n\u001b[32m    182\u001b[39m \u001b[38;5;28;01mif\u001b[39;00m \u001b[38;5;129;01mnot\u001b[39;00m \u001b[38;5;28misinstance\u001b[39m(converted, UnknownException):\n\u001b[32m    183\u001b[39m     \u001b[38;5;66;03m# Hide where the exception came from that shows a non-Pythonic\u001b[39;00m\n\u001b[32m    184\u001b[39m     \u001b[38;5;66;03m# JVM exception message.\u001b[39;00m\n\u001b[32m--> \u001b[39m\u001b[32m185\u001b[39m     \u001b[38;5;28;01mraise\u001b[39;00m converted \u001b[38;5;28;01mfrom\u001b[39;00m\u001b[38;5;250m \u001b[39m\u001b[38;5;28;01mNone\u001b[39;00m\n\u001b[32m    186\u001b[39m \u001b[38;5;28;01melse\u001b[39;00m:\n\u001b[32m    187\u001b[39m     \u001b[38;5;28;01mraise\u001b[39;00m\n",
      "\u001b[31mAnalysisException\u001b[39m: [MISSING_GROUP_BY] The query does not include a GROUP BY clause. Add GROUP BY or turn it into the window functions using OVER clauses.;\nAggregate [total_bill#17, tip#18, sex#19, smoker#20, day#21, time#22, size#23, count(total_bill#17) AS recordCount#281L]\n+- Relation [total_bill#17,tip#18,sex#19,smoker#20,day#21,time#22,size#23] csv\n"
     ]
    }
   ],
   "source": [
    "spark_df.withColumn(\n",
    "    'recordCount',count(col('total_bill'))\n",
    ").withColumn(\n",
    "    'totalBillAmount',sum(col('total_bill'))\n",
    ").withColumn(\n",
    "    'totalTips',sum(col('tip'))\n",
    ").show()\n",
    "\n",
    "# we cannot do agg using withColumn because it returns a new column in the data frame with transformations but since aggregation are scaler this doens make sense\n",
    "\n",
    "# You can use withColumn() for:\n",
    "# Row-level transformations, i.e., logic applied to each row:\n",
    "\n",
    "# when/otherwise (like SQL CASE WHEN)\n",
    "\n",
    "# to_date, date_add, datediff, etc.\n",
    "\n",
    "# concat, substring, regexp_replace, etc.\n",
    "\n",
    "# udf-based transformations\n",
    "\n",
    "# Arithmetic or logic using col() expressions"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 61,
   "id": "ac2e0439",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+-----------+-----------------+---------+\n",
      "|recordCount|  totalBillAmount|totalTips|\n",
      "+-----------+-----------------+---------+\n",
      "|        244|4827.770000000001|   731.58|\n",
      "+-----------+-----------------+---------+\n",
      "\n"
     ]
    }
   ],
   "source": [
    "spark_df.agg(\n",
    "   count(col('total_bill')).alias('recordCount'),\n",
    "    sum(col('total_bill')).alias('totalBillAmount'),\n",
    "    sum(col('tip')).alias('totalTips')\n",
    ").show()\n"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 16,
   "id": "e6a9a28d",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+------+------+----------+-----------+----------+\n",
      "|  time|   sex|averageTip|averageBill|tipPercent|\n",
      "+------+------+----------+-----------+----------+\n",
      "|Dinner|  Male|      3.14|      21.46|     14.63|\n",
      "|Dinner|Female|       3.0|      19.21|     15.62|\n",
      "| Lunch|  Male|      2.88|      18.05|     15.96|\n",
      "| Lunch|Female|      2.58|      16.34|     15.79|\n",
      "+------+------+----------+-----------+----------+\n",
      "\n"
     ]
    }
   ],
   "source": [
    "\n",
    "# Grouped Aggregation:\n",
    "# Returns better results as per slicig and dicing requirements\n",
    "\n",
    "# use case lets find avg tips and avg bill by time and sex\n",
    "# after group by we cannot use select as its a dataframe method and after grouping it becomes grouped dataframe object\n",
    "\n",
    "\n",
    "# spark_df.groupBy(['time','sex']).select(\n",
    "#     'time',\n",
    "#     'sex',\n",
    "#     round(avg(col('tip'))).alias('averageTip'),\n",
    "#     round(avg(col('total_bill'))).alias('averageBill')\n",
    "# ).show()\n",
    "\n",
    "spark_df.groupBy(['time', 'sex']).agg(\n",
    "    round(avg(col('tip')), 2).alias('averageTip'),\n",
    "    round(avg(col('total_bill')), 2).alias('averageBill'),\n",
    "    round(((col('averageTip')/col('averageBill'))*100),2).alias('tipPercent')\n",
    ").orderBy(col('averageBill').desc()).show()"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 31,
   "id": "498a3aab",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+--------------------+-------+---------------+-------------+--------------+----------+---------+----------+----------+----------+---------+-------------+----------+------------+\n",
      "|              Region|Country|      Item Type|Sales Channel|Order Priority|Order Date| Order ID| Ship Date|Units Sold|Unit Price|Unit Cost|Total Revenue|Total Cost|Total Profit|\n",
      "+--------------------+-------+---------------+-------------+--------------+----------+---------+----------+----------+----------+---------+-------------+----------+------------+\n",
      "|Australia and Oce...|  Palau|Office Supplies|       Online|             H|2016-03-06|517073523|2016-03-26|      2401|    651.21|   524.96|   1563555.21| 1260429.0|   303126.25|\n",
      "|              Europe| Poland|      Beverages|       Online|             L|2010-04-18|380507028|2010-05-26|      9340|     47.45|    31.79|     443183.0|  296918.6|    146264.4|\n",
      "|       North America| Canada|         Cereal|       Online|             M|2015-01-08|504055583|2015-01-31|       103|     205.7|   117.11|      21187.1|  12062.33|     9124.77|\n",
      "|              Europe|Belarus|         Snacks|       Online|             C|2014-01-19|954955518|2014-02-27|      1414|    152.58|    97.44|    215748.12| 137780.16|    77967.96|\n",
      "|Middle East and N...|   Oman|         Cereal|      Offline|             H|2019-04-26|970755660|2019-06-02|      7027|     205.7|   117.11|    1445453.9|  822932.0|   622521.94|\n",
      "+--------------------+-------+---------------+-------------+--------------+----------+---------+----------+----------+----------+---------+-------------+----------+------------+\n",
      "only showing top 5 rows\n",
      "\n",
      "root\n",
      " |-- Region: string (nullable = true)\n",
      " |-- Country: string (nullable = true)\n",
      " |-- Item Type: string (nullable = true)\n",
      " |-- Sales Channel: string (nullable = true)\n",
      " |-- Order Priority: string (nullable = true)\n",
      " |-- Order Date: date (nullable = true)\n",
      " |-- Order ID: integer (nullable = true)\n",
      " |-- Ship Date: date (nullable = true)\n",
      " |-- Units Sold: integer (nullable = true)\n",
      " |-- Unit Price: float (nullable = true)\n",
      " |-- Unit Cost: float (nullable = true)\n",
      " |-- Total Revenue: double (nullable = true)\n",
      " |-- Total Cost: float (nullable = true)\n",
      " |-- Total Profit: float (nullable = true)\n",
      "\n"
     ]
    }
   ],
   "source": [
    "\n",
    "schema = StructType([\n",
    "    StructField ('Region',StringType()),\n",
    "    StructField ('Country',StringType()),\n",
    "    StructField ('Item Type',StringType()),\n",
    "    StructField ('Sales Channel',StringType()),\n",
    "    StructField ('Order Priority',StringType()),\n",
    "    StructField ('Order Date',StringType()),\n",
    "    StructField ('Order ID',IntegerType()),\n",
    "    StructField ('Ship Date',StringType()),\n",
    "    StructField ('Units Sold',IntegerType()),\n",
    "    StructField ('Unit Price',FloatType()),\n",
    "    StructField ('Unit Cost',FloatType()),\n",
    "    StructField ('Total Revenue',DoubleType()),\n",
    "    StructField ('Total Cost',FloatType()),\n",
    "    StructField ('Total Profit',FloatType())\n",
    "])\n",
    "\n",
    "sales_df = (\n",
    "    spark.read\n",
    "        .format('csv')\n",
    "        .option('inferSchema','true')\n",
    "        .option('header','true')\n",
    "        .load(\n",
    "            path = r'C:\\Users\\shubh\\OneDrive\\Documents\\Visual Studio 2017\\datasets\\5M Sale Transaction.csv',\n",
    "            encoder = 'utf-8',\n",
    "            schema = schema\n",
    "        )\n",
    ")\n",
    "\n",
    "spark.sql(\"SET spark.sql.legacy.timeParserPolicy = LEGACY\")\n",
    "# gotta transform the data from string to date using function\n",
    "sales_df_transformed = sales_df.withColumn(\n",
    "    'Order Date',to_date('Order Date','MM/dd/yyyy')\n",
    ").withColumn(\n",
    "    'Ship Date',to_date('Ship Date','MM/dd/yyyy')\n",
    ")\n",
    "\n",
    "sales_df_transformed.show(5)\n",
    "sales_df_transformed.printSchema()"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 32,
   "id": "1689ade4",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+----------+-----------+---------+-------------+--------------+\n",
      "|   Country|weekOfOrder|numOrders|totalQuantity|  totalRevenue|\n",
      "+----------+-----------+---------+-------------+--------------+\n",
      "|Montenegro|         20|      545|      2895253|9.8321366431E8|\n",
      "|     Gabon|         16|      558|      2849656|9.5522715972E8|\n",
      "|  Malaysia|         23|      536|      2775604|9.5298383403E8|\n",
      "|   Ireland|         24|      537|      2718680|9.5014640829E8|\n",
      "|   Ireland|         32|      536|      2908891|9.4802659849E8|\n",
      "+----------+-----------+---------+-------------+--------------+\n",
      "only showing top 5 rows\n",
      "\n"
     ]
    }
   ],
   "source": [
    "# exaple to create a new field and then perform agg with grouping on that field\n",
    "sales_df_transformed.withColumn(\n",
    "    'weekOfOrder',weekofyear(col('Order Date'))\n",
    ").groupBy(\n",
    "    [col('Country'),col('weekOfOrder')]\n",
    ").agg(\n",
    "    count(col('Order ID')).alias('numOrders'),\n",
    "    sum(col('Units Sold')).alias('totalQuantity'),\n",
    "    round(sum(col('Total revenue')),2).alias('totalRevenue')\n",
    ").orderBy(col('totalRevenue').desc()).show(5)"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "08595181",
   "metadata": {},
   "outputs": [],
   "source": [
    "# Windowed Aggregations\n",
    "# example to find week on week running total using sql first\n",
    "spark.sql(\"DROP VIEW IF EXISTS global_temp.sales_view\")\n",
    "sales_df_transformed.createGlobalTempView('sales_view')\n",
    "\n"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 49,
   "id": "f518051e",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+-----------+----+-----------+-------------+--------------------+--------------------+\n",
      "|    Country|week|numInvoices|totalQuantity|          totalValue|        runningTotal|\n",
      "+-----------+----+-----------+-------------+--------------------+--------------------+\n",
      "|Afghanistan|   9|         44|       229879|       8.764520492E7|       8.764520492E7|\n",
      "|Afghanistan|  10|         52|       270470| 7.351244774000001E7|1.6115765266000003E8|\n",
      "|Afghanistan|  11|         50|       288696| 8.902117754000002E7|2.5017883020000005E8|\n",
      "|Afghanistan|  12|         52|       288001|       5.803784811E7|3.0821667831000006E8|\n",
      "|Afghanistan|  13|         18|       107396|3.1638664630000003E7|3.3985534294000006E8|\n",
      "|    Albania|   9|         41|       214742|6.1229220059999995E7|6.1229220059999995E7|\n",
      "|    Albania|  10|         42|       270596| 5.151935969999999E7|1.1274857975999999E8|\n",
      "|    Albania|  11|         53|       269077| 6.478094346000001E7|      1.7752952322E8|\n",
      "|    Albania|  12|         47|       249395|       5.444069947E7|      2.3197022269E8|\n",
      "|    Albania|  13|         21|        92941|       2.572771128E7|      2.5769793397E8|\n",
      "|    Algeria|   9|         42|       173358|       3.566383594E7|       3.566383594E7|\n",
      "|    Algeria|  10|         47|       194244| 5.420026103000001E7|       8.986409697E7|\n",
      "|    Algeria|  11|         49|       238431|4.0464368349999994E7|      1.3032846532E8|\n",
      "|    Algeria|  12|         52|       294106|       8.660441384E7|      2.1693287916E8|\n",
      "|    Algeria|  13|         22|       129822|       5.270157008E7|      2.6963444924E8|\n",
      "|    Andorra|   9|         54|       230070|       6.041962543E7|       6.041962543E7|\n",
      "|    Andorra|  10|         50|       210648| 6.052708668000001E7|1.2094671211000001E8|\n",
      "|    Andorra|  11|         41|       203687|       4.796848105E7|1.6891519316000003E8|\n",
      "|    Andorra|  12|         44|       261814|1.0546077722999997E8|      2.7437597039E8|\n",
      "|    Andorra|  13|         16|        91630|4.7677879720000006E7|      3.2205385011E8|\n",
      "+-----------+----+-----------+-------------+--------------------+--------------------+\n",
      "only showing top 20 rows\n",
      "\n"
     ]
    }
   ],
   "source": [
    "# trying first with spark sql \n",
    "spark.sql(\n",
    "    \"\"\"\n",
    "    WITH cte as (\n",
    "    SELECT\n",
    "        Country,\n",
    "        weekofyear(CAST(`Order Date` AS DATE)) AS week,\n",
    "        COUNT(`Order ID`) AS numInvoices,\n",
    "        SUM(`Units Sold`) AS totalQuantity,\n",
    "        SUM(`Total Revenue`) AS totalValue    \n",
    "    FROM \n",
    "        sales_view\n",
    "    WHERE \n",
    "        Year(`Order Date`) = 2010\n",
    "        AND MONth(`Order Date`) = 03\n",
    "    GROUP BY\n",
    "        Country,\n",
    "        weekofyear(CAST(`Order Date` AS DATE))\n",
    "    Order By Country, week)\n",
    "    Select\n",
    "        *,\n",
    "        sum(totalValue) over (\n",
    "            partition by Country order by week asc\n",
    "        ) as runningTotal\n",
    "    From cte\n",
    "    \"\"\"\n",
    ").show()\n",
    "# we have to use `` as '' this is considered string and function fails also if there are no space we can use without any quotation\n"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 65,
   "id": "81ec77d7",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+-----------+-----------+---------+-------------+--------------+--------------+\n",
      "|    Country|weekOfOrder|numOrders|totalQuantity|  totalRevenue|  runningTotal|\n",
      "+-----------+-----------+---------+-------------+--------------+--------------+\n",
      "|Afghanistan|          9|       44|       229879| 8.764520492E7| 8.764520492E7|\n",
      "|Afghanistan|         10|       52|       270470| 7.351244774E7|1.6115765266E8|\n",
      "|Afghanistan|         11|       50|       288696| 8.902117754E7| 2.501788302E8|\n",
      "|Afghanistan|         12|       52|       288001| 5.803784811E7|3.0821667831E8|\n",
      "|Afghanistan|         13|       18|       107396| 3.163866463E7|3.3985534294E8|\n",
      "|    Albania|          9|       41|       214742| 6.122922006E7| 6.122922006E7|\n",
      "|    Albania|         10|       42|       270596|  5.15193597E7|1.1274857976E8|\n",
      "|    Albania|         11|       53|       269077| 6.478094346E7|1.7752952322E8|\n",
      "|    Albania|         12|       47|       249395| 5.444069947E7|2.3197022269E8|\n",
      "|    Albania|         13|       21|        92941| 2.572771128E7|2.5769793397E8|\n",
      "|    Algeria|          9|       42|       173358| 3.566383594E7| 3.566383594E7|\n",
      "|    Algeria|         10|       47|       194244| 5.420026103E7| 8.986409697E7|\n",
      "|    Algeria|         11|       49|       238431| 4.046436835E7|1.3032846532E8|\n",
      "|    Algeria|         12|       52|       294106| 8.660441384E7|2.1693287916E8|\n",
      "|    Algeria|         13|       22|       129822| 5.270157008E7|2.6963444924E8|\n",
      "|    Andorra|          9|       54|       230070| 6.041962543E7| 6.041962543E7|\n",
      "|    Andorra|         10|       50|       210648| 6.052708668E7|1.2094671211E8|\n",
      "|    Andorra|         11|       41|       203687| 4.796848105E7|1.6891519316E8|\n",
      "|    Andorra|         12|       44|       261814|1.0546077723E8|2.7437597039E8|\n",
      "|    Andorra|         13|       16|        91630| 4.767787972E7|3.2205385011E8|\n",
      "+-----------+-----------+---------+-------------+--------------+--------------+\n",
      "only showing top 20 rows\n",
      "\n"
     ]
    }
   ],
   "source": [
    "from pyspark.sql.window import Window\n",
    "\n",
    "sales_df_transformed.filter(\n",
    "    (year('Order Date') == 2010) & (month('Order Date') == 3)\n",
    ").withColumn(\n",
    "    'weekOfOrder',weekofyear(col('Order Date'))\n",
    ").groupBy(\n",
    "    ['Country','weekOfOrder']\n",
    ").agg(\n",
    "    count(col('Order ID')).alias('numOrders'),\n",
    "    sum(col('Units Sold')).alias('totalQuantity'),\n",
    "    round(sum(col('Total Revenue')),2).alias('totalRevenue')\n",
    ").orderBy(\n",
    "    col('totalRevenue').desc()\n",
    ").withColumn(\n",
    "    'runningTotal',\n",
    "    sum(col('totalRevenue')).over(\n",
    "        Window.partitionBy(\n",
    "            'Country'\n",
    "        ).orderBy(\n",
    "            'weekOfOrder'\n",
    "        )\n",
    "    )\n",
    ").show()"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "bfb37912",
   "metadata": {},
   "outputs": [],
   "source": [
    "# another example to find top 5 country by region for total_revenue and if same rank by profit margin for the year 2016 march month"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 67,
   "id": "e2064f7f",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+--------------------+-------+---------------+-------------+--------------+----------+---------+----------+----------+----------+---------+-------------+----------+------------+\n",
      "|              Region|Country|      Item Type|Sales Channel|Order Priority|Order Date| Order ID| Ship Date|Units Sold|Unit Price|Unit Cost|Total Revenue|Total Cost|Total Profit|\n",
      "+--------------------+-------+---------------+-------------+--------------+----------+---------+----------+----------+----------+---------+-------------+----------+------------+\n",
      "|Australia and Oce...|  Palau|Office Supplies|       Online|             H|2016-03-06|517073523|2016-03-26|      2401|    651.21|   524.96|   1563555.21| 1260429.0|   303126.25|\n",
      "|              Europe| Poland|      Beverages|       Online|             L|2010-04-18|380507028|2010-05-26|      9340|     47.45|    31.79|     443183.0|  296918.6|    146264.4|\n",
      "|       North America| Canada|         Cereal|       Online|             M|2015-01-08|504055583|2015-01-31|       103|     205.7|   117.11|      21187.1|  12062.33|     9124.77|\n",
      "|              Europe|Belarus|         Snacks|       Online|             C|2014-01-19|954955518|2014-02-27|      1414|    152.58|    97.44|    215748.12| 137780.16|    77967.96|\n",
      "|Middle East and N...|   Oman|         Cereal|      Offline|             H|2019-04-26|970755660|2019-06-02|      7027|     205.7|   117.11|    1445453.9|  822932.0|   622521.94|\n",
      "+--------------------+-------+---------------+-------------+--------------+----------+---------+----------+----------+----------+---------+-------------+----------+------------+\n",
      "only showing top 5 rows\n",
      "\n"
     ]
    }
   ],
   "source": [
    "sales_df_transformed.show(5)"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 70,
   "id": "309f29e9",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+--------------------+--------------------+--------------------+-----------------+----+\n",
      "|              Region|             Country|        totalRevenue|totalProfitMargin|Rank|\n",
      "+--------------------+--------------------+--------------------+-----------------+----+\n",
      "|                Asia|              Bhutan|4.1906714101000005E8|75.61299055704819|   1|\n",
      "|                Asia|            Mongolia|      3.6116925598E8|67.67414230840438|   2|\n",
      "|                Asia|           Singapore|3.5950970765999997E8| 73.4750026546758|   3|\n",
      "|Australia and Oce...|               Tonga|3.4420216186999995E8|67.58031595391664|   1|\n",
      "|Australia and Oce...|                Fiji|3.4196462662999994E8|72.02509018983733|   2|\n",
      "|Australia and Oce...|         New Zealand|      3.4134434464E8|78.38372755054573|   3|\n",
      "|Central America a...|             Grenada|3.2272678528999996E8|64.79109626833556|   1|\n",
      "|Central America a...|                Cuba|      3.1608106588E8|74.58269993889917|   2|\n",
      "|Central America a...|           Guatemala|      3.1563886009E8|78.28083915851667|   3|\n",
      "|              Europe|            Moldova |       3.819153486E8|70.72374211675886|   1|\n",
      "|              Europe|             Denmark|      3.7883061336E8|68.39923543616601|   2|\n",
      "|              Europe|       Liechtenstein|3.6284598438000005E8|80.58358255597719|   3|\n",
      "|Middle East and N...|                Oman|      3.5961199201E8|76.49907977230902|   1|\n",
      "|Middle East and N...|              Turkey|       3.571732748E8|70.22846422276304|   2|\n",
      "|Middle East and N...|                Iraq|      3.4262529074E8|65.82215550245172|   3|\n",
      "|       North America|United States of ...|3.1338260479999995E8|75.69499516596073|   1|\n",
      "|       North America|              Mexico|      2.6917197001E8|67.64851949739435|   2|\n",
      "|       North America|           Greenland|2.5620391453000003E8|75.50985413917144|   3|\n",
      "|  Sub-Saharan Africa|          The Gambia|      4.1275756721E8|76.36941708749093|   1|\n",
      "|  Sub-Saharan Africa|               Niger| 3.472909191999999E8|71.62990487769584|   2|\n",
      "+--------------------+--------------------+--------------------+-----------------+----+\n",
      "only showing top 20 rows\n",
      "\n"
     ]
    }
   ],
   "source": [
    "sales_df_transformed.filter(\n",
    "    (year(col('Order Date')) == 2016) & (month(col('Order Date')) == 3)\n",
    ").withColumn(\n",
    "    'profitMargin',\n",
    "    (col('Total Profit')/col('Total Revenue'))\n",
    ").groupBy(\n",
    "    [\n",
    "        'Region',\n",
    "        'Country'\n",
    "    ]\n",
    ").agg(\n",
    "    sum(col('Total Revenue')).alias('totalRevenue'),\n",
    "    sum(col('profitMargin')).alias('totalProfitMargin')\n",
    ").withColumn(\n",
    "    'Rank',\n",
    "    dense_rank().over(\n",
    "        Window.partitionBy(\n",
    "            'Region'\n",
    "        ).orderBy(\n",
    "           [\n",
    "               col('totalRevenue').desc(),\n",
    "               col('totalProfitMargin').desc()\n",
    "           ] \n",
    "        )\n",
    "    )\n",
    ").filter(\n",
    "    col('Rank') <= 3\n",
    ").show()\n"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "9a25cc70",
   "metadata": {},
   "outputs": [],
   "source": []
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {
    "name": "ipython",
    "version": 3
   },
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.11.9"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
*
Â¤Ù 8e4cd9641ed4484a198277634b2f49ce
òD
*spark transformations/5. Spark Joins.ipynb—D{
 "cells": [
  {
   "cell_type": "markdown",
   "id": "2dacc540",
   "metadata": {},
   "source": [
    "%md\n",
    "# Joins \n",
    "- joins are used while working with 2 dataframes\n",
    "- we use this to join left dataframe with right dataframe\n",
    "- To do so we need to specify tables name, join expression and type of join\n",
    "- example: df_1.join(df_2,df_1.col1 == df_2.col2,'inner')\n",
    "- inner join is the default way of join\n",
    "\n",
    "## Join name ambiguity:\n",
    "- When we join the tables, spark and sql engines in nehind the scene allots a id to the columns \n",
    "- When we have 2 tables with same columns, the name might be same but the underneath ids associated with them are different\n",
    "- So when we do \"*\" it fetches all the columns\n",
    "- But when we select the common columnn name ex- col1, it has 2 ids associted with it one for table1.col1 and another table2.col1 so we need to specify the table as well.\n",
    "\n",
    "### Approaches:\n",
    "- Rename the column before join a withColumnRenamed transformation\n",
    "- Drop the ambiguous column\n",
    "----\n",
    "## Join internals types\n",
    "  - Shuffle Join\n",
    "  - Broadcast Join\n",
    "\n",
    "## Shuffle Sort and Merge Join:\n",
    "- Most common join type in Spark.\n",
    "- Based on the Hadoop MapReduce framework.\n",
    "- Always used for large-to-large dataset joins..\n",
    "\n",
    "## Understanding the Shuffle Process\n",
    "\n",
    "### 1. Initial Setup\n",
    "For a distributed join between two datasets (`d1` and `d2`):\n",
    "- Both datasets are partitioned (example: 3 partitions each).\n",
    "  \n",
    "Example Partitioning:\n",
    "```\n",
    "d1:\n",
    "  - part-001\n",
    "  - part-002\n",
    "  - part-003\n",
    "\n",
    "d2:\n",
    "  - part-001\n",
    "  - part-002\n",
    "  - part-003\n",
    "```\n",
    "\n",
    "- These partitions are distributed across **executors**.\n",
    "  - Example: 3 executors, each holding one partition of `d1` and one partition of `d2`.\n",
    "\n",
    "---\n",
    "\n",
    "### 2. The Problem in Direct Joins\n",
    "- While joining on a key, the corresponding rows might **not reside** on the **same executor**.\n",
    "- Example:\n",
    "  - The key `001` from `d1` might be in `part-001` (Executor 1).\n",
    "  - The corresponding key in `d2` might be in `part-001` (Executor 2).\n",
    "- **Direct join is not possible** unless matching keys are on the same executor.\n",
    "\n",
    "---\n",
    "\n",
    "### 3. Map Phase\n",
    "- **Map phase** starts by **mapping all records based on the join key**.\n",
    "- All records are sent to a structure called the **Map Exchange** (a buffer).\n",
    "- Each record is **tagged** by its join key so Spark can track where it needs to go.\n",
    "\n",
    "---\n",
    "\n",
    "### 4. Shuffle and Reduce Phase\n",
    "- After mapping, **Spark shuffles** the data:\n",
    "  - Records are **moved across the cluster** so that **matching keys are grouped together**.\n",
    "- The **Reduce phase** reorganizes the mapped records into new **shuffle partitions**:\n",
    "  - All records with the same join key now sit together.\n",
    "  - This enables an **efficient join**.\n",
    "\n",
    "---\n",
    "\n",
    "### Key Terms\n",
    "\n",
    "| Term | Meaning |\n",
    "|:-----|:--------|\n",
    "| **Map Exchange** | Buffer where mapped records are stored before being shuffled. |\n",
    "| **Shuffle Operation** | Movement of records across the cluster based on join keys. |\n",
    "| **Shuffle Partitions** | Reorganized partitions after shuffle, ready for join operation. |\n",
    "\n",
    "---\n",
    "\n",
    "### Why is Shuffle Expensive?\n",
    "- **Heavy data movement** across the network.\n",
    "- **Serialization/Deserialization** overhead.\n",
    "- **Disk I/O** if shuffle spills to disk.\n",
    "- **Memory pressure** if too much data gets shuffled at once.\n",
    "\n",
    "---\n",
    "\n",
    "## Final Summary\n",
    "- **Shuffle Sort and Merge** is the default method for large-to-large joins.\n",
    "- It is necessary because **distributed datasets may have matching keys on different executors**.\n",
    "- The **map phase** prepares data based on the key, and the **reduce phase** rearranges it into **shuffle partitions** for joining.\n",
    "- The **shuffle** itself is the main bottleneck for join performance in Spark.\n",
    "\n",
    "## Broadcast join:\n",
    "-  A broadcast join happens when Spark copies (broadcasts) the smaller table (even upto 1-2 gb) to every node in the cluster.\n",
    "- The larger table stays partitioned. Each node joins its partition of the large table with the full copy of the small table locally.\n",
    "- When Spark automatically detects it or when we force it using broadcast().\n",
    "\n",
    "## Optimizing Joins:\n",
    "### Optimizing Shuffle Joins\n",
    "- Filtering the data before join will cut short the dataframe from join.\n",
    "- Look for times where we can aggregate the data even before joinin the dataframes to reduce the size of dataframe\n",
    "- Optimize on shuffle partitions and number of executors and unique join keys\n",
    "  - What is the maximum possible parallelism: answer is the number of executors and number of unique keys\n",
    "  - IF the dataset has 200 unique keys then each unique key can be part of 1 reduce exchange (shuffle partition) thus needing 200 shuffle partitions and each shuffle partition works on a single executor so we would need a 200 node spark cluster for running everything on parallel.\n",
    "  - Even if we have higher number of executor still the max processing for this example is limited to 200 executors.\n",
    "  - So for large cluster we should try to get the optimized shuffle partitions. if the join is limiting by unique ids then we should to increse the join cardinality.  \n",
    "  - Join cardinality = How big the output becomes after two tables are joined. Higher cardinality â†’ more rows â†’ more shuffle â†’ better use of large cluster.\n",
    "- For 2 datasets example sales and product joined on key there can be key skewness. For faster moving products they all will be clustred on a shuffle partitions wheres are executors who are working with keys that correspond to slow moving products will have lesser load in their shuffle partitions. So for this we need to check tasks and break the larger shuffle partitions into smaller ones.\n",
    "\n"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "bf7c39af",
   "metadata": {},
   "outputs": [],
   "source": [
    "from pyspark.sql import SparkSession\n",
    "from pyspark.sql.functions import *\n",
    "from pyspark.sql.types import *\n",
    "from pyspark.sql.window import *\n",
    " \n",
    "if __name__ == '__main__':\n",
    "\n",
    "    spark = (\n",
    "        SparkSession.builder\n",
    "                    .appName('Spark Joins')\n",
    "                    .enableHiveSupport()\n",
    "                    .getOrCreate()\n",
    "    )\n",
    "\n",
    "    customer_df = spark.sql(\n",
    "        \"\"\"\n",
    "        SELECT\n",
    "            *\n",
    "        FROM\n",
    "            samples.tpch.customer\n",
    "        \"\"\"\n",
    "    )\n",
    "\n",
    "    order_df = spark.sql(\n",
    "        \"\"\"\n",
    "        SELECT\n",
    "            *\n",
    "        FROM\n",
    "        samples.tpch.orders\n",
    "        \"\"\"\n",
    "    )\n",
    "\n",
    "    display(customer_df.head(5))\n",
    "    display(order_df.head(5))\n",
    "\n",
    "    # Join the tables and find top 5 customers by products bought\n",
    "    customer_df.join(\n",
    "    order_df,\n",
    "    customer_df.c_custkey == order_df.o_custkey,\n",
    "    'left'\n",
    "    ).groupBy(\n",
    "        'c_name'\n",
    "    ).agg(\n",
    "        count('o_orderkey').alias('orderCounts')\n",
    "    ).withColumnRenamed(\n",
    "        'c_name',\n",
    "        'customerName'\n",
    "    ).orderBy(\n",
    "        col('orderCounts').desc()\n",
    "    ).show(5)"
   ]
  },
  {
   "cell_type": "markdown",
   "id": "b2823e25",
   "metadata": {},
   "source": []
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {
    "name": "ipython",
    "version": 3
   },
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.11.9"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
*
Â¤Ù 6a44aa00f1900a80dadc3327921af3e0