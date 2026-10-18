# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # DT_Customer
#
# #### Overview
# - **Source**: XLSX files (`xlsx_customers`)
# - **Source Layer**: Bronze
# - **Destination Layer**: Silver (`dt_customer`)
#
# ---
#
# #### Key Functionalities
# - Typing, trimming and de-duplication by `customer_id` (latest load wins)
# - Surrogate key `Pk_Customer`

# PARAMETERS CELL ********************

env = ''
workspace_current = 'Manual exec'

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Environment

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.types import DateType, LongType, StringType, StructField, StructType, TimestampType
from pyspark.sql.window import Window

environment = notebookutils.variableLibrary.getLibrary("Environment")
env = env or environment.environment

def onelake_path(workspace_id: str, lakehouse_id: str, folder: str = "Tables") -> str:
    return f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/{folder}"

path_bronze = onelake_path(environment.bronze_data_workspace_id, environment.bronze_lakehouse_id)
path_silver = onelake_path(environment.silver_data_workspace_id, environment.silver_lakehouse_id)

notebook_name = 'Silver_DT_Customer'
destination_table_name = 'dt_customer'

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Schema

# CELL ********************

destination_schema = StructType([
    StructField("Pk_Customer", LongType(), False),
    StructField("CustomerId", StringType(), False),
    StructField("CustomerName", StringType(), True),
    StructField("Country", StringType(), True),
    StructField("Segment", StringType(), True),
    StructField("CreatedDate", DateType(), True),
    StructField("LoadDate", TimestampType(), True),
])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Data sources

# CELL ********************

df_customers = spark.read.format("delta").load(f"{path_bronze}/xlsx_customers")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Transformations

# CELL ********************

latest = Window.partitionBy("customer_id").orderBy(F.col("load_date").desc())

df = (
    df_customers
    .withColumn("customer_id", F.trim(F.col("customer_id").cast("string")))
    .filter(F.col("customer_id").isNotNull() & (F.col("customer_id") != ""))
    .withColumn("_rn", F.row_number().over(latest))
    .filter("_rn = 1")
    .select(
        F.xxhash64("customer_id").alias("Pk_Customer"),
        F.col("customer_id").alias("CustomerId"),
        F.trim("customer_name").alias("CustomerName"),
        F.upper(F.trim("country")).alias("Country"),
        F.initcap(F.trim("segment")).alias("Segment"),
        F.to_date("created_date").alias("CreatedDate"),
        F.current_timestamp().alias("LoadDate"),
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Save table

# CELL ********************

df = spark.createDataFrame(df.rdd, destination_schema)

(df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
   .save(f"{path_silver}/{destination_table_name}"))

print(f"{notebook_name}: {df.count()} rows -> {destination_table_name} ({env})")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
