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
# - **Source**: Silver `dt_customer`
# - **Source Layer**: Silver
# - **Destination Layer**: Gold (`dt_customer`)
#
# ---
#
# #### Key Functionalities
# - Business-facing customer dimension: names for reporting, region from country, customer age band
# - Unknown member (`Pk_Customer = -1`) for facts without customer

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

environment = notebookutils.variableLibrary.getLibrary("Environment")
env = env or environment.environment

def onelake_path(workspace_id: str, lakehouse_id: str, folder: str = "Tables") -> str:
    return f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/{folder}"

path_silver = onelake_path(environment.silver_data_workspace_id, environment.silver_lakehouse_id)
path_gold = onelake_path(environment.gold_data_workspace_id, environment.gold_lakehouse_id)

notebook_name = 'Gold_DT_Customer'
destination_table_name = 'dt_customer'

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Data sources

# CELL ********************

df_customer = spark.read.format("delta").load(f"{path_silver}/dt_customer")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Transformations

# CELL ********************

region = (
    F.when(F.col("Country").isin("ES", "FR", "DE", "IT", "PT", "NL", "BE", "GB"), "EMEA")
     .when(F.col("Country").isin("US", "CA", "MX", "BR"), "AMERICAS")
     .when(F.col("Country").isNull(), "Unknown")
     .otherwise("APAC")
)
years = F.floor(F.months_between(F.current_date(), F.col("CreatedDate")) / 12)

df = df_customer.select(
    "Pk_Customer",
    F.col("CustomerId"),
    F.col("CustomerName"),
    F.col("Country"),
    region.alias("Region"),
    F.col("Segment"),
    F.when(years < 1, "< 1 year").when(years < 3, "1-3 years").otherwise("3+ years").alias("CustomerAge"),
)

unknown = spark.createDataFrame(
    [(-1, "-1", "Unknown", None, "Unknown", "Unknown", "Unknown")], df.schema)
df = unknown.unionByName(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Save table

# CELL ********************

(df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
   .save(f"{path_gold}/{destination_table_name}"))

print(f"{notebook_name}: {df.count()} rows -> {destination_table_name} ({env})")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
