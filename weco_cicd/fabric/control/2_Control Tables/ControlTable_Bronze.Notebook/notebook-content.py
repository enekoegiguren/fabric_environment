# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # Control Table: BRONZE
#
# Single metadata table (`controltable_bronze`) for every bronze source, materialized as Delta in the control lakehouse.
# The bronze extractor pipelines read it with a Lookup activity and filter by `connection_type`, `source_name`, `table_name` and `orchestrator`.
#
# The rows live in this notebook, so every change to the control table is versioned in git and deployed by the CI/CD.
#
# | column | meaning |
# |---|---|
# | `source_name` | logical source, used by the `source` pipeline parameter |
# | `connection_type` | `Lakehouse Files` for the XLSX extractor (other extractors use their own type) |
# | `source_folder` / `source_file_name` / `source_sheet_name` | location of the file in the bronze lakehouse `Files` |
# | `table_name` | logical name, used by the `tables` pipeline parameter |
# | `destination_table_name` | Delta table written in the bronze lakehouse |
# | `table_action` | `Overwrite` or `Append` |
# | `incremental` | `1` = only load when the file changed since the last load (watermark in `controltable_incremental`) |
# | `orchestrator` | comma separated orchestrators that load the row |
# | `active` | `0` disables the row |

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
from pyspark.sql.types import LongType, StringType, StructField, StructType, BooleanType, TimestampType

environment = notebookutils.variableLibrary.getLibrary("Environment")
env = env or environment.environment

def onelake_path(workspace_id: str, lakehouse_id: str, folder: str = "Tables") -> str:
    return f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/{folder}"

path_control = onelake_path(environment.control_workspace_id, environment.control_lakehouse_id)
destination_table_name = 'controltable_bronze'
print(f"env={env}  ->  {path_control}/{destination_table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Schema

# CELL ********************

destination_schema = StructType([
    StructField('source_name', StringType(), True),
    StructField('connection_type', StringType(), True),
    StructField('source_folder', StringType(), True),
    StructField('source_file_name', StringType(), True),
    StructField('source_sheet_name', StringType(), True),
    StructField('table_name', StringType(), True),
    StructField('destination_table_name', StringType(), True),
    StructField('table_action', StringType(), True),
    StructField('incremental', LongType(), True),
    StructField('orchestrator', StringType(), True),
    StructField('active', LongType(), True),
    StructField('load_date', TimestampType(), True),
    StructField('is_deleted', BooleanType(), True),
])

def build_row(
    source_name,
    connection_type,
    table_name,
    destination_table_name,
    source_folder=None,
    source_file_name=None,
    source_sheet_name=None,
    table_action='Overwrite',
    incremental=0,
    orchestrator=None,
    active=1,
):
    return dict(
        source_name=source_name,
        connection_type=connection_type,
        source_folder=source_folder,
        source_file_name=source_file_name,
        source_sheet_name=source_sheet_name,
        table_name=table_name,
        destination_table_name=destination_table_name,
        table_action=table_action,
        incremental=incremental,            # 0 = full, 1 = only if the file changed
        orchestrator=",".join(orchestrator) if orchestrator else "",
        active=active,
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Sources
# #### XLSX files (bronze lakehouse `Files/xlsx`)

# CELL ********************

source_definition = dict(
    source_name="XLSX_FILES",
    connection_type="Lakehouse Files",
)

rows_xlsx = [
    build_row(**source_definition, table_name="Customers", destination_table_name="xlsx_customers",
              source_folder="xlsx/customers", source_file_name="customers.xlsx", source_sheet_name="customers",
              table_action="Overwrite", incremental=0, orchestrator=["Daily"]),
    build_row(**source_definition, table_name="Sales", destination_table_name="xlsx_sales",
              source_folder="xlsx/sales", source_file_name="sales.xlsx", source_sheet_name="sales",
              table_action="Append", incremental=1, orchestrator=["Daily"]),
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Save table

# CELL ********************

all_rows = rows_xlsx

df = (
    spark.createDataFrame([{**r, "load_date": None, "is_deleted": False} for r in all_rows], schema=destination_schema)
    .withColumn("load_date", F.current_timestamp())
)

(df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
   .save(f"{path_control}/{destination_table_name}"))

display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
