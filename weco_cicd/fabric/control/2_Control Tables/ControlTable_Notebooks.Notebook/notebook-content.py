# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # Control Table: SILVER and GOLD notebooks
#
# Replaces `CTRL_Silver.xlsx` / `CTRL_Gold.xlsx`: one Delta table (`controltable_notebooks`) in the control lakehouse with the DAG of the transformation notebooks.
# `Orch_Silver` and `Orch_Gold` read it filtered by `layer`.
#
# | column | meaning |
# |---|---|
# | `layer` | `silver` or `gold`: the code workspace that holds the notebook |
# | `notebook` | notebook name |
# | `step` | a notebook runs after every notebook of the same layer with a lower step; same step = parallel |
# | `load_frequency` | `daily`, `weekly`... (orchestrator parameter) |
# | `orchestrator` | comma separated orchestrators that run the notebook |
# | `active` | `0` disables the row |
#
# The rows live in this notebook, so the DAG is versioned in git: it is the single source of truth for the CI/CD impact analysis.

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
destination_table_name = 'controltable_notebooks'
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
    StructField('layer', StringType(), True),
    StructField('notebook', StringType(), True),
    StructField('step', LongType(), True),
    StructField('load_frequency', StringType(), True),
    StructField('orchestrator', StringType(), True),
    StructField('active', LongType(), True),
    StructField('load_date', TimestampType(), True),
    StructField('is_deleted', BooleanType(), True),
])

def build_row(layer, notebook, step, load_frequency='daily', orchestrator=None, active=1):
    return dict(
        layer=layer,
        notebook=notebook,
        step=step,
        load_frequency=load_frequency,
        orchestrator=",".join(orchestrator) if orchestrator else "",
        active=active,
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Notebooks

# CELL ********************

rows_silver = [
    build_row("silver", "Silver_DT_Customer", step=1, orchestrator=["Daily"]),
]

rows_gold = [
    build_row("gold", "Gold_DT_Customer", step=1, orchestrator=["Daily"]),
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Save table

# CELL ********************

all_rows = rows_silver + rows_gold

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
