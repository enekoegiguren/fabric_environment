# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # Silver orchestrator
#
# Runs the silver notebooks listed in `controltable_notebooks` (layer `silver`) as a DAG with `notebookutils.notebook.runMultiple`.
# A notebook depends on every notebook with a lower `step`; notebooks with the same step run in parallel.

# PARAMETERS CELL ********************

load_frequency = 'daily'
notebooks = []
orchestrator = []

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Environment

# CELL ********************

import json
from pyspark.sql import functions as F

layer = 'silver'
pipeline_name = 'Silver Orchestrator'

environment = notebookutils.variableLibrary.getLibrary("Environment")
env = environment.environment
workspace_layer = environment.silver_workspace_name
workspace_layer_id = environment.silver_workspace_id

def onelake_path(workspace_id: str, lakehouse_id: str, folder: str = "Tables") -> str:
    return f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/{folder}"

path_control = onelake_path(environment.control_workspace_id, environment.control_lakehouse_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Control table

# CELL ********************

def as_list(value) -> list:
    if isinstance(value, str):
        value = value.strip()
        if not value:
            return []
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            value = [value]
    return [str(v).strip().lower() for v in (value or [])]

control_table = (
    spark.read.format("delta").load(f"{path_control}/controltable_notebooks")
    .filter((F.col("layer") == layer) & (F.col("active") == 1) & (~F.col("is_deleted")))
)
if load_frequency:
    control_table = control_table.filter(F.lower("load_frequency") == load_frequency.lower())
if as_list(notebooks):
    control_table = control_table.filter(F.lower(F.trim("notebook")).isin(as_list(notebooks)))
if as_list(orchestrator):
    condition = None
    for o in as_list(orchestrator):
        c = F.lower("orchestrator").contains(o)
        condition = c if condition is None else condition | c
    control_table = control_table.filter(condition)

rows = control_table.select("notebook", "step").orderBy("step", "notebook").collect()
display(control_table)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### DAG

# CELL ********************

DAG = {
    "activities": [
        {
            "name": r.notebook,
            "path": r.notebook,
            "workspace": workspace_layer_id,
            "args": {"env": env, "workspace_current": workspace_layer},
            "timeoutPerCellInSeconds": 3600,
            "dependencies": [d.notebook for d in rows if d.step < r.step],
        }
        for r in rows
    ],
    "timeoutInSeconds": 7200,
    "concurrency": 15,
}
print(json.dumps(DAG, indent=2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Run

# CELL ********************

if DAG["activities"]:
    notebookutils.notebook.runMultiple(DAG, {"displayDAGViaGraphviz": False})
else:
    print(f"{pipeline_name}: nothing to run")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
