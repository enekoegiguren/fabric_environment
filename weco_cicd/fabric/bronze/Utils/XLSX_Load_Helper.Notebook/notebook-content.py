# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # XLSX load helper
#
# Called by the XLSX extractor pipelines with the control table rows (`rows_json`) and a `mode`:
#
# | mode | does | exit value |
# |---|---|---|
# | `check` | compares each file's last modified time with its watermark in `controltable_incremental` | `{"ready": [tables whose file changed], "failed": [missing files]}` |
# | `truncate` | empties the destination tables before a full load of `Append` tables | `{"ready": [tables], "failed": []}` |
# | `commit` | stores the file's last modified time as the new watermark | `{"ready": [tables], "failed": []}` |
#
# Tables are identified by `destination_table_name`, like the SQL Server extractor.

# PARAMETERS CELL ********************

rows_json = '[]'
mode = 'check'

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Environment

# CELL ********************

import json
from datetime import datetime, timezone

from delta.tables import DeltaTable

environment = notebookutils.variableLibrary.getLibrary("Environment")

def onelake_path(workspace_id: str, lakehouse_id: str, folder: str = "Tables") -> str:
    return f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/{folder}"

path_control = onelake_path(environment.control_workspace_id, environment.control_lakehouse_id)
path_bronze = onelake_path(environment.bronze_data_workspace_id, environment.bronze_lakehouse_id)
path_bronze_files = onelake_path(environment.bronze_data_workspace_id, environment.bronze_lakehouse_id, "Files")
path_watermarks = f"{path_control}/controltable_incremental"

rows = json.loads(rows_json) if isinstance(rows_json, str) else rows_json
print(f"mode={mode}  rows={len(rows)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Functions

# CELL ********************

def file_modified(row: dict) -> datetime | None:
    """Last modified time (UTC) of the row's file, None if it does not exist."""
    folder = f"{path_bronze_files}/{row['source_folder']}"
    try:
        files = notebookutils.fs.ls(folder)
    except Exception:
        return None
    found = next((f for f in files if f.name == row["source_file_name"]), None)
    return datetime.fromtimestamp(found.modifyTime / 1000, tz=timezone.utc) if found else None

def watermarks() -> dict:
    if not DeltaTable.isDeltaTable(spark, path_watermarks):
        return {}
    return {r.destination_table_name: r.last_modified.replace(tzinfo=timezone.utc)
            for r in spark.read.format("delta").load(path_watermarks).collect()}

def check() -> dict:
    current = watermarks()
    ready, failed = [], []
    for row in rows:
        table = row["destination_table_name"]
        modified = file_modified(row)
        if modified is None:
            failed.append(table)
        elif table not in current or modified > current[table]:
            ready.append(table)
        else:
            print(f"{table}: unchanged since {current[table]}")
    return {"ready": ready, "failed": failed}

def truncate() -> dict:
    ready = []
    for row in rows:
        table = row["destination_table_name"]
        if DeltaTable.isDeltaTable(spark, f"{path_bronze}/{table}"):
            DeltaTable.forPath(spark, f"{path_bronze}/{table}").delete()
        ready.append(table)
    return {"ready": ready, "failed": []}

def commit() -> dict:
    data = [(row["destination_table_name"], f"{row['source_folder']}/{row['source_file_name']}", file_modified(row))
            for row in rows]
    data = [d for d in data if d[2] is not None]
    if data:
        updates = (spark.createDataFrame(data, "destination_table_name string, source_file string, last_modified timestamp")
                   .selectExpr("*", "current_timestamp() as load_date"))
        if DeltaTable.isDeltaTable(spark, path_watermarks):
            (DeltaTable.forPath(spark, path_watermarks).alias("t")
             .merge(updates.alias("s"), "t.destination_table_name = s.destination_table_name")
             .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        else:
            updates.write.format("delta").save(path_watermarks)
    return {"ready": [d[0] for d in data], "failed": []}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Run

# CELL ********************

result = {"check": check, "truncate": truncate, "commit": commit}[mode]()
print(result)
notebookutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
