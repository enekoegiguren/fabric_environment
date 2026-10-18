# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # Main orchestrator
#
# 1. **Bronze**: runs the bronze extractor pipeline `1. Load XLSX` in the bronze code workspace (Fabric job API) and waits for it.
# 2. **Silver**: `Orch_Silver`
# 3. **Gold**: `Orch_Gold` (after silver)
# 4. *Semantic models: future*
#
# Items in other workspaces are resolved **by name** in the workspaces of the active environment (from the `Environment` variable library), so no id is hardcoded and the same notebook runs in DEV and PRO.

# PARAMETERS CELL ********************

layers = 'bronze,silver,gold'     # subset to run, e.g. 'silver,gold'
load_frequency = 'daily'
orchestrator = 'Daily'            # filters the control tables (bronze and notebooks)
full_load = '0'                   # bronze: '1' = first or full load, '0' = incremental
bronze_source = ''                # bronze: one source_name, empty = all
bronze_tables = '[]'              # bronze: JSON list of table_name, empty = all
notebooks = '[]'                  # silver/gold: JSON list of notebooks, empty = all

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Environment

# CELL ********************

import json
import time

import sempy.fabric as fabric

environment = notebookutils.variableLibrary.getLibrary("Environment")
env = environment.environment
run_layers = [x.strip().lower() for x in layers.split(",") if x.strip()]
print(f"env={env}  layers={run_layers}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Helpers

# CELL ********************

client = fabric.FabricRestClient()

def run_pipeline(workspace_id: str, pipeline_name: str, parameters: dict, timeout_s: int = 4 * 3600) -> dict:
    """Runs a pipeline of another workspace by name and waits until it finishes."""
    item_id = fabric.resolve_item_id(pipeline_name, type="DataPipeline", workspace=workspace_id)
    response = client.post(f"v1/workspaces/{workspace_id}/items/{item_id}/jobs/instances?jobType=Pipeline",
                           json={"executionData": {"parameters": parameters}})
    if response.status_code != 202:
        raise RuntimeError(f"{pipeline_name}: could not start ({response.status_code}) {response.text}")
    job_path = "v1/" + response.headers["Location"].split("/v1/", 1)[1]
    print(f"{pipeline_name}: started {job_path}")

    deadline = time.time() + timeout_s
    while time.time() < deadline:
        time.sleep(int(response.headers.get("Retry-After", 30)))
        job = client.get(job_path).json()
        status = job.get("status")
        if status == "Completed":
            print(f"{pipeline_name}: completed")
            return job
        if status in ("Failed", "Cancelled", "Deduped"):
            raise RuntimeError(f"{pipeline_name}: {status} {job.get('failureReason')}")
    raise TimeoutError(f"{pipeline_name}: still running after {timeout_s}s")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Bronze

# CELL ********************

if "bronze" in run_layers:
    run_pipeline(
        environment.bronze_workspace_id,
        "1. Load XLSX",
        {
            "full_load": full_load,
            "source": bronze_source,
            "tables": json.loads(bronze_tables or "[]"),
            "orchestrator": orchestrator,
        },
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# #### Silver and gold

# CELL ********************

args = {"load_frequency": load_frequency, "orchestrator": orchestrator, "notebooks": notebooks,
        "useRootDefaultLakehouse": True}
activities = []
if "silver" in run_layers:
    activities.append({"name": "silver", "path": "Orch_Silver", "timeoutPerCellInSeconds": 7200,
                       "args": args, "dependencies": []})
if "gold" in run_layers:
    activities.append({"name": "gold", "path": "Orch_Gold", "timeoutPerCellInSeconds": 7200,
                       "args": args, "dependencies": ["silver"] if "silver" in run_layers else []})

if activities:
    notebookutils.notebook.runMultiple(
        {"activities": activities, "timeoutInSeconds": 43200, "concurrency": 1},
        {"displayDAGViaGraphviz": False},
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
