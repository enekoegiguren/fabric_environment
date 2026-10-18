# Next steps (resume here)

*Updated 2026-10-18. Restart prompt: "Read weco_cicd/NEXT_STEPS.md and continue with step N."*

## Where we are

| Repo | State |
|---|---|
| `fabric_architecture_deployment` (GitHub) | done; trial run from the local copy `fabric_architecture_deployment_trial` (not in git): 18 workspaces `DEV_/PRO_TrialEneko_*`, `Environment` libraries with `pro` value set and every workspace/lakehouse name and id, `spn-fabric-admin` Admin everywhere |
| `fabric_medallion_architecture` (GitHub, `v0.1.0`) | the base: items + Azure Pipelines + GitHub Actions |
| `fabric_cicd` (GitHub) | the guide + design brief; later `ci/` |
| **`CICD TESTING/weco_cicd`** (this) | copy of the base for Azure DevOps, pointing at the trial workspaces. **Nothing deployed to Fabric yet; no pipeline registered yet** |

Decisions: environments `dev` / `pro` (never `prod`); one folder per workspace, no folder per environment; dev and pro never git-connected; per-environment values in the `Environment` library; fabric-cicd pinned `1.4.0`, Fabric CLI `1.7.0`.

## Step 1 - First deployment to trial DEV (by hand)

```powershell
cd "C:\Users\e.eguiguren\Desktop\CICD TESTING\weco_cicd"
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe tools\deploy.py --env dev --layers control silver gold
.\.venv\Scripts\python.exe tools\deploy.py --env dev --layers bronze
```

- Browser sign-in with the account that owns the trial workspaces (`--tenant-id <guid>` if it asks for the wrong tenant).
- Check in Fabric: `DEV_TrialEneko_Control` has `1_Orchestration` (3 notebooks) and `2_Control Tables` (2); `DEV_TrialEneko_Bronze` has `1_ETL/XLSX` (3 pipelines) and `Utils/XLSX_Load_Helper`; silver and gold have their notebook in `1_ETL`. `Utils/Environment` and the lakehouses are untouched (only Notebook and DataPipeline are in scope).
- Open `1.2. Load XLSX First or Full Load`: no red warnings, `ListOfTables` connection shows the `Environment_control_*` library variables. Open `1. Load XLSX`: both branches point to 1.1 / 1.2.
- **If bronze fails** (`InvalidDefinition`, `BadRequest`): send the error / `fabric_cicd.error.log`. The fix goes in `fabric_medallion_architecture/tools/generate_bronze_pipelines.py`, then copy the regenerated JSON here.

## Step 2 - Run it in DEV

```powershell
.\.venv\Scripts\python.exe tools\upload_sample_data.py --workspace DEV_TrialEneko_Bronze_Data --lakehouse DEV_TrialEneko_Bronze_LH
```

In `DEV_TrialEneko_Control`, run in order:

1. `ControlTable_Bronze` -> `controltable_bronze` in the control lakehouse
2. `ControlTable_Notebooks` -> `controltable_notebooks`
3. `ORCH_Main` with `full_load = '1'` -> `xlsx_customers` / `xlsx_sales` in bronze, `dt_customer` in silver and gold
4. `ORCH_Main` again with `full_load = '0'` -> `sales.xlsx` skipped (unchanged), `customers.xlsx` reloaded

## Step 3 - Azure DevOps one-time setup

Project `SALTODWH/CICD TESTING`:

1. **Service connections** (*Project settings -> Service connections -> Azure Resource Manager -> Workload identity federation*): `sc-fabric-deploy-nonprod`, `sc-fabric-deploy-pro` (names already in `.azure-pipelines/variables.yml`). Note each app registration's client id.
2. **Fabric**: tenant setting *Service principals can call Fabric public APIs* includes both SPNs (via a group). Add them under `access` in `fabric_architecture_deployment_trial/config/architecture.yaml` (non-prod Contributor on DEV, pro Contributor on PRO, using `environments:` filters) and run its `deploy`.
3. **Environments** (*Pipelines -> Environments*): `fabric-dev`, `fabric-pro`; on `fabric-pro` add **Approvals** and **Exclusive lock**.
4. **Pipelines** (*Pipelines -> Create pipeline -> Azure Repos Git -> CICD TESTING -> Existing Azure Pipelines YAML file*): `/weco_cicd/.azure-pipelines/deploy-main.yml` and `/weco_cicd/.azure-pipelines/deploy-release.yml`; name them `deploy-main`, `deploy-release`.
5. **Authorise** (*service connection -> Security -> Pipeline permissions*): both pipelines on `sc-fabric-deploy-nonprod`, only `deploy-release` on `sc-fabric-deploy-pro`.

## Step 4 - First pipeline runs

1. Run `deploy-main` by hand (or merge a change under `weco_cicd/fabric/` to `main`): it republishes DEV over step 1. Check the log for the pinned versions; open points below.
2. `git checkout -b release/2026.10 && git push -u origin release/2026.10` -> `deploy-release` waits for the approval -> approve -> PRO fills from empty.
3. In PRO, run `ControlTable_*` and `ORCH_Main` against PRO data (upload sample data to `PRO_TrialEneko_Bronze_Data` first).

## Step 5 - Feature workspace and the brief

- A feature workspace git-connected to a `feature/*` branch (Git folder `weco_cicd/fabric/<layer>`), PR to `main`.
- Then the brief (`docs/fabric-cicd-impact-validation-brief.md`): `DISCOVERY.md`, `ci/impact` (reads `controltable_notebooks`), `ci/run`, contracts, `pr-validate`.

## Open points

- `ms-fabric-cli==1.7.0`: the local package index only lists `0.1.10`; check on the hosted agent. If `fab deploy` is not available, switch the deploy step to fabric-cicd's `deploy_with_config` (what `tools/deploy.py` uses).
- `fab deploy --force`: confirm the flag exists in the pinned CLI.
- Bronze pipeline JSON (Excel source, library variables in lakehouse connections) is unproven until step 1.
