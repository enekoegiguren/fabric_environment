# weco_cicd

The WECO Fabric solution: medallion items plus the Azure DevOps pipelines that deploy them to dev and pro with fabric-cicd. Started from [`fabric_medallion_architecture`](https://github.com/enekoegiguren/fabric_medallion_architecture) `v0.1.0`; the approach is explained in [`fabric_cicd`](https://github.com/enekoegiguren/fabric_cicd). The workspaces it deploys into are created by [`fabric_architecture_deployment`](https://github.com/enekoegiguren/fabric_architecture_deployment).

Right now it targets the **trial** workspaces (`DEV_/PRO_TrialEneko_*`).

## Layout

```
weco_cicd/
  .azure-pipelines/
    deploy-main.yml        main -> dev (on changes under weco_cicd/fabric/)
    deploy-release.yml     release/* -> pro, after the approval on fabric-pro
    variables.yml          service connection names
    templates/             fab setup / deploy steps and job
  fabric/                  one folder per code workspace, each with its config.yml
    control/  bronze/  silver/  gold/
  tools/
    deploy.py              local deploy (first deployment, quick tests)
    upload_sample_data.py  sample_data -> bronze lakehouse Files
  sample_data/xlsx/        sample files for the bronze extractor (not deployed)
  docs/                    design brief
  NEXT_STEPS.md            where we are and what to do next
```

The project lives in the `weco_cicd/` folder of the `CICD TESTING` repo, so the pipelines use `fabricRoot: weco_cicd/fabric` and trigger on `weco_cicd/fabric/`.

## Deploy by hand (first deployment)

```powershell
cd "C:\Users\e.eguiguren\Desktop\CICD TESTING\weco_cicd"
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe tools\deploy.py --env dev --layers control silver gold
.\.venv\Scripts\python.exe tools\deploy.py --env dev --layers bronze
```

After the pipelines exist, only they deploy: merge to `main` -> dev, push `release/<yyyy.mm>` -> approval -> pro.

## Environments

`config.yml` maps `dev` / `pro` to workspaces; nothing in the items holds a workspace or lakehouse id, they read the `Environment` variable library (see the `fabric_medallion_architecture` README). No folder per environment.
