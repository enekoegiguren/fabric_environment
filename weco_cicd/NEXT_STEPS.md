# Next steps: Fabric CI/CD (resume here)

*Updated 2026-10-18. Full design: [fabric-cicd-impact-validation-brief.md](fabric-cicd-impact-validation-brief.md). Approach: Jake Duddy, "Fabric-CICD in Practice - Groundwork" (Evaluation Context).*

## The three repos

| Repo (Desktop / GitHub `enekoegiguren/...`) | Job | State |
|---|---|---|
| `fabric_architecture_deployment` | provisions workspaces, lakehouses, access and the `Environment` variable library | done, run against the real tenant |
| `fabric_medallion_architecture` | the Fabric items: readiness example (control tables, bronze XLSX extractor, orchestrators, silver/gold examples), one folder per workspace with `config.yml` | written, **not deployed to Fabric yet** |
| `fabric_cicd` | pipeline templates (`v0.1.0`) + example `deploy-main` / `deploy-release`; later `ci/` (impact, run, contracts) | written, **not run in Azure DevOps yet** |

`weco_cicd` (this folder) will be the project repo: items copied from `fabric_medallion_architecture` under `weco_cicd/fabric/`, thin pipelines from `fabric_cicd/examples` pointing at a tag.

## Decisions taken

- Environments are **`dev` and `pro`** (never `prod`). Names numbered in flow order: `00_Control`, `01_Bronze`, `02_Silver`, `03_Gold`, `04_Semantic`, `05_Reporting` (lakehouses too).
- **No folder per environment.** One folder per workspace; `config.yml` maps `dev` / `pro` to workspaces. What is in pro = the last `release/*` deployed.
- **dev and pro are never git-connected**; only `feature/*` workspaces use git sync, workspace -> branch.
- Per-environment values live in the **`Environment` variable library** (names and ids of every workspace and lakehouse), owned by `fabric_architecture_deployment`. Items never hardcode ids; items in other workspaces are resolved by name at run time. `parameter.yml` only for gaps (semantic model SQL endpoint, connections).
- Data workspaces / lakehouses are not deployed by the CI/CD.
- CI platform: Azure DevOps. Templates repo referenced by tag.

## Trial environment (sandbox)

`fabric_architecture_deployment_trial` (local only), project `TrialEneko`, trial capacity `9d6265a9-1ae7-4455-bebf-e0969c20506f`: 18 workspaces `DEV_/PRO_TrialEneko_{Control,Bronze,Bronze_Data,Silver,...}` (unnumbered on purpose), SPN `spn-fabric-admin` Admin on all, libraries with value sets default (dev) / `pro`.

## Step by step from here

1. **Deploy the medallion items to trial DEV** from a local machine: `python tools/deploy.py --env dev` in `fabric_medallion_architecture`. First time Fabric sees the pipeline JSON (Excel source, library variables in lakehouse connections): expect fixes.
2. Upload sample data (`tools/upload_sample_data.py`), run `ControlTable_Bronze`, `ControlTable_Notebooks`, then `ORCH_Main` (`full_load = '1'`, then `'0'`).
3. Set up `weco_cicd`: copy the items, set `config.yml` names, copy the pipelines (`fabricRoot: weco_cicd/fabric`, trigger path `weco_cicd/fabric/`).
4. Azure DevOps one-time setup (see `fabric_cicd/README.md`): SPNs + WIF service connections (`sc-fabric-deploy-nonprod`, `sc-fabric-deploy-pro`), GitHub service connection to `fabric_cicd` (or mirror it to Azure Repos), environments `fabric-dev` / `fabric-pro` (approval + exclusive lock), tenant settings, SPNs as Contributor via `access`.
5. First pipeline runs: merge to `main` -> dev; cut `release/*` -> approval -> pro (into empty PRO workspaces).
6. Then the brief: `DISCOVERY.md`, `ci/impact` (reads `controltable_notebooks`), `ci/run`, contracts.

## Open points

- `ms-fabric-cli`: the local package index only shows `0.1.10`; templates pin `1.7.0`. Check on the hosted agent; fall back to fabric-cicd's `deploy_with_config` if needed.
- `fab deploy --force`: confirm the flag exists in the pinned CLI.
- Prompt to restart: *"Read weco_cicd/NEXT_STEPS.md and continue with step N."*
