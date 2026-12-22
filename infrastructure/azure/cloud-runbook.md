# Azure execution: Retail Lakehouse

## What runs where

- **Ingestion:** local or separately hosted Airflow worker generates synthetic store CSVs and uploads to ADLS Bronze using Entra ID and the Azure Blob SDK. Each object is create-only; the manifest appears last. Exact repeats succeed; conflicting or incomplete published inputs fail closed.
- **Transformation:** an ephemeral Databricks Spark job reads and checks every raw file using its SHA-256 manifest, reuses the Silver PySpark cleaning policy, and rolls up Gold with the existing SQL. It writes day-specific immutable Delta tables to private Silver and Gold containers. No local filesystem locks, temporary renames, or shared storage keys are used for remote data.
- **Publication:** one immutable Delta record per processed day is committed only after all four tables have reconciled. It contains row counts, provenance, quantity, revenue and normalized dashboard records. Gold readers use marker dates and `versionAsOf=0` rather than uncommitted dates. Replaying an identical batch does not append duplicate records. Failed runs cannot replace previously published snapshots. This is application-level coordination, not a multi-table ACID transaction; restrict writes to the job identity, one active run. For a larger production lakehouse, use partitioned shared Delta tables with additional concurrency controls, rather than one table per date.
- **Dashboard:** Databricks reads committed Gold dates, verifies each against its marker, and writes immutable HTML/CSV dashboard files to a private content-addressed Gold path under `dashboard/`. `publication.json` is uploaded last to mark a finished snapshot. Report readers require Gold read-only access.
- **Orchestration:** the Azure Airflow DAG is manual by default, with one active run and zero automatic retries; set `RETAIL_AZURE_DAILY=1` only after reviewing ongoing cost. The Databricks job is single-node (4-vCPU candidate), bounded to 30 minutes, with no retry or always-on cluster.

## 1. Prepare and review (no Azure resources created)

```bash
export TF_VAR_subscription_id="$(az account show --query id -o tsv)"
export TF_VAR_storage_account_name="<unique-name>"
# For a dev test only, the same signed-in owner can be explicitly granted the
# two scoped data roles. Production should use distinct workload identities.
export TF_VAR_ingestion_principal_id="$(az ad signed-in-user show --query id -o tsv)"
export TF_VAR_report_principal_id="$TF_VAR_ingestion_principal_id"
sh infrastructure/azure/preflight.sh "$TF_VAR_subscription_id" westeurope "$TF_VAR_storage_account_name"
terraform -chdir=infrastructure/azure plan -var enable_databricks=true -out="$PWD/data/azure-cloud.tfplan"
```

The authenticated updated plan was verified on 2026-12-22: 12 creations, 0 changes or deletes (includes the optional Bronze writer and Gold reader). Entra Storage credential acquisition also succeeded without revealing a token. Review the actual plan, student credit balance, spending limit ON, and the price for the selected cluster. The [Azure retail prices API](https://learn.microsoft.com/en-us/rest/api/cost-management/retail-prices/azure-retail-prices) returned $0.24/hour for the West Europe D4s_v3 Linux VM and $0.30/DBU-hour for Premium Jobs Compute at the time of preparation. Actual DBU consumption and other charges require live verification. Public rates are an estimate, not a hard budget cap; storage/network/managed resources can incur additional cost. Do not remove the spending limit or upgrade the subscription. Only apply an explicitly reviewed plan after deployment approval. Keep Terraform state and real plans private; configure protected remote state for production. `terraform apply` creates real billable infrastructure.

## 2. Workspace and permissions (after approved Terraform apply)

1. Verify `azurerm_storage_account` uses HNS, shared keys disabled, private containers. Assign the scoped Bronze writer and Gold reader identity variables if not already included.
2. Open the Terraform output workspace URL; verify Azure Databricks accepts the Azure for Students subscription with spending limit intact. Ensure the workspace is Unity Catalog enabled and attached to a metastore. Do not upgrade the subscription if this is unavailable.
3. Create a Unity Catalog storage credential using the Terraform output `access_connector_id` (system-assigned managed identity). Create three external locations for the `lake_paths` Terraform outputs. Give the job's dedicated run identity `READ FILES` on Bronze and `READ FILES`/`WRITE FILES` on Silver/Gold. Bronze location read-only; disable optional file events for this manual batch test. No account keys or SAS tokens need to be committed. Wait for Azure RBAC propagation and verify locations with appropriate permissions.
4. Install the official Databricks CLI and query workspace-supported Spark runtime and node types. Use a supported LTS runtime, bundled Delta, dedicated single-node compute with a four-vCPU node. `Standard_D4s_v3` is a candidate, not a capacity guarantee.

References: [Unity Catalog and managed identity](https://learn.microsoft.com/en-us/azure/databricks/connect/unity-catalog/cloud-storage/azure-managed-identities), [external locations](https://learn.microsoft.com/en-us/azure/databricks/connect/unity-catalog/cloud-storage/storage-credentials), [single-node compute](https://learn.microsoft.com/en-us/azure/databricks/compute/configure), [CLI Azure authentication](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/auth/azure-cli).

## 3. Run one manual batch

```bash
python3 -m venv .venv-azure
.venv-azure/bin/pip install -r requirements-azure.txt
export DATABRICKS_HOST="https://<workspace-url>"
export DATABRICKS_AUTH_TYPE=azure-cli
export RETAIL_STORAGE_ACCOUNT="$(terraform -chdir=infrastructure/azure output -raw storage_account_name)"
export BUNDLE_VAR_storage_account="$RETAIL_STORAGE_ACCOUNT"
export BUNDLE_VAR_spark_version="<workspace-supported-runtime-id>"
export BUNDLE_VAR_node_type="<workspace-supported-4-vCPU-node>"
databricks bundle validate -t dev
# Deploy creates the job definition, not an always-on cluster.
databricks bundle deploy -t dev
.venv-azure/bin/python -m retail_lakehouse.cloud_ingest --storage-account "$RETAIL_STORAGE_ACCOUNT" --date 2026-12-21
databricks bundle run -t dev --params batch_date=2026-12-21 retail_cloud
```

The job writes its private dashboard snapshot URI to logs. Use the Gold reader role to download `publication.json`, `index.html` and both CSV files using `az storage blob download --auth-mode login --account-name "$RETAIL_STORAGE_ACCOUNT" --container-name gold --name '<dashboard/snapshot/file>' --file '<local-output-file>'`. Open `index.html` locally. Never make the entire Gold container public just to share the demo.

For Airflow, set `RETAIL_PYTHON="$PWD/.venv-azure/bin/python"` (or install Azure dependencies in its worker environment), export the same workspace/bundle variables and `RETAIL_STORAGE_ACCOUNT`, leave `RETAIL_AZURE_DAILY` unset, and manually trigger `retail_azure_lakehouse` with `batch_date=2026-12-21`. Observe Bronze, Databricks job, publication and dashboard logs. The hosted job and storage persist independently; the local Airflow instance is not an always-running cloud scheduler.

## 4. Acceptance and shutdown

On the synthetic date **2026-12-21**, both Gold tables must reconcile exactly to 404 raw rows, 4 duplicate rows, 8 quarantined rows, 392 accepted sales, 1,157 units and 30,450.00 MAD. Check publication marker and four Delta tables; replay must preserve version zero. A changed Bronze file must be rejected; a failed new batch must leave the previous dashboard readable. Test failed input only in isolated non-production data, not by modifying published Bronze in Azure.

After the bounded job, verify compute terminated. Leave the daily DAG disabled until explicitly approved. Storage and the workspace may retain costs. If keeping live project resources is not needed, review a Terraform destroy plan and obtain approval before deleting any data. Retain the private test evidence and commit code, never account IDs, state, keys or saved plan files.

## Local regression command (no Azure spend)

```bash
python3 -m unittest discover -s tests -p 'test_cloud_ingest.py'
# With the local Spark/Delta setup from the root README:
sh delta-submit.sh tests/cloud_integration.py
# Run with the Airflow venv:
.venv-airflow/bin/python -m unittest discover -s tests -p 'test_cloud_dag.py'
terraform -chdir=infrastructure/azure test
```

These exercise real local Spark/Delta and simulated immutable blob operations, not live Azure authentication or ABFS. Databricks bundle structural checks are local; real workspace validation and Azure deployment are still required.

### Verified local acceptance (2026-12-22)

Four immutable-ingestion unit tests, two Airflow DAG tests, three mock Terraform
plans and a real local Spark/Delta integration passed. The 2026-12-21 fixture
reconciled to 392 transactions, 1,157 units, and 30,450.00 MAD. Identical replay
retained version zero and the same dashboard snapshot; tampered input was rejected,
and a failed new date left the previous committed snapshot readable. The local
filesystem adapter exercised the dashboard publication marker without a workspace.

Databricks CLI 1.33.0 installed and its generated bundle schema checked locally
(using equivalent ASCII regex classes for the ASCII YAML). Actual workspace-aware
`databricks bundle validate` still requires a real workspace.
