# Retail Lakehouse: Azure infrastructure (deployment blueprint)

The verified local pipeline is already runnable with Spark, Delta Lake and
Airflow. This directory defines the proposed cloud **infrastructure**, not a
deployed cloud data platform. It uses Terraform and the pinned AzureRM provider.

## Architecture

```mermaid
flowchart LR
   POS["Point-of-sale exports"] --> ING["Ingestion job (separate writer)"]
   ING --> B["ADLS Gen2 / Bronze"]
   B --> S["Spark: clean and validate"]
   S --> SI["ADLS Gen2 / Silver Delta"]
   SI --> G["Spark SQL: aggregate"]
   G --> GO["ADLS Gen2 / Gold Delta"]
   GO --> BI["Business intelligence dashboard"]
   A["Airflow: schedule & retry"] -.-> ING
   A -.-> S
   A -.-> G
   DB["Optional Azure Databricks workspace"] -.-> S
   DB -.-> G
   TF["Terraform: provision"] -.-> B
   TF -.-> DB
```

* **Storage**: Azure Data Lake Storage Gen2, one Standard locally redundant
  account, three separate private containers. The data survives the shutdown
  of a compute cluster.
* **Compute**: optional Premium Azure Databricks workspace, without any
  cluster or job allocation. When the application is migrated, use job compute
  that terminates after each batch rather than an always-on cluster.
* **Access**: shared storage keys and public blob access are disabled. The
  optional Databricks Access Connector uses a system-assigned managed identity
  with Reader permissions on Bronze, Contributor permissions on Silver and
  Gold. The raw-file ingestion writer and BI reader need separate narrowly scoped
  identities before deployment. The access connector still needs a Databricks
  Unity Catalog storage credential and external locations before jobs can use it.
* **Orchestration**: reuse the local Airflow DAG as the workflow model.
  In the cloud, Airflow must submit and monitor remote Databricks jobs
  instead of running the local spark-submit commands.
* **Networking**: development-only authenticated public storage endpoint
  (private containers, no anonymous access); workspace compute has no public IP.
  Production requires approved private endpoints, DNS, VNet integration,
  restricted public network access, governance and operational monitoring.
* **Cost**: no resources are created by the checks below; actual storage,
  workspace, managed resources, compute, network and logs can be billable.
  Turning off a cluster does not remove the cost for persisted storage.

## Validate without Azure credentials or charges

Install Terraform >=1.7. From the repository root:

```bash
terraform -chdir=infrastructure/azure init -backend=false
terraform -chdir=infrastructure/azure fmt -check -recursive
terraform -chdir=infrastructure/azure validate
terraform -chdir=infrastructure/azure test
```

The tests use a **mock AzureRM provider** and both plans are local simulations.
They validate storage security, container separation, expected ABFS output,
optional workspace behavior and scoped role assignments. They do not verify
real regional service availability, Azure permissions or cost.

Verified on Terraform 1.15.7 and AzureRM 4.66.0: formatting and validation
passed; **2 mock plan scenarios passed, 0 failed**.

## Before a real deployment

1. Confirm subscription, region, storage account name, desired workspace and
   a maximum budget. Register required Azure resource providers and confirm
   permission to create the resource group and scoped role assignments.
2. Authenticate with Azure CLI or a workload identity (no stored credentials in
   code). Configure a separately protected remote Terraform state backend.
3. Supply the subscription ID and globally unique storage name via variables.
   The optional workspace is disabled by default.
4. Review the real Terraform plan, estimated recurring costs and security
   settings; do not apply before approval.
5. Configure Unity Catalog, storage credential and external locations, identities
   for ingestion and reporting, and permission boundaries.
6. Port the pipeline: the current local filesystem implementation uses
   Path, local atomic renames and file locks. It **cannot** safely be pointed
   at ABFS by changing a path string. Use the Azure SDK or Spark/Hadoop APIs
   for Bronze object ingestion/checksums, native Delta commit semantics for
   curated tables, and a remote durable publication marker with concurrency
   control. Remove the local single-writer filesystem lock from cloud execution.
7. Package PySpark job code for the chosen Databricks runtime, verify compatibility
   with its bundled Delta version, and configure Airflow remote job operators.
   Test backfill, replay, failure recovery, historical reads, quality controls and
   actual BI connectivity before calling the cloud pipeline complete.

No live Azure resources, cluster or public service have been deployed for this
portfolio project. The authenticated, read-only Terraform plan has been run.

## Live Azure readiness checkpoint (2026-12-22)

Verified using an enabled Azure for Students subscription in West Europe:

| Check | Result |
|---|---|
| Spending limit | Enabled |
| Terraform authenticated plan (optional Databricks enabled) | 10 create, 0 update, 0 delete |
| Storage naming | Proposed name available at time of check |
| Required providers | Microsoft.Storage, Microsoft.Databricks, Microsoft.Network, Microsoft.ManagedIdentity, Microsoft.Compute registered |
| Databricks workspace regional listing | West Europe supported |
| Regional VM vCPU quota | 0 used / 6 limit |
| DSv3 VM family vCPU quota | 0 used / 4 limit |
| DSv5 VM family vCPU quota | 0 used / 0 limit |
| Deployed resource groups | 0 |

A four-vCPU single-node Databricks job is a candidate for the small synthetic
workload. Actual workspace eligibility and runtime capacity remain untested;
`Standard_D4s_v3` is listed in West Europe but reports subscription restrictions
in zones 1 and 2. Do not assume that a successful plan or quota check guarantees
allocation. Review cost, access configuration and remote pipeline semantics before
creating any resources. Do not disable the student spending limit or upgrade the
subscription to bypass a service restriction. No account identifiers, credentials,
Terraform state or saved real plans are committed.

See [Azure vCPU quotas](https://learn.microsoft.com/en-us/azure/virtual-machines/quotas)
and [Databricks single-node compute](https://learn.microsoft.com/en-us/azure/databricks/compute/configure).

## References

- [AzureRM storage account](https://registry.terraform.io/providers/hashicorp/azurerm/4.66.0/docs/resources/storage_account)
- [AzureRM Databricks workspace](https://registry.terraform.io/providers/hashicorp/azurerm/4.66.0/docs/resources/databricks_workspace)
- [AzureRM access connector](https://registry.terraform.io/providers/hashicorp/azurerm/4.66.0/docs/resources/databricks_access_connector)

### Read-only account preflight

Once signed into the Azure CLI and after choosing the subscription, run:

```bash
az account list --query "[].{name:name,state:state,isDefault:isDefault}" -o table
sh infrastructure/azure/preflight.sh SUBSCRIPTION_ID westeurope UNIQUE_STORAGE_NAME
```

This checks enabled subscription, regional listing, provider registrations and
storage naming availability, plus regional and DSv3 VM quotas. It does not register providers, change the default
subscription, create an account, grant roles or deploy resources. Regional listing
is not a guarantee that every service or VM SKU is available. A real plan, permissions, cost and actual capacity review are still needed before any deployment.

For a student project, first check the [Azure for Students offer](https://azure.microsoft.com/en-us/free/students)
and the actual credit balance and spending limit in the signed-in portal. Students
who qualify may receive USD 100 in credits, but institution eligibility and offer
limits must be confirmed. Prefer a credit-limited account and leave the spending
limit enabled. A budget alert is not a hard spending cap
([Microsoft budget guidance](https://learn.microsoft.com/en-us/startups/build/cost-optimization/startup-cost-baseline)).
