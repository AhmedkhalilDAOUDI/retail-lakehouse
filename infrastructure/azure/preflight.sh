#!/bin/sh
# Read-only readiness checks. Requires an explicitly chosen subscription.
# No provider registration, role assignment, plan apply or resource creation.
set -eu
if [ "$#" -ne 3 ]; then
  echo "Usage: sh preflight.sh SUBSCRIPTION_ID AZURE_REGION STORAGE_ACCOUNT_NAME" >&2
  exit 2
fi
command -v az >/dev/null || { echo "Azure CLI is required." >&2; exit 2; }
subscription=$1
region=$2
storage=$3
case "$region" in *[!a-z0-9]*|"") echo "Invalid region name." >&2; exit 2;; esac
case "$storage" in *[!a-z0-9]*|"") echo "Invalid storage name." >&2; exit 2;; esac
[ "${#storage}" -ge 3 ] && [ "${#storage}" -le 24 ] || exit 2
[ "$(az account show --query id -o tsv --only-show-errors)" = "$subscription" ] || { echo "Choose the intended subscription in Azure CLI before running preflight." >&2; exit 1; }
echo "Subscription:"
az account show --subscription "$subscription" --query '{name:name,state:state}' -o table --only-show-errors
state=$(az account show --subscription "$subscription" --query state -o tsv --only-show-errors)
[ "$state" = Enabled ] || { echo "Subscription is not enabled." >&2; exit 1; }
region_found=$(az account list-locations --query "[?name=='$region'].name | [0]" -o tsv --only-show-errors)
[ "$region_found" = "$region" ] || { echo "Region not available in this subscription." >&2; exit 1; }
blocked=0
storage_registered=0
az rest --method get --url "https://management.azure.com/subscriptions/$subscription?api-version=2022-12-01" --query '{spendingLimit:subscriptionPolicies.spendingLimit}' -o table --only-show-errors
for provider in Microsoft.Storage Microsoft.Databricks Microsoft.Network Microsoft.ManagedIdentity Microsoft.Compute; do
  state=$(az provider show --subscription "$subscription" --namespace "$provider" --query registrationState -o tsv --only-show-errors)
  printf '%s: %s\n' "$provider" "$state"
  [ "$state" = Registered ] || blocked=1
  if [ "$provider" = Microsoft.Storage ] && [ "$state" = Registered ]; then storage_registered=1; fi
done
if [ "$storage_registered" = 1 ]; then
  available=$(az storage account check-name --subscription "$subscription" --name "$storage" --query nameAvailable -o tsv --only-show-errors)
  printf 'Storage account name available: %s\n' "$available"
  [ "$available" = true ] || blocked=1
else
  echo "Storage name availability cannot be checked before Microsoft.Storage registration."
fi
[ "$blocked" = 0 ] || { echo "One or more deployment prerequisites require review. No changes made." >&2; exit 1; }
echo "Compute quota (regional and DSv3 family):"
az vm list-usage --subscription "$subscription" --location "$region" --query "[?name.value=='cores'||name.value=='standardDSv3Family'].{quota:name.localizedValue,used:currentValue,limit:limit}" -o table --only-show-errors
echo "Read-only checks passed. Permission, quota, actual capacity and cost review still required."
