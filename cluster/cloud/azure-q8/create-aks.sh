#!/usr/bin/env bash

set -euo pipefail

: "${AZURE_SUBSCRIPTION_ID:?Source q8.env and set AZURE_SUBSCRIPTION_ID}"
: "${AZURE_LOCATION:?Set AZURE_LOCATION}"
: "${AZURE_RESOURCE_GROUP:?Set AZURE_RESOURCE_GROUP}"
: "${AKS_NAME:?Set AKS_NAME}"
: "${ACR_NAME:?Set ACR_NAME}"
: "${AZURE_STORAGE_ACCOUNT:?Set AZURE_STORAGE_ACCOUNT}"
: "${AZURE_STORAGE_CONTAINER:?Set AZURE_STORAGE_CONTAINER}"
: "${Q8_NAMESPACE:?Set Q8_NAMESPACE}"

AKS_SYSTEM_VM_SIZE="${AKS_SYSTEM_VM_SIZE:-Standard_D4as_v5}"
AKS_SYSTEM_NODE_COUNT="${AKS_SYSTEM_NODE_COUNT:-2}"
AKS_SPOT_VM_SIZE="${AKS_SPOT_VM_SIZE:-Standard_D4as_v5}"
AKS_SPOT_MIN_COUNT="${AKS_SPOT_MIN_COUNT:-1}"
AKS_SPOT_MAX_COUNT="${AKS_SPOT_MAX_COUNT:-4}"
AZURE_SPOT_MAX_PRICE="${AZURE_SPOT_MAX_PRICE:--1}"

command -v az >/dev/null || { echo "az CLI is required; use Azure Cloud Shell or install it locally" >&2; exit 1; }
command -v kubectl >/dev/null || { echo "kubectl is required" >&2; exit 1; }

az account set --subscription "${AZURE_SUBSCRIPTION_ID}"
az group create --name "${AZURE_RESOURCE_GROUP}" --location "${AZURE_LOCATION}" --output none

az acr create \
  --resource-group "${AZURE_RESOURCE_GROUP}" \
  --name "${ACR_NAME}" \
  --sku Basic \
  --admin-enabled false \
  --output none

az storage account create \
  --resource-group "${AZURE_RESOURCE_GROUP}" \
  --name "${AZURE_STORAGE_ACCOUNT}" \
  --location "${AZURE_LOCATION}" \
  --sku Standard_LRS \
  --kind StorageV2 \
  --hns true \
  --access-tier Hot \
  --output none

storage_key="$(az storage account keys list \
  --resource-group "${AZURE_RESOURCE_GROUP}" \
  --account-name "${AZURE_STORAGE_ACCOUNT}" \
  --query '[0].value' --output tsv)"
az storage container create \
  --name "${AZURE_STORAGE_CONTAINER}" \
  --account-name "${AZURE_STORAGE_ACCOUNT}" \
  --account-key "${storage_key}" \
  --public-access off \
  --output none

if ! az aks show --resource-group "${AZURE_RESOURCE_GROUP}" --name "${AKS_NAME}" >/dev/null 2>&1; then
  az aks create \
    --resource-group "${AZURE_RESOURCE_GROUP}" \
    --name "${AKS_NAME}" \
    --location "${AZURE_LOCATION}" \
    --tier free \
    --nodepool-name system \
    --node-count "${AKS_SYSTEM_NODE_COUNT}" \
    --node-vm-size "${AKS_SYSTEM_VM_SIZE}" \
    --enable-managed-identity \
    --enable-oidc-issuer \
    --enable-workload-identity \
    --attach-acr "${ACR_NAME}" \
    --generate-ssh-keys \
    --output none
fi

if ! az aks nodepool show --resource-group "${AZURE_RESOURCE_GROUP}" \
    --cluster-name "${AKS_NAME}" --name spot >/dev/null 2>&1; then
  az aks nodepool add \
    --resource-group "${AZURE_RESOURCE_GROUP}" \
    --cluster-name "${AKS_NAME}" \
    --name spot \
    --mode User \
    --priority Spot \
    --eviction-policy Delete \
    --spot-max-price "${AZURE_SPOT_MAX_PRICE}" \
    --vm-set-type VirtualMachineScaleSets \
    --node-vm-size "${AKS_SPOT_VM_SIZE}" \
    --enable-cluster-autoscaler \
    --min-count "${AKS_SPOT_MIN_COUNT}" \
    --max-count "${AKS_SPOT_MAX_COUNT}" \
    --labels workload=flink cloud-spot=true \
    --output none
fi

az aks get-credentials \
  --resource-group "${AZURE_RESOURCE_GROUP}" \
  --name "${AKS_NAME}" \
  --overwrite-existing \
  --output none

kubectl create namespace "${Q8_NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -
kubectl -n "${Q8_NAMESPACE}" create secret generic azure-storage-key \
  --from-literal=AZURE_STORAGE_KEY="${storage_key}" \
  --dry-run=client -o yaml | kubectl apply -f -

cat <<EOF
Azure Q8 resources are ready.
  resource group: ${AZURE_RESOURCE_GROUP}
  AKS cluster:    ${AKS_NAME}
  ACR:            $(az acr show -g "${AZURE_RESOURCE_GROUP}" -n "${ACR_NAME}" --query loginServer -o tsv)
  state URI:      wasbs://${AZURE_STORAGE_CONTAINER}@${AZURE_STORAGE_ACCOUNT}.blob.core.windows.net
  namespace:      ${Q8_NAMESPACE}

Before applying FlinkDeployment:
  1. Add the Azure filesystem key-provider config and AZURE_STORAGE_KEY
     Secret reference described in cluster/cloud/azure-q8/README.md.
  2. Add the Spot toleration to Flink workload pods.
  3. Verify that the runtime image contains flink-azure-fs-hadoop.
EOF
