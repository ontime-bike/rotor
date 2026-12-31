# Deploying Rotor

`helm/rotor` runs a cluster of Rotor nodes on any Kubernetes. `terraform/azure` creates what it needs on Azure.

## Azure

Terraform creates a resource group, an AKS cluster with Workload Identity, a container registry the cluster may pull
from, a storage account that refuses shared keys, and an identity that may read and write its one container. The
identity is federated with the ServiceAccount `rotor` in the namespace `rotor`, so no Azure credential is stored.

You need the Azure CLI, Terraform 1.9 or later, `kubectl` and Helm, and the right to create role assignments in the
subscription (Owner, or Contributor plus Role Based Access Control Administrator).

```sh
az login
cd deploy/terraform/azure
cp terraform.tfvars.example terraform.tfvars    # set subscription_id
terraform init
terraform apply
```

The AKS node pool defaults to two `Standard_D2s_v5` nodes, 4 vCPUs in total, and the chart's requests are sized for
three replicas on it. Set `node_count` and `node_vm_size` in `terraform.tfvars` to change it, and raise `resources` in
the chart for heavier loads. `az vm list-usage --location <location> -o table` shows the quota. A node pool upgrade
adds a node first, which needs 2 vCPUs more than the default uses.

State is kept locally; configure a [remote backend](https://developer.hashicorp.com/terraform/language/backend/azurerm)
before sharing the deployment.

Build the image in the registry, then install the chart. From the repository root:

```sh
tf=deploy/terraform/azure
acr=$(terraform -chdir=$tf output -raw acr_name)
namespace=$(terraform -chdir=$tf output -raw kubernetes_namespace)
tag=$(git rev-parse --short HEAD)

az acr build --registry "$acr" --image "rotor:$tag" --file loadtest/Dockerfile.rotor .
az aks get-credentials --resource-group "$(terraform -chdir=$tf output -raw resource_group)" \
  --name "$(terraform -chdir=$tf output -raw aks_name)"

kubectl create namespace "$namespace"
kubectl -n "$namespace" create secret generic rotor-auth \
  --from-literal=client-token="$(openssl rand -hex 32)" \
  --from-literal=cluster-token="$(openssl rand -hex 32)"

terraform -chdir=$tf output -raw helm_values > rotor-values.yaml
helm upgrade --install rotor deploy/helm/rotor --namespace "$namespace" -f rotor-values.yaml \
  --set auth.existingSecret=rotor-auth --set-string image.tag="$tag"
kubectl -n "$namespace" rollout status deployment/rotor
```

A role assignment can take a few minutes to apply. Until then pods fail to start with `AuthorizationPermissionMismatch`
and are restarted.

To try it from your machine:

```sh
kubectl -n rotor port-forward service/rotor 8080:8080
export ROTOR_TOKEN=$(kubectl -n rotor get secret rotor-auth -o jsonpath='{.data.client-token}' | base64 -d)
dotnet run --project src/Rotor.Cli -c Release -- create-queue --queue jobs
```

`terraform destroy` removes everything, including the stored tasks.

## The chart elsewhere

Rotor's clusters keep their state in Azure Blob Storage, so that is needed wherever the chart runs. Outside AKS, either
bind a cloud identity to the ServiceAccount (`serviceAccount.annotations`, `podLabels`) for Azure's
`DefaultAzureCredential` to use, or keep a connection string in a Secret:

```sh
kubectl create secret generic rotor-storage --from-literal=connection-string='...'
helm install rotor deploy/helm/rotor --set image.repository=... --set storage.existingSecret=rotor-storage
```

## Operating it

- **Access:** the Service is `ClusterIP`. For clients outside the cluster, set `tls.existingSecret` and a client token
  first. On AKS an internal load balancer is `service.type=LoadBalancer` with the annotation
  `service.beta.kubernetes.io/azure-load-balancer-internal: "true"`.
- **Balancing:** a Service balances connections, not tasks. Each consumer stays on the node it connected to.
- **Internal port:** nodes reach each other on pod IPs, port 8082, in plaintext with the cluster token. The chart does
  not set up TLS between nodes or a NetworkPolicy.
- **Partitions:** `partitionCount` cannot change once the container holds data.
- **Health:** a node with a faulted partition stops being ready but is not restarted; delete its pod.
- **Autoscaling:** `autoscaling.enabled` scales on CPU. Every change in the number of nodes moves partitions.
- **Metrics:** set `OTEL_EXPORTER_OTLP_ENDPOINT` through `extraEnv`. No collector or dashboard is deployed.
