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

# Or, where ACR Tasks are not allowed on the subscription (TasksOperationsNotAllowed), build locally:
az acr login --name "$acr"
docker build -t "$acr.azurecr.io/rotor:$tag" -f loadtest/Dockerfile.rotor .
docker push "$acr.azurecr.io/rotor:$tag"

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

### Gateway (HTTPS, Grafana, Prometheus)

`deploy/aks-gateway.sh` installs Envoy Gateway and cert-manager and enables the chart's `gateway` block: a Gateway
on an Azure load balancer named `<dnsLabel>.<location>.cloudapp.azure.com` (DNS label annotation), a Let's Encrypt
certificate (staging by default; production with `ACME_SERVER=https://acme-v02.api.letsencrypt.org/directory`),
and a `SecurityPolicy` allow-listing `ALLOWED` CIDRs (your IP) for Grafana, Prometheus and Rotor — port 80 stays open
for ACME and only redirects to HTTPS. Grafana then requires the admin login
(`monitoring.grafana.anonymous=false`), password from `kubectl -n rotor get secret rotor-grafana
-o jsonpath='{.data.admin-password}'`.

```sh
deploy/aks-gateway.sh            # env: KUBE_CONTEXT, ALLOWED, EMAIL, ACME_SERVER
```

Afterwards: Grafana `https://<host>/` (login), Prometheus `https://<host>/prometheus` (GET and HEAD only), rotor's gRPC endpoint
`https://<host>:8443`. Envoy terminates TLS and forwards plaintext inside the cluster (the deployment sets
`Kestrel__AllowAlternateSchemes`, which the forwarded `https` scheme needs on a cleartext endpoint).

### Load test

`monitoring.enabled` adds Prometheus (receiving the nodes' metrics over OTLP) and Grafana with Rotor's dashboard.
Neither keeps data across restarts.

```sh
helm upgrade rotor deploy/helm/rotor -n "$namespace" --reset-then-reuse-values --set monitoring.enabled=true
kubectl -n "$namespace" rollout status deployment/rotor
```

With the Gateway up, run the consumers on any cluster — `loadtest/k8s.sh` puts them on Docker Desktop's:

```sh
TARGET=aks loadtest/k8s.sh up          # reads the token from secret rotor-auth on the AKS cluster
TARGET=aks loadtest/k8s.sh down        # stops the consumers; seeded queues stay until deleted
```

or fall back to a port-forward (`kubectl -n "$namespace" port-forward service/rotor 8080:8080`, address
`http://localhost:8080`). The port-forward connects every consumer to one pod — the other nodes forward its tasks
to it — and the tunnel limits throughput.

#### Mixed queues

The `mixed` scenario seeds queues of different sizes and frequencies, like the 10 million scenario but sized for
the default two-node pool — CPU is the constraint there (~4,100/s saturated a node), so it targets about
1,600 executions/s:

| Queues | Tasks each | Period | Consumer | Executions/s |
| --- | --- | --- | --- | --- |
| `hourly-1m` | 1,000,000 | 1 hour | `csharp-client` | ~278 |
| `hourly-10k` | 10,000 | 1 hour | `csharp-client` | ~3 |
| `every-5m-01` to `every-5m-10` | 40,000 | 5 minutes | `java-client` | ~1,333 in total |

```sh
TARGET=aks loadtest/k8s.sh up mixed
kubectl logs -f deploy/rotor-loadtest-csharp-client -n rotor --context docker-desktop
TARGET=aks loadtest/k8s.sh down        # then rotor-cli delete-queue to remove the seeded queues
```

`SCALE` shrinks the task counts (and the rate) below the full 1.4 million — delete the queues first, since seeding
only adds tasks. With millions of tasks, take snapshots less often than by default (`k8s.sh` does it for `10m`
and `mixed`):

```sh
helm upgrade rotor deploy/helm/rotor -n rotor --reset-then-reuse-values \
  --set 'extraEnv[0].name=Rotor__Storage__SnapshotIntervalOps' --set-string 'extraEnv[0].value=500000' \
  --set 'extraEnv[1].name=Rotor__Storage__SnapshotIntervalSeconds' --set-string 'extraEnv[1].value=600'
```

### Local load test against Azure Storage

Terraform also creates a second, premium block blob account that accepts its key, for running Rotor on your machine
against real Azure Storage. To create it without the cluster and its compute, from the repository root:

```sh
tf=deploy/terraform/azure
terraform -chdir=$tf apply -target=azurerm_storage_container.loadtest
export ROTOR_STORAGE_CONNECTION_STRING="$(terraform -chdir=$tf output -raw loadtest_storage_connection_string)"
```

Then run one of these, in the same shell:

```sh
# Docker Compose, three nodes, 10 million tasks (add SCALE=0.01 to the script to try it first)
docker compose -f loadtest/docker-compose.cluster.yml -f loadtest/docker-compose.cluster.10m.yml up -d --build
CLUSTER=1 loadtest/scenarios/10m.sh

# Local Kubernetes
loadtest/k8s.sh up 10m
```

- Run only one of them at a time: they share the `rotor` container.
- Tasks stay in the account after `down`. Remove queues with `rotor-cli delete-queue` before you stop the nodes, or
  recreate the container (`apply -replace=azurerm_storage_container.loadtest` with the same `-target`).
- Results include the latency and upload bandwidth from your machine to the region, so expect less than nodes in
  the same region would reach. Choose a `location` close to you.
- The connection string is a full-access key, and it is also kept in the Terraform state.
- You pay for what is stored and for operations; `terraform destroy` removes the account.

## The chart elsewhere

Rotor's clusters keep their state in Azure Blob Storage, so that is needed wherever the chart runs. Outside AKS, either
bind a cloud identity to the ServiceAccount (`serviceAccount.annotations`, `podLabels`) for Azure's
`DefaultAzureCredential` to use, or keep a connection string in a Secret:

```sh
kubectl create secret generic rotor-storage --from-literal=connection-string='...'
helm install rotor deploy/helm/rotor --set image.repository=... --set storage.existingSecret=rotor-storage
```

### Leases in Kubernetes

`--set cluster.store=Kubernetes` keeps partition ownership in `Lease` objects in the release's namespace instead of in
storage, which still holds the tasks (`AzureBlob` or `S3`). The chart adds the Role the nodes need.

- Stop every node before changing the store of a running release (`kubectl scale deployment <name> --replicas=0`):
  nodes using different stores do not see each other's leases.
- `helm uninstall` leaves the leases: `kubectl delete lease -l rotor.io/cluster=<release's full name>`.

## Operating it

- **Access:** the Service is `ClusterIP`. For clients outside the cluster, set `tls.existingSecret` and a client token
  first. On AKS an internal load balancer is `service.type=LoadBalancer` with the annotation
  `service.beta.kubernetes.io/azure-load-balancer-internal: "true"`.
- **Balancing:** a Service balances connections, not tasks. Each consumer stays on the node it connected to.
- **Internal port:** nodes reach each other on pod IPs, port 8082, in plaintext with the cluster token. The chart does
  not set up TLS between nodes or a NetworkPolicy.
- **Partitions:** `partitionCount` cannot change once the container holds data.
- **Health:** a node releases a faulted partition, to be reopened by itself or another node, and is not ready until then.
  A node that is shutting down is not ready either.
- **Autoscaling:** `autoscaling.enabled` scales on CPU. Every change in the number of nodes moves partitions.
- **Metrics:** set `OTEL_EXPORTER_OTLP_ENDPOINT` through `extraEnv`, or `monitoring.enabled` for an in-cluster
  Prometheus and Grafana (see [Load test](#load-test)). `monitoring.grafana.serviceType=LoadBalancer` exposes
  Grafana without a port-forward where the cluster provisions load balancers (Docker Desktop binds it to
  localhost).
- **Storage emulator:** `azurite.enabled` runs an Azurite as the storage instead of Azure, for trying the chart
  out. `azurite.inMemory` keeps blobs in memory — all tasks are lost when its pod restarts. Not for
  production.
