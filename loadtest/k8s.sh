#!/usr/bin/env bash
# Runs the load test on a local Kubernetes cluster (Docker Desktop): Azurite, three Rotor nodes, Prometheus
# and Grafana, plus the C# and Java consumers.
#
#   loadtest/k8s.sh up [default|10m|mixed]
#   loadtest/k8s.sh down
#
# 'up' seeds the queues (for 10m and mixed) and starts the consumers; 'down' removes both Helm releases, any
# seed Job, and the namespace if 'up' created it. To switch scenarios, run 'down' first: queues survive in Azurite until then. Azurite stores
# blobs on disk (AZURITE_IN_MEMORY=true keeps them in memory and loses them on restart — slower in the local
# test). STORAGE=s3 uses S3 storage and S3 leases on MinIO instead, which is lost when its pod restarts.
# ROTOR_STORAGE_CONNECTION_STRING uses that Azure Storage account instead of Azurite. CLUSTER_STORE=kubernetes keeps
# the partition leases in Kubernetes Lease objects instead of in the storage; 'down' deletes them. CONTEXT (docker-desktop), NAMESPACE (rotor), SCALE and TASKS override the defaults.
#
# TARGET=aks instead runs only the consumers here, against the AKS deployment through its Gateway: it reads
# the hostname from the AKS release's Gateway and the client token from its rotor-auth Secret
# (AKS_CONTEXT, AKS_NAMESPACE to override). Queues the consumers seed stay in Azure Storage after 'down';
# delete them with the rotor-cli image.
ENVOY_GATEWAY_VERSION=v1.10.1
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CONTEXT=${CONTEXT:-docker-desktop}
NAMESPACE=${NAMESPACE:-rotor}
SCENARIO=${2:-${SCENARIO:-default}}
SCALE=${SCALE:-1}
AZURITE_IN_MEMORY=${AZURITE_IN_MEMORY:-false}
STORAGE=${STORAGE:-azurite}
CLUSTER_STORE=${CLUSTER_STORE:-}
TOKEN=loadtest-client-token
SECRET_LABEL=rotor.loadtest/managed-by

kc() { kubectl --context "$CONTEXT" "$@"; }
hm() { helm --kube-context "$CONTEXT" "$@"; }

# build <repo name> <dockerfile> -> prints "<name>:<content tag>"
build() {
    docker build -q -t "$1" -f "$ROOT/$2" "$ROOT" >/dev/null
    local tag
    tag=$(docker image inspect -f '{{.Id}}' "$1" | cut -c8-19)
    docker tag "$1" "$1:$tag"
    echo "$1:$tag"
}

case "${1:-up}" in
up)
    case "$SCENARIO" in default | 10m | mixed) ;; *)
        echo "Unknown scenario '$SCENARIO' (default|10m|mixed)" >&2; exit 1 ;;
    esac
    case "$STORAGE" in azurite) ;; s3)
        [ -z "${ROTOR_STORAGE_CONNECTION_STRING:-}" ] ||
            { echo "STORAGE=s3 does not use ROTOR_STORAGE_CONNECTION_STRING; unset it." >&2; exit 1; } ;;
    *)
        echo "Unknown STORAGE '$STORAGE' (azurite|s3)" >&2; exit 1 ;;
    esac
    case "$CLUSTER_STORE" in "" | kubernetes) ;; *)
        echo "Unknown CLUSTER_STORE '$CLUSTER_STORE' (kubernetes, or unset to follow the storage)" >&2; exit 1 ;;
    esac
    csharp=$(build rotor-loadtest-csharp loadtest/Dockerfile.csharp-client)
    java=$(build rotor-loadtest-java loadtest/Dockerfile.java-client)
    cli=$(build rotor-cli loadtest/Dockerfile.cli)
    # The label lets 'down' tell a namespace made here from one that was already there.
    if ! kc get namespace "$NAMESPACE" >/dev/null 2>&1; then
        kc apply -f - <<EOF
apiVersion: v1
kind: Namespace
metadata:
  name: "$NAMESPACE"
  labels:
    rotor-loadtest/created: "true"
EOF
    fi

    if [ "${TARGET:-local}" = aks ]; then
        AKS_CONTEXT=${AKS_CONTEXT:-rotor-aks}
        AKS_NAMESPACE=${AKS_NAMESPACE:-$NAMESPACE}
        host=$(kubectl --context "$AKS_CONTEXT" -n "$AKS_NAMESPACE" get gateway rotor \
            -o jsonpath='{.spec.listeners[?(@.name=="https")].hostname}')
        [ -n "$host" ] || { echo "No https listener on the AKS Gateway - run deploy/aks-gateway.sh first." >&2; exit 1; }
        TOKEN=$(kubectl --context "$AKS_CONTEXT" -n "$AKS_NAMESPACE" get secret rotor-auth -o jsonpath='{.data.client-token}' | base64 -d)
        rotor_address="https://$host:8443"
    else
        rotor=$(build rotor loadtest/Dockerfile.rotor)
        hm upgrade --install eg oci://docker.io/envoyproxy/gateway-helm --version "$ENVOY_GATEWAY_VERSION" \
            -n envoy-gateway-system --create-namespace --wait --timeout 5m
        # The chart installs the controller and CRDs but not the class.
        kc apply -f - <<'EOF'
apiVersion: gateway.networking.k8s.io/v1
kind: GatewayClass
metadata:
  name: eg
spec:
  controllerName: gateway.envoyproxy.io/gatewayclass-controller
EOF

        extra=()
        if [ "$SCENARIO" != default ]; then
            # Snapshots rewrite every task of a partition, so take them less often than by default.
            ops=500000 seconds=600
            [ "$SCENARIO" = 10m ] && ops=1000000 seconds=1800
            extra+=(--set 'extraEnv[0].name=Rotor__Storage__SnapshotIntervalOps' --set-string "extraEnv[0].value=$ops"
                    --set 'extraEnv[1].name=Rotor__Storage__SnapshotIntervalSeconds' --set-string "extraEnv[1].value=$seconds")
        fi
        if [ "$STORAGE" = s3 ]; then
            extra+=(--set azurite.enabled=false --set minio.enabled=true --set storage.provider=S3
                    --set cluster.store=S3)
        fi
        if [ -n "${ROTOR_STORAGE_CONNECTION_STRING:-}" ]; then
            # A Secret made by someone else is neither overwritten nor, later, deleted.
            existing=$(kc get secret rotor-storage -n "$NAMESPACE" --ignore-not-found -o name)
            ours=$(kc get secret -n "$NAMESPACE" -l "$SECRET_LABEL=k8s.sh" --field-selector metadata.name=rotor-storage -o name)
            [ "$existing" = "$ours" ] ||
                { echo "Secret rotor-storage in $NAMESPACE was not created by this script; remove or rename it." >&2; exit 1; }
            printf %s "$ROTOR_STORAGE_CONNECTION_STRING" |
                kc create secret generic rotor-storage -n "$NAMESPACE" --from-file=connection-string=/dev/stdin \
                    --dry-run=client -o yaml |
                kc label --local -f - "$SECRET_LABEL=k8s.sh" -o yaml |
                kc apply -f -
            extra+=(--set azurite.enabled=false --set storage.existingSecret=rotor-storage)
        fi
        # Last, to win over the cluster store that goes with the storage.
        [ "$CLUSTER_STORE" != kubernetes ] || extra+=(--set cluster.store=Kubernetes)
        hm upgrade --install rotor "$ROOT/deploy/helm/rotor" -n "$NAMESPACE" --create-namespace \
            -f "$ROOT/loadtest/helm/rotor-local.yaml" \
            --set "image.tag=${rotor#*:}" --set "azurite.inMemory=$AZURITE_IN_MEMORY" \
            "${extra[@]}" --wait --timeout 15m
        rotor_address=http://rotor:8080
    fi

    scenario_args=()
    [ "$SCENARIO" != default ] && scenario_args+=(-f "$ROOT/loadtest/helm/rotor-loadtest/scenarios/$SCENARIO.yaml")
    hm upgrade --install rotor-loadtest "$ROOT/loadtest/helm/rotor-loadtest" -n "$NAMESPACE" --create-namespace \
        "${scenario_args[@]}" \
        --set "image.csharp=$csharp" --set "image.java=$java" --set "image.cli=$cli" \
        --set "rotor.address=$rotor_address" \
        --set "rotor.token=$TOKEN" --set "scale=$SCALE" \
        ${TASKS:+--set "load.TASKS=$TASKS"} --wait --timeout 30m

    if [ "${TARGET:-local}" = aks ]; then
        echo "Consumers run against $rotor_address - dashboard on the AKS Gateway (see deploy/README.md)."
    else
        echo "Dashboard:  http://localhost/d/rotor"
        echo "Prometheus: http://localhost/prometheus"
        echo "gRPC:       localhost:8080"
        if [ "$STORAGE" = s3 ]; then
            echo "MinIO:      http://localhost:9000 (S3 API), http://localhost:9001 (console)"
        elif [ -z "${ROTOR_STORAGE_CONNECTION_STRING:-}" ]; then
            echo "Azurite:    http://localhost:10000/rotor (blob endpoint)"
        fi
    fi
    echo "Pods:      kubectl --context $CONTEXT -n $NAMESPACE get pods"
    echo "Logs:      kubectl --context $CONTEXT -n $NAMESPACE logs -f deploy/rotor-loadtest-csharp-client"
    ;;
down)
    hm uninstall rotor-loadtest -n "$NAMESPACE" --ignore-not-found || true
    # Helm leaves hook resources behind, and an interrupted seed Job would keep adding tasks.
    kc delete job,secret -n "$NAMESPACE" -l app.kubernetes.io/instance=rotor-loadtest --ignore-not-found
    if [ "${TARGET:-local}" = aks ]; then
        echo "The local consumers are gone; seeded queues stay in Azure Storage (rotor-cli delete-queue removes them)."
    else
        hm uninstall rotor -n "$NAMESPACE" --ignore-not-found
        # Nodes write their leases until they have stopped, and Helm does not remove them.
        kc wait --for=delete pod -n "$NAMESPACE" -l app.kubernetes.io/instance=rotor --timeout=90s || true
        kc delete leases.coordination.k8s.io -n "$NAMESPACE" -l rotor.io/cluster=rotor --ignore-not-found || true
        kc delete secret -n "$NAMESPACE" -l "$SECRET_LABEL=k8s.sh" --ignore-not-found
        created=$(kc get namespace -l rotor-loadtest/created=true --field-selector "metadata.name=$NAMESPACE" -o name)
        if [ -n "$created" ]; then
            kc delete namespace "$NAMESPACE"
        fi
    fi
    ;;
*)
    echo "Usage: $0 [up [default|10m|mixed]|down]" >&2
    exit 1
    ;;
esac
