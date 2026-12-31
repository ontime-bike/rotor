#!/usr/bin/env bash
# Exposes the AKS deployment through Gateway API: installs Envoy Gateway and cert-manager, then upgrades the
# rotor release with a Gateway (HTTPS + Let's Encrypt, gRPC on 8443) and a source allow-list.
#
#   deploy/aks-gateway.sh [staging]          # ACME server; default prod, staging for the first try
#
# Envoy Gateway v1.10.1 and cert-manager v1.22.0 are pinned. ALLOWED (default: your current public IP),
# EMAIL (Let's Encrypt notices) and KUBE_CONTEXT/NAMESPACE (rotor-aks/rotor) override the defaults.
set -euo pipefail

KUBE_CONTEXT=${KUBE_CONTEXT:-rotor-aks}
NAMESPACE=${NAMESPACE:-rotor}
TF=deploy/terraform/azure
ALLOWED=${ALLOWED:-$(curl -s https://api.ipify.org)}
EMAIL=${EMAIL:-}
ENVOY_GATEWAY_VERSION=v1.10.1
CERT_MANAGER_VERSION=v1.22.0

case "${1:-prod}" in
staging) server=https://acme-staging-v02.api.letsencrypt.org/directory ;;
prod)    server=https://acme-v02.api.letsencrypt.org/directory ;;
*) echo "Usage: $0 [staging]" >&2; exit 1 ;;
esac

# The terraform outputs gateway_hostname/gateway_dns_label give these once applied; until then derive them.
label=$(terraform -chdir=$TF output -raw gateway_dns_label 2>/dev/null || terraform -chdir=$TF output -raw acr_name)
hostname=$(terraform -chdir=$TF output -raw gateway_hostname 2>/dev/null || true)
if [ -z "$hostname" ]; then
    location=$(terraform -chdir=$TF output -raw location 2>/dev/null || awk -F'"' '/^location/ {print $2}' $TF/terraform.tfvars)
    hostname="$label.$location.cloudapp.azure.com"
fi
# ALLOWED takes addresses and CIDRs, separated by commas or spaces.
cidrs=()
for entry in ${ALLOWED//,/ }; do
    [[ $entry =~ ^([0-9]+\.){3}[0-9]+$ ]] && entry+=/32
    [[ $entry == *:* && $entry != */* ]] && entry+=/128
    cidrs+=("$entry")
done
[ ${#cidrs[@]} -gt 0 ] || { echo "No allowed source: set ALLOWED." >&2; exit 1; }
allowed=$(IFS=,; echo "${cidrs[*]}")
echo "Hostname: $hostname   allow-list: $allowed   ACME: $server"

helm --kube-context "$KUBE_CONTEXT" upgrade --install eg oci://docker.io/envoyproxy/gateway-helm \
    --version "$ENVOY_GATEWAY_VERSION" -n envoy-gateway-system --create-namespace \
    --set deployment.envoyGateway.resources.requests.cpu=25m \
    --set deployment.envoyGateway.resources.requests.memory=64Mi \
    --wait --timeout 10m

# The chart installs the controller and CRDs but not the class.
kubectl --context "$KUBE_CONTEXT" apply -f - <<'EOF'
apiVersion: gateway.networking.k8s.io/v1
kind: GatewayClass
metadata:
  name: eg
spec:
  controllerName: gateway.envoyproxy.io/gatewayclass-controller
EOF

# Gateway API CRDs must exist before cert-manager starts (the EG chart just installed them).
helm --kube-context "$KUBE_CONTEXT" upgrade --install cert-manager oci://quay.io/jetstack/charts/cert-manager \
    --version "$CERT_MANAGER_VERSION" -n cert-manager --create-namespace \
    --set crds.enabled=true \
    --set config.enableGatewayAPI=true \
    --set resources.requests.cpu=10m --set resources.requests.memory=32Mi \
    --set cainjector.resources.requests.cpu=10m --set cainjector.resources.requests.memory=32Mi \
    --set webhook.resources.requests.cpu=10m --set webhook.resources.requests.memory=32Mi \
    --set startupapicheck.resources.requests.cpu=10m --set startupapicheck.resources.requests.memory=32Mi \
    --wait --timeout 10m

helm --kube-context "$KUBE_CONTEXT" upgrade rotor deploy/helm/rotor -n "$NAMESPACE" --reset-then-reuse-values \
    --set gateway.enabled=true \
    --set "gateway.hostname=$hostname" \
    --set "gateway.azureDnsLabel=$label" \
    --set gateway.grpcPort=8443 \
    --set tls.existingSecret= \
    --set gateway.tls.enabled=true \
    --set "gateway.tls.acme.server=$server" \
    --set "gateway.tls.acme.email=$EMAIL" \
    --set "gateway.allowedSourceRanges={$allowed}" \
    --set monitoring.grafana.anonymous=false \
    --wait --timeout 10m

echo "Gateway IP: kubectl --context $KUBE_CONTEXT -n envoy-gateway-system get service -l gateway.envoyproxy.io/owning-gateway-name=rotor"
echo "Watch cert: kubectl --context $KUBE_CONTEXT -n $NAMESPACE get certificate"
