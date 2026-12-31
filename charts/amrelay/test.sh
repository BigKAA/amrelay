#!/bin/sh
# Render matrix for the amrelay chart: helm lint plus a set of helm template
# cases with assertions on the output.
#
# Usage: sh charts/amrelay/test.sh
#
# The script uses the helm binary from PATH when it is available, otherwise
# it runs helm through the alpine/helm image (one short container per call;
# override with HELM_IMAGE, default alpine/helm:3.16.4). Setting HELM_IMAGE
# always forces docker mode. Run it from anywhere.

set -eu

CHART_DIR=$(cd "$(dirname "$0")" && pwd)
REPO_DIR=$(cd "$CHART_DIR/../.." && pwd)
IMAGE="${HELM_IMAGE:-alpine/helm:3.16.4}"

cd "$REPO_DIR"

helm_cmd() {
  if [ -n "${HELM_IMAGE:-}" ]; then
    docker run --rm -v "$REPO_DIR":/work:ro --workdir /work "$IMAGE" "$@"
  elif command -v helm >/dev/null 2>&1; then
    helm "$@"
  else
    docker run --rm -v "$REPO_DIR":/work:ro --workdir /work "$IMAGE" "$@"
  fi
}

PASS=0
FAIL=0
# The case files live under the repository root (not in /tmp) so that the
# same relative paths work when helm runs on the host and when it runs
# inside the alpine/helm container, where only the repo tree is mounted.
TMP=".amrelay-chart-test-tmp"
rm -rf "$TMP"
mkdir -p "$TMP"
trap 'rm -rf "$TMP"' EXIT

ok() { PASS=$((PASS + 1)); echo "PASS: $1"; }
bad() { FAIL=$((FAIL + 1)); echo "FAIL: $1"; }

# has FILE STRING DESCRIPTION - FILE must contain the fixed STRING.
has() {
  if grep -qF -- "$2" "$1"; then ok "$3"; else bad "$3"; fi
}

# lacks FILE STRING DESCRIPTION - FILE must NOT contain the fixed STRING.
lacks() {
  if grep -qF -- "$2" "$1"; then bad "$3"; else ok "$3"; fi
}

render() { # OUT_FILE VALUES_FILE LABEL [EXTRA_HELM_ARGS...]
  _out="$1"; _values="$2"; _label="$3"; shift 3
  if helm_cmd template amrelay charts/amrelay -f "$_values" "$@" > "$_out" 2>&1; then
    return 0
  fi
  sed -n '1,30p' "$_out"
  bad "render ($_label): helm template exited non-zero"
  exit 1
}

echo "== helm version"
helm_cmd version --short

echo "== helm lint --strict"
if helm_cmd lint charts/amrelay --strict >/dev/null 2>&1; then
  ok "helm lint --strict charts/amrelay"
else
  helm_cmd lint charts/amrelay --strict || true
  bad "helm lint --strict charts/amrelay"
fi

# --- case values files -----------------------------------------------------

cat > "$TMP/defaults.yaml" <<'EOF'
# Only the chart defaults.
EOF

cat > "$TMP/k8s-inline.yaml" <<'EOF'
config:
  inline:
    mode: classic
    coordination:
      type: k8s
    targets:
      - name: billing
        url: http://billing-alertmanager:9093
      - name: network
        url: http://network-alertmanager:9093
EOF

cat > "$TMP/ingress.yaml" <<'EOF'
ingress:
  enabled: true
  className: nginx
  hosts:
    - host: amrelay.example.com
      paths:
        - path: /
          pathType: Prefix
EOF

cat > "$TMP/httproute.yaml" <<'EOF'
httpRoute:
  enabled: true
  parentRefs:
    - name: gateway
      namespace: gateway-system
  hostnames:
    - amrelay.example.com
EOF

cat > "$TMP/external.yaml" <<'EOF'
config:
  existingConfigMap: my-amrelay
rbac:
  leaseCoordination: on
  leaseTargetNames:
    - billing
EOF

cat > "$TMP/replicas3.yaml" <<'EOF'
replicaCount: 3
EOF

cat > "$TMP/required.yaml" <<'EOF'
replicaCount: 2
podAntiAffinity: required
EOF

cat > "$TMP/fail-no-names.yaml" <<'EOF'
config:
  existingConfigMap: my-amrelay
rbac:
  leaseCoordination: on
EOF

# --- cases -----------------------------------------------------------------

echo "== case: defaults"
render "$TMP/defaults.out" "$TMP/defaults.yaml" defaults
has "$TMP/defaults.out" "kind: ConfigMap" "defaults: ConfigMap is rendered from config.inline"
has "$TMP/defaults.out" "kind: Deployment" "defaults: Deployment is rendered"
has "$TMP/defaults.out" "kind: Service" "defaults: Service is rendered"
has "$TMP/defaults.out" "name: telemetry" "defaults: Service carries the named telemetry port"
has "$TMP/defaults.out" "checksum/config" "defaults: pod template carries the ConfigMap checksum"
lacks "$TMP/defaults.out" "kind: Role" "defaults: no Role without k8s coordination"
lacks "$TMP/defaults.out" "kind: HTTPRoute" "defaults: HTTPRoute disabled"
lacks "$TMP/defaults.out" "kind: Ingress" "defaults: Ingress disabled"

echo "== case: inline config with coordination.type k8s (billing, network)"
render "$TMP/k8s-inline.out" "$TMP/k8s-inline.yaml" k8s-inline
has "$TMP/k8s-inline.out" "kind: Role" "k8s-inline: Role is rendered"
has "$TMP/k8s-inline.out" "amrelay-0c95c7ece1ce1a97" "k8s-inline: Role scopes billing (amrelay-0c95c7ece1ce1a97)"
has "$TMP/k8s-inline.out" "amrelay-3009be769fb8f956" "k8s-inline: Role scopes network (amrelay-3009be769fb8f956)"
has "$TMP/k8s-inline.out" "kind: RoleBinding" "k8s-inline: RoleBinding is rendered"
has "$TMP/k8s-inline.out" "AMRELAY_COORDINATION_IDENTITY" "k8s-inline: identity env is set"
has "$TMP/k8s-inline.out" "fieldPath: metadata.name" "k8s-inline: identity comes from metadata.name"
lacks "$TMP/k8s-inline.out" "amrelay-df384ae97c77ad30" "k8s-inline: unknown target hashes are not granted"

echo "== case: ingress.enabled"
render "$TMP/ingress.out" "$TMP/ingress.yaml" ingress --show-only templates/ingress.yaml
has "$TMP/ingress.out" "kind: Ingress" "ingress: Ingress is rendered"
has "$TMP/ingress.out" "name: api" "ingress: backend service port is the api port"
lacks "$TMP/ingress.out" "name: telemetry" "ingress: the telemetry port is never published"

echo "== case: httpRoute.enabled"
render "$TMP/httproute.out" "$TMP/httproute.yaml" httproute --show-only templates/httproute.yaml
has "$TMP/httproute.out" "kind: HTTPRoute" "httproute: HTTPRoute is rendered"
has "$TMP/httproute.out" "port: 8080" "httproute: backendRef targets the api port (8080)"
lacks "$TMP/httproute.out" "port: 8081" "httproute: the telemetry port (8081) is never published"

echo "== case: external ConfigMap with rbac.leaseCoordination on"
render "$TMP/external.out" "$TMP/external.yaml" external
lacks "$TMP/external.out" "kind: ConfigMap" "external: no ConfigMap is rendered"
has "$TMP/external.out" "kind: Role" "external: Role is rendered from leaseTargetNames"
has "$TMP/external.out" "amrelay-0c95c7ece1ce1a97" "external: Role scopes billing (amrelay-0c95c7ece1ce1a97)"
lacks "$TMP/external.out" "amrelay-3009be769fb8f956" "external: only the listed targets are granted"

echo "== case: replicaCount 3"
render "$TMP/replicas3.out" "$TMP/replicas3.yaml" replicas3
has "$TMP/replicas3.out" "replicas: 3" "replicas3: replicas: 3"

echo "== case: podAntiAffinity required"
render "$TMP/required.out" "$TMP/required.yaml" required
has "$TMP/required.out" "requiredDuringSchedulingIgnoredDuringExecution" "required: hard anti-affinity rule is rendered"

echo "== case: rbac.leaseCoordination on without names must fail"
set +e
OUT=$(helm_cmd template amrelay charts/amrelay -f "$TMP/fail-no-names.yaml" 2>&1)
RC=$?
set -e
if [ "$RC" -ne 0 ] && printf '%s' "$OUT" | grep -qF "no target names are known"; then
  ok "no-names: chart refuses lease RBAC without target names"
else
  bad "no-names: chart refuses lease RBAC without target names"
fi

echo
echo "== summary: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
