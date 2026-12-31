# amrelay Helm chart

Deploys amrelay - the alert relay between Prometheus Alertmanager instances
and a centralized Keep (keephq) - with a ServiceAccount, a Service exposing
both listeners, Lease-scoped RBAC for `coordination.type: k8s`, and an
optional Ingress or Gateway API HTTPRoute for the API.

The container runs as the distroless nonroot user (65532:65532) with a
read-only root filesystem, no privilege escalation, all capabilities dropped
and a RuntimeDefault seccomp profile.

## Configuration delivery

amrelay reads `/etc/amrelay/config.yaml`. The chart builds it in one of three
(additive) ways, in order of precedence (lowest first):

1. `config.inline` - a YAML object rendered by the chart into a ConfigMap as
   `config.yaml`. Keys are the configuration keys of amrelay (see the
   configuration reference in the repository README). The chart refuses to
   render a release when neither `config.inline` nor
   `config.existingConfigMap` is set.
2. `config.existingConfigMap` - the name of a ConfigMap you create and manage
   yourself with a `config.yaml` key. When set, `config.inline` is ignored and
   no ConfigMap is rendered. Because the chart cannot see your configuration
   then, pass `rbac.leaseTargetNames` when you use `coordination.type: k8s`.
3. `extraEnv` - AMRELAY_* environment variables, which amrelay applies after
   the YAML file (they win).

**Secrets never go into the ConfigMap.** Use the `_FILE` pattern: point
`keep.api_key_file`, `targets[].password_file`, `targets[].bearer_token_file`,
`api.auth.tokens_file` or `api.auth.users[].password_file` at files under
`/etc/amrelay/secrets`, and set `secrets.existingSecret` to a Secret whose
keys are those files (e.g. `keep-api-key`, `am-billing-password`). The chart
mounts the Secret read-only. Changing the Secret restarts nothing (the
ConfigMap checksum annotation only covers `config.inline`); roll the pods
after changing mounted secrets.

## Replica coordination and RBAC

With `config.inline.coordination.type: k8s` the replicas elect an owner per
target through one `coordination.k8s.io/v1` Lease per target, named
`amrelay-<first 16 hex characters of sha256(target)>` (e.g. `billing` ->
`amrelay-0c95c7ece1ce1a97`). The chart renders a Role with the two rules from
the repository README - `create` on `leases` (cannot be scoped with
`resourceNames`) and `get`+`update` scoped to the deterministic Lease names -
plus a RoleBinding to the ServiceAccount, and sets
`AMRELAY_COORDINATION_IDENTITY` to the pod name.

`rbac.leaseCoordination` controls when the rules render:

- `auto` (default) - when the effective coordination type read from
  `config.inline.coordination.type` is `k8s`;
- `on` - always (use with `config.existingConfigMap`);
- `off` - never.

With `auto` and an external ConfigMap the chart cannot see the type, so
nothing renders: switch to `on` and list `rbac.leaseTargetNames`. Enabling
the rules with no known target names is a chart error. `rbac.create: false`
disables the Role and the RoleBinding entirely.

The Lease objects belong to the application, not to the chart: they survive
`helm uninstall` with their last holder and are reused by the next
installation (a replica takes a Lease with its own identity back at once,
another replica takes it over after `lease_duration`). Delete them manually
when the release is gone for good.

## Upgrading

Pass the same values file on every `helm upgrade`: a value that is not
repeated falls back to its default, so `helm upgrade --set replicaCount=3`
without `-f values.yaml` also resets `image.tag` to the chart's `appVersion`
and the pods end up in `ImagePullBackOff` when that tag does not exist.
Combine them: `helm upgrade --install ... -f values.yaml --set replicaCount=3`.

## Values

| Key | Default | Description |
|---|---|---|
| `replicaCount` | `1` | Replicas; share targets only with `coordination.type: k8s` |
| `revisionHistoryLimit` | `10` | Old ReplicaSets to keep |
| `image.repository` | `cr.cloud.yandex.net/crpklna5l8v5m7c0ipst/amrelay` | Image repository |
| `image.tag` | `""` | Image tag; empty = Chart appVersion |
| `image.pullPolicy` | `IfNotPresent` | Pull policy |
| `imagePullSecrets` | `[]` | Registry credentials |
| `nameOverride` / `fullnameOverride` | `""` | Resource name overrides |
| `serviceAccount.create` | `true` | Create the ServiceAccount |
| `serviceAccount.name` | `""` | Empty = chart name |
| `serviceAccount.annotations` | `{}` | Annotations |
| `serviceAccount.automountServiceAccountToken` | `true` | Required by `coordination.type: k8s` |
| `rbac.create` | `true` | Create Role and RoleBinding |
| `rbac.leaseCoordination` | `auto` | `auto` / `on` / `off` (see above) |
| `rbac.leaseTargetNames` | `[]` | Target names for the Lease `resourceNames` |
| `config.inline` | minimal example | Configuration rendered into a ConfigMap |
| `config.existingConfigMap` | `""` | External ConfigMap with `config.yaml` |
| `secrets.existingSecret` | `""` | Secret mounted at `/etc/amrelay/secrets` |
| `secrets.items` | `[]` | Optional volume `items` for the Secret |
| `extraEnv` | `[]` | Extra AMRELAY_* environment variables |
| `service.type` | `ClusterIP` | Service type |
| `service.ports.api` | `8080` | API port (silences, facade) |
| `service.ports.telemetry` | `8081` | Telemetry port (metrics, probes, UI) |
| `service.annotations` / `service.labels` | `{}` | Service metadata |
| `ingress.enabled` | `false` | Publish the API through an Ingress |
| `ingress.className` | `""` | IngressClass; empty = cluster default |
| `ingress.annotations` | `{}` | Ingress annotations |
| `ingress.hosts` | one example host | Hosts with paths |
| `ingress.tls` | `[]` | TLS entries |
| `httpRoute.enabled` | `false` | Publish the API through a Gateway API HTTPRoute |
| `httpRoute.parentRefs` | one example gateway | Gateways to attach to |
| `httpRoute.hostnames` | one example host | Route hostnames |
| `httpRoute.matches` | `[]` | Optional request matches |
| `probes.liveness.*` / `probes.readiness.*` | see values.yaml | Probe tuning on the telemetry port (`/healthz`, `/readyz`) |
| `terminationGracePeriodSeconds` | `30` | Covers the 15 s graceful shutdown budget |
| `strategy.type` | `RollingUpdate` | Deployment strategy |
| `strategy.rollingUpdate` | `maxSurge: 1`, `maxUnavailable: 0` | Rolling update knobs |
| `podAntiAffinity` | `preferred` | `preferred` / `required` / `disabled` on the topology key below |
| `podAntiAffinityTopKey` | `kubernetes.io/hostname` | Spread topology key |
| `podDisruptionBudget.enabled` | `false` | Create a PodDisruptionBudget |
| `podDisruptionBudget.minAvailable` | `1` | Or set `maxUnavailable` instead |
| `podAnnotations` / `podLabels` | `{}` | Pod template metadata |
| `podSecurityContext` | nonroot 65532:65532, RuntimeDefault | Pod security context |
| `containerSecurityContext` | read-only root, no escalation, drop ALL | Container security context |
| `resources` | requests 50m/64Mi, limits 500m/256Mi | Specification budget |
| `nodeSelector` / `tolerations` / `affinity` | `{}` / `[]` / `{}` | Scheduling |
| `priorityClassName` | `""` | Priority class |
| `extraVolumes` / `extraVolumeMounts` | `[]` | E.g. a CA bundle for TLS |

## Ingress and HTTPRoute notes

Both publish ONLY the api port (`8080`). The telemetry port (`8081`) serves
metrics, probes, status endpoints and the WEB UI with NO authentication by
design - the chart never routes it, and you should not expose it beyond the
cluster either. Enabling Ingress and HTTPRoute for the same host at the same
time is allowed (useful during a Gateway migration); both render
independently, so make sure they do not point at conflicting upstreams.
HTTPRoute needs the Gateway API v1 CRDs (`gateway.networking.k8s.io/v1`) in
the cluster.

## Anti-affinity caveat

`podAntiAffinity: required` plus `replicaCount` equal to the node count can
DEADLOCK a rolling update: the new pod cannot schedule until an old one
terminates, and the old one waits for the new pod to become ready. Seen on a
lab cluster. Use `strategy: Recreate` in that setup:

```yaml
strategy:
  type: Recreate
```

or use the default `preferred` anti-affinity, or add nodes. `maxUnavailable: 0`
on a single-replica release has the same effect, so scale to at least 2
replicas (and ideally 2+ nodes) before a rolling update matters.
