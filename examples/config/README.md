# amrelay configuration examples

Ready-to-adapt amrelay configurations, one per relay mode, plus the Keep
side of `fork` mode in [examples/keep](../keep/README.md).

| File | What it shows |
|---|---|
| [classic.yaml](./classic.yaml) | `classic` mode: two targets (one single Alertmanager with basic auth from a file, one HA pair with a bearer token from a file and TLS `ca_file`), global and per-target `labels` with both `label_conflict` policies, reconciliation with `keep.provider_id`, `coordination.type: none`. A note where the silence API would be - the mode itself disables it. |
| [fork.yaml](./fork.yaml) | `fork` mode: the same target shapes with `keep.provider_id` per target (required in fork), reconciliation, the silence API and facade behind `api.auth.type: basic` with passwords through `_FILE`, `coordination.type: none` active with a `k8s` variant and a `static` variant in comments. |
| [../keep/provider-prometheus.yaml](../keep/provider-prometheus.yaml) | The fork's Prometheus provider in Keep: `alertmanager_url` pointed at the amrelay facade route of one target, basic auth against `api.auth`, the password rendered from the Keep process environment. Create one provider per target. |
| [../keep/workflow-silence.yaml](../keep/workflow-silence.yaml) | A Keep workflow that silences the source alert of a Keep alert through amrelay's `POST /api/v1/silences`. |

For a runnable stand instead of templates, see
[deploy/compose](../../deploy/compose/README.md); for the chart in
Kubernetes, see [charts/amrelay](../../charts/amrelay/README.md).

## Validating a configuration

```sh
amrelay check-config --config examples/config/fork.yaml
```

`check-config` loads and validates the configuration from all sources and,
on success, prints the effective configuration as YAML with every secret
replaced by `<redacted>` (the `*_file` paths stay visible). On failure it
lists every problem it found at once. The same redaction backs
`GET /api/v1/status/config` on the telemetry server, so what you validate
here is what the running service shows there.

Validation rules worth remembering:

- unknown keys are rejected; durations use Go syntax (`30s`, `10m`);
- `mode` is required (`classic` or `fork`), `keep.url` and the Keep API key
  are required, at least one target is required;
- `fork` mode requires `keep.provider_id` on every target, and it must be
  unique across targets while reconciliation is enabled;
- a target may use basic auth or a bearer token, never both;
- missing or unreadable `*_file` secrets are load errors;
- outside a cluster, `coordination.type: k8s` refuses to start.

## How the Keep side is set up in fork mode

1. Create one Prometheus provider per amrelay target following
   [../keep/provider-prometheus.yaml](../keep/provider-prometheus.yaml):
   `alertmanager_url` points at the facade route of that target
   (`https://amrelay.example.com/am/<target>`), basic auth uses a user from
   `api.auth.users`. The provider pulls active alerts from the facade;
   amrelay holds the real Alertmanager credentials and forwards with them.
2. Create a webhook provider (for example `amrelay-silences`) pointing at
   `https://amrelay.example.com/api/v1/silences` for the silence workflow;
   it authenticates with an amrelay bearer token or basic auth user, per
   [../keep/README.md](../keep/README.md).
3. Import [../keep/workflow-silence.yaml](../keep/workflow-silence.yaml) as
   a manual workflow and run it from an alert.

The password of the provider user never sits in a committed file: put it in
a `_FILE` secret on the amrelay side
(`/etc/amrelay/secrets/api-keep-provider-password` in `fork.yaml`) and
render it from the Keep process environment on the Keep side
(`{{ env.AMRELAY_FACADE_PASSWORD }}` in the provider file, following the
Keep convention of rendering `{{ ... }}` authentication values from the
environment).
