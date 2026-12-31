# amrelay docker compose quick start

A single-replica amrelay stand: one relay in fork mode, one Alertmanager, and
a feed that posts one demo alert every 30 s.

## Quick start

```sh
cd deploy/compose
cp secrets/keep-api-key.example secrets/keep-api-key   # then paste your Keep API key into the file
docker compose up -d
open http://localhost:8081   # WEB UI + telemetry; the demo alert appears within ~30 s
```

Then point a Keep webhook workflow at the silence API: `http://localhost:8080/api/v1/silences`
when Keep runs on the same Docker host, `http://amrelay:8080/api/v1/silences`
when Keep runs in the same compose network, or the reachable address of this
host otherwise. See `examples/keep/` for a ready workflow.

## What listens where

| URL | What |
|---|---|
| `http://localhost:8081` | WEB UI, `/metrics`, `/healthz`, `/readyz`, `/api/v1/targets` (telemetry) |
| `http://localhost:8080` | The main API: `POST /api/v1/silences`, the `/am/{target}` Alertmanager facade |
| `http://localhost:9093` | The demo Alertmanager (optional to visit) |

The telemetry server (:8081) has NO authentication by design - keep the port
private. The container is hardened: read-only root filesystem, nonroot user
65532:65532, all capabilities dropped, 256 MiB memory limit.

There is no container-internal healthcheck on amrelay: the distroless image
has no shell, curl or wget to run one with. Probe
`http://localhost:8081/healthz` from outside the container instead.

## Pointing it at a real Keep

Edit `config.yaml`:

```yaml
keep:
  url: https://keep.example.com     # your Keep base URL
  api_key_file: /etc/amrelay/secrets/keep-api-key   # already wired
```

The API key file is `secrets/keep-api-key` (mount
`./secrets:/etc/amrelay/secrets:ro` in `docker-compose.yml`); the file
content becomes the key amrelay sends to Keep. If the container cannot read
the file, loosen its permissions (`chmod o+r secrets/keep-api-key`) - the
container reads as uid 65532, not as your host user. `secrets/.gitignore`
keeps every file in that directory out of version control except the
`*.example` templates, so a real key is never committed.

Then `docker compose restart amrelay` (the configuration is read at start).

## Switching to classic mode

`classic` mode only relays alerts to Keep: the silence API and the facade
endpoints do not exist, and the Keep workflow from `examples/keep/` does not
apply. Edit `config.yaml`:

```yaml
mode: classic
```

and `docker compose restart amrelay`. The demo alert still flows to Keep;
silencing through amrelay is a fork-mode feature.
