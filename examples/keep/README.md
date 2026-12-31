# Silencing Alertmanager alerts from Keep through amrelay

This directory holds a Keep workflow that silences an alert in its
Alertmanager through amrelay: [workflow-silence.yaml](./workflow-silence.yaml).
It works in **fork mode only** - amrelay exposes `POST /api/v1/silences` and
the `/am/{target}` facade in fork mode; in classic mode these endpoints do
not exist.

## Prerequisite: the provider in Keep

Create a webhook provider in Keep named `amrelay-silences` (or rename it in
the workflow) pointing at amrelay:

- `url`: `https://amrelay.example.com/api/v1/silences` (your amrelay API
  endpoint, not the `/am/{target}` facade - the workflow uses amrelay's own
  silence API)
- `method`: `POST`
- authentication: either an `api_key` holding an amrelay bearer token (sent
  as `Authorization: Bearer <token>`) or the basic auth fields of the Keep
  webhook provider, named exactly `http_basic_authentication_username` and
  `http_basic_authentication_password`, holding an amrelay user configured
  under `api.auth.type: basic`

Both map to the API authentication of amrelay's main server; the token or
user must be allowed by `api.auth` in the amrelay configuration.

## Fingerprint semantics

- `{{ alert.fingerprint }}` is the **relayed** fingerprint: the identity
  Keep deduplicates on, computed by amrelay over the target and the final
  label set (differs from the original when the target applies configured
  labels).
- `{{ alert.sourceFingerprint }}` is the pristine Alertmanager fingerprint.

amrelay resolves a fingerprint against its published snapshot: the source
fingerprint first, the relayed one second, and it builds the silence
matchers from the alert's **original Alertmanager labels** as exact-equality
pairs (no regex), sorted by name. When several alerts share one relayed
fingerprint (the `override` label conflict policy can collapse twins),
amrelay rejects the request and asks for the source fingerprint.

The other body fields: `target` is the amrelay target name, and exactly one
of `duration` (Go duration syntax, e.g. `2h`) or `endsAt` (RFC 3339, in the
future) sets the term; `comment` and `createdBy` are required.

`createdBy` must be a non-empty static text (the workflow example uses
`keep-workflow`): Keep's alert model has no creator field, so a template
over the alert cannot produce an author, and amrelay rejects an empty
`createdBy` with 400.

## curl equivalent

```sh
curl -X POST https://amrelay.example.com/api/v1/silences \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{"target":"billing","comment":"silenced from keep","createdBy":"ops","duration":"2h","fingerprint":"<relayed fingerprint>"}'
```

The answer carries the silence id: `{"status":"success","data":{"id":"...",
"target":"billing","endsAt":"..."}}`. Every create and delete is audited in
the amrelay log with `audit=true`.
