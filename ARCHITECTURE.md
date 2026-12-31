# amrelay architecture

This document describes how amrelay is built and how one poll cycle flows
through it. Configuration behavior, coordination timings and endpoint
semantics are specified in the [README](./README.md); here we focus on the
components and their data flow.

## Components

amrelay is a single process with two independent HTTP servers and a set of
per-target worker components. The API server (default `:8080`) owns everything
that can change state: the silence management API and the Alertmanager facade,
both behind the authentication middleware, both registered only in `fork`
mode. The telemetry server (default `:8081`) is unauthenticated by design and
serves metrics, probes, the Prometheus API style status endpoints and the
read-only WEB UI. The two servers share nothing but the metrics registry and
the readiness callback, so a blocked API server never affects probes and
metrics. On the work side, one goroutine per configured target polls its
Alertmanager, merges the configured labels, feeds a per-target state tracker
and enqueues event batches; one dispatcher worker per target delivers the
batches to Keep through the shared Keep client; the reconciler runs inline in
the poll loop; the coordinator decides which targets this replica owns; and
the status collector merges the published snapshots of all of them into the
one view the telemetry server serves. Handlers read published snapshots
through atomic pointers, so probes, metrics and status endpoints answer even
while a target's poll hangs.

```mermaid
flowchart LR
    subgraph ext["External systems"]
        AM["Alertmanager HA cluster<br/>GET /api/v2/alerts"]
        KAPI["Kubernetes API<br/>coordination.k8s.io Leases"]
        KEEP["Keep"]
        OP["Operator browser"]
    end

    subgraph proc["amrelay process"]
        direction TB
        subgraph api["API server :8080, fork mode"]
            MW["Auth middleware<br/>basic or bearer"]
            SIL["Silence API<br/>/api/v1/..."]
            FAC["Alertmanager facade<br/>/am/target"]
        end
        subgraph tel["Telemetry server :8081"]
            MET["/metrics /healthz /readyz"]
            STA["/api/v1/status/..."]
            UI["WEB UI / and /config"]
        end
        subgraph perTarget["Per-target, one goroutine each"]
            POL["Poller goroutine"]
            LM["Label merger"]
            TRK["State tracker"]
            REC["Reconciler step"]
        end
        DIS["Dispatcher<br/>one queue and one worker per target"]
        KC["Keep client"]
        CO["Coordinator<br/>none / static / k8s"]
        COL["Status collector"]
    end

    CO -->|"Acquired and Lost hooks"| POL
    CO -->|"Lease get, create, update"| KAPI
    POL -->|"poll all URLs in parallel"| AM
    POL --> LM
    LM --> TRK
    POL -->|"run inline after a successful poll"| REC
    TRK -->|"event batches"| DIS
    REC -->|"resolved batches"| DIS
    REC -->|"POST /alerts/query"| KC
    DIS -->|"one request per batch"| KC
    KC --> KEEP
    SIL -->|"silence calls with target credentials"| AM
    FAC -->|"forward four paths with target credentials"| AM
    POL -->|"published snapshots"| COL
    DIS -->|"counters and queue depth"| COL
    TRK -->|"firing and suppressed counts"| COL
    CO -->|"type, identity, readiness"| COL
    COL --> STA
    COL --> MET
    OP --> UI
```

## One poll cycle

Every target goroutine polls immediately after start and then on every tick
of the target poll interval. A poll fetches all URLs of the target's
Alertmanager cluster in parallel and merges the answers into one union: an
alert counts as present when at least one URL reported it. The label merger
decorates the result with the target's configured labels before the state
machine sees it, so the tracker compares content and computes fingerprints
on the final label set. The tracker turns the poll into one batch of events,
the poller hands the batch to the dispatcher, and the dispatcher worker
delivers it as one request to Keep - or drops it whole when the queue is
full. When reconciliation is due, it runs inline in the same goroutine right
after the events of this poll are enqueued, so it sees exactly the tracker
state that produced them and its own events keep the target's queue order. A
slow Keep query therefore delays only the next poll of this target.

```mermaid
sequenceDiagram
    autonumber
    participant P as Poller goroutine
    participant AM as Alertmanager
    participant LM as Label merger
    participant T as State tracker
    participant D as Dispatcher
    participant KC as Keep client
    participant K as Keep

    P->>AM: GET /api/v2/alerts on every URL in parallel
    AM-->>P: per URL answers, merged into one union
    P->>LM: decorate alerts with configured labels
    LM-->>P: final labels, relayed fingerprint, source fields
    P->>T: Apply poll result
    T-->>P: one event batch, firing, suppressed and resolved
    P->>D: enqueue the batch, dropped whole when the queue is full
    D->>KC: render once, send as one request
    KC->>K: POST /alerts/event with X-API-KEY
    K-->>KC: 2xx
    KC-->>D: done
    Note over D,K: network errors, 5xx, 408 and 429 retry with<br/>exponential backoff, other 4xx drop the batch
    P->>KC: reconcile when due, POST /alerts/query
    KC->>K: query active alerts of the provider
    K-->>KC: active alerts
    KC-->>P: active alerts
    Note over P: one resolved event per orphan, Keep minus Alertmanager,<br/>countdown alerts count as present
    P->>D: enqueue the resolved batch
```

## Alert state machine

The tracker of a target follows one entry per alert, keyed by the source
fingerprint. Classification is simple: `firing` everywhere, plus `suppressed`
in `fork` mode when Alertmanager reports the alert under an active silence
(`status.silencedBy` not empty). An alert missing from a successful poll
starts a countdown; only after `resolve_after` consecutive missed polls does
it produce a `resolved` event. Failed polls never reach the tracker, so a
full outage freezes the state instead of resolving anything. Under the
`override` label conflict policy two Alertmanager alerts can collapse onto
one relayed fingerprint; they stay separate entries, and when one twin
disappears the tracker emits no resolved event for the shared fingerprint
but re-sends the surviving twin instead.

```mermaid
stateDiagram-v2
    direction TB
    [*] --> firing: alert appears in a successful poll, no active silence
    [*] --> suppressed: fork mode, alert appears under an active silence
    firing --> firing: no change, no event
    firing --> suppressed: fork mode, silence becomes active
    suppressed --> firing: silence lifted
    firing --> counting: absent from one successful poll
    suppressed --> counting: absent from one successful poll
    counting --> counting: still absent, miss count below resolve_after, no event
    counting --> firing: present again, miss count reset
    counting --> resolved: absent from resolve_after consecutive polls
    resolved --> [*]: one resolved event emitted, entry removed
    note right of counting
        override twins: two alerts collapsed onto one
        relayed fingerprint stay separate entries here.
        A resolving entry that shares its fingerprint
        with a present twin emits no resolved event -
        the surviving twin is re-sent instead.
    end note
```

A poll flagged as a refresh (`refresh_interval`) re-sends every currently
present alert with its current status, which updates `lastReceived` in Keep
without changing any tracked state.

## Ownership session

Under a coordinator (`static` or `k8s`) every target starts not owned and the
target's goroutine waits. The ownership grant starts a session: the tracker
and the loop bookkeeping are reset, the snapshots are cleared, an owned
pre-poll status is published, reconciliation is triggered, and the loop polls
immediately and then on every tick. A loss cancels the session context, so an
in-flight poll returns and records nothing; the tracker is reset and the
unowned snapshot is published without `resolved` events - the reconciliation
of the new owner closes what resolved during the handover. `none` and
`static` ownership never change at runtime; only `k8s` goes through the full
cycle below.

```mermaid
stateDiagram-v2
    direction TB
    [*] --> unowned: target configured under a coordinator
    unowned --> polling: Acquired, full state reset, first poll at once, reconciliation triggered at session start
    polling --> polling: renew the Lease every D/3, poll every poll_interval
    polling --> clearing: Lost, renewals failed for 2D/3 or the Lease was taken over
    clearing --> unowned: in-flight poll discarded, state reset without resolved events, unowned snapshot published, amrelay_up set to 0
    unowned --> polling: Acquired again, the replica takes the target back once the Lease is free
    polling --> [*]: graceful stop, the poller stops first, the Lease is released as target released
    unowned --> [*]: shutdown while not owning
```

The ownership flags, the gauge and the session bookkeeping are consistent by
construction: every grant and revoke runs under one mutex with a captured
lease term, so a late grant for an already released Lease is a no-op.

## The facade and the Silence API in fork mode

Both live on the API server behind one authentication middleware. Callers
authenticate against amrelay with `api.auth` credentials; amrelay then talks
to the target's Alertmanager with the credentials configured for that target,
so the caller never needs the Alertmanager secrets. The Keep Prometheus
provider of the fork speaks plain Alertmanager to the facade
(`alertmanager_url` pointing at `/am/{target}`, basic auth only); the Keep
silence workflow speaks amrelay's own Silence API. The two share one limit of
32 concurrent upstream calls.

```mermaid
flowchart LR
    PROV["Keep Prometheus provider<br/>alertmanager_url = http://amrelay.example.com/am/billing"]
    WF["Keep webhook workflow<br/>POST /api/v1/silences"]
    OPS["Operator or automation"]

    subgraph api["amrelay API server :8080"]
        MW["Auth middleware<br/>api.auth basic users or bearer tokens"]
        FAC["Facade /am/target"]
        SIL["Silence API"]
    end

    AM["Alertmanager HA cluster"]

    PROV -->|"basic auth"| MW
    WF -->|"bearer token or basic auth"| MW
    OPS -->|"bearer token or basic auth"| MW
    MW --> FAC
    MW --> SIL
    FAC -->|"forward with the target credentials from config"| AM
    SIL -->|"silence calls with the target client"| AM
```

The facade forwards exactly four paths (`/api/v2/alerts`, `/api/v2/silences`,
`/api/v2/silence/{id}`, `/api/v2/status`) with the method, the raw query
string and the body; every other path answers 404 in Alertmanager's error
shape. It forwards on every replica, writes included: a silence write goes
straight to Alertmanager, and the owning replica picks the change up on its
next poll. A forwarded write to an HA cluster is replayed on the next URL
only when the transport never handed a connection to the attempt, so one
request can never create two silences.

## Deployment views

### Single replica with docker compose

The compose example in [deploy/compose](./deploy/compose/README.md) runs one
amrelay container in `fork` mode next to a demo Alertmanager and a feed that
posts one demo alert every 30 s. Keep runs outside the compose stack
(typically on the Docker host); the Keep webhook workflow reaches the
silence API through the published API port, and the operator watches the
telemetry port.

```mermaid
flowchart LR
    subgraph compose["docker compose on one host"]
        RELAY["amrelay<br/>API :8080, telemetry :8081"]
        DEMOAM["Alertmanager :9093"]
        FEED["alert-feed<br/>one demo alert every 30 s"]
    end
    KEEP["Keep on the Docker host"]
    WF["Keep webhook workflow"]
    OP["Operator browser"]

    FEED -->|"POST /api/v2/alerts"| DEMOAM
    RELAY -->|"poll :9093"| DEMOAM
    RELAY -->|"events with X-API-KEY"| KEEP
    WF -->|"POST /api/v1/silences"| RELAY
    OP -->|"UI and status on :8081"| RELAY
```

### Two replicas with Leases

In Kubernetes with `coordination.type: k8s` a Deployment of two replicas
shares the configured targets through one Lease per target. Each replica
elects on every Lease; while both are up, exactly one of them polls each
target, and the Service fronts both so any replica can serve any request.
The chart renders the Lease-scoped RBAC and sets the pod name as the holder
identity.

```mermaid
flowchart TB
    KAPI["Kubernetes API"]

    subgraph ns["namespace amrelay"]
        SVC["Service<br/>api 8080, telemetry 8081"]
        LB1["Lease amrelay-billing<br/>held by replica 1"]
        LB2["Lease amrelay-network<br/>held by replica 2"]
        subgraph dep["Deployment amrelay, 2 replicas"]
            R1["amrelay replica 1<br/>polls billing"]
            R2["amrelay replica 2<br/>polls network"]
        end
    end

    AM1["Alertmanager for billing"]
    AM2["Alertmanager for network"]
    KEEP["Keep"]

    R1 -->|"renew"| LB1
    R2 -->|"renew"| LB2
    LB1 --> KAPI
    LB2 --> KAPI
    R1 -->|"poll owned targets"| AM1
    R2 -->|"poll owned targets"| AM2
    SVC --> R1
    SVC --> R2
    R1 -->|"events"| KEEP
    R2 -->|"events"| KEEP
```

After a crash of a replica the survivor takes the orphaned targets over
within `lease_duration` plus up to 2.2 x `lease_duration` / 3 of jittered
acquire delay; a graceful stop releases the Leases at once. The two HA
alerting rules from the README watch for the states coordination cannot fix:
an owned target that is down, and a target that nobody owns.

### The fork's Keep provider through a Service

The Keep Prometheus provider of the fork pulls alerts from the facade. In
Kubernetes it addresses a Service, not a pod: any replica can answer, because
a non-owner fetches fresh from Alertmanager and the owner answers from its
snapshot. One provider per target points at its own `/am/{target}` route.

```mermaid
flowchart LR
    KEEP["Keep"]
    subgraph cluster["Kubernetes cluster"]
        SVC["Service amrelay<br/>api 8080"]
        P1["amrelay replica 1"]
        P2["amrelay replica 2"]
    end
    AM["Alertmanager"]

    KEEP -->|"Prometheus provider, basic auth,<br/>alertmanager_url /am/billing"| SVC
    SVC --> P1
    SVC --> P2
    P1 -->|"forward with the target credentials"| AM
    P2 -->|"forward with the target credentials"| AM
```

The provider authenticates with basic auth against `api.auth` of amrelay;
amrelay holds the real Alertmanager credentials per target and forwards with
them. Bearer API auth or a client-certificate requirement on the API server
would reject exactly this provider, so amrelay warns about both at startup
in `fork` mode.
