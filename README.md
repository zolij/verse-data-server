# Verse Data Server

An in-memory, single-instance receiver for the
[Verse Data Gateway v1 protocol](https://github.com/zolij/verse-data-gateway/blob/main/docs/PROTOCOL.md).
Gateway clients send telemetry over authenticated WebSockets. A separate
authenticated HTTP API provides the latest state and an SSE change stream for
an independent UI. No game controls or durable telemetry storage are provided.

## Important guarantees and limitations

- One process only: **do not scale the Deployment above one replica**. All
  telemetry, connection state and replay records disappear on process restart.
- The gateway protocol specifies deduplication across instances and restarts.
  This implementation intentionally does **not** satisfy that part of the
  protocol: it deduplicates by writer identity and batch ID only during one
  process lifetime and for the configured retention period, at least one hour.
  An older retry, or a retry after restart, can be accepted again.
- ACK means the complete validated batch and deduplication record were committed
  atomically in memory. It does not mean data survived a restart or reached an
  API reader. When deduplication or state capacity is exhausted, new batches
  receive a retryable `rate_limited` response instead of a misleading ACK.
  Existing deduplication entries are not evicted before their retention expires.
- A writer identity corresponds to one gateway. Only one connection per writer
  is active; a successful new connection supersedes the old one. A disconnected
  writer's last batch remains until process exit. Do not reuse an identity for a
  different gateway without considering that retained state and replay IDs remain.
- The gateway controls which fields it sends. Fields can contain sensitive
  player, location or contract information. Every reader key can read **all**
  writers; this is not per-user isolation. Keep keys out of logs and source
  control. TLS terminates at the ingress: restrict and protect the ingress-to-pod
  path separately.
- Snapshots are replaced, not merged. `connected` describes the receiver
  connection, not the freshness of the game data; inspect the gateway's
  `updated_at` and `last_known`. Events and statistics are only those in the
  latest batch, not a historical archive.

## Configuration and running

Create a credentials JSON file outside the repository. Generate a different
high-entropy key for each writer and reader, for example with `openssl rand
-hex 32`. Keys are at least 32 characters and contain no whitespace. The ID
must be a stable nonempty identifier of at most 128 characters; each role/ID
pair and each key must be unique.

```json
{
  "credentials": [
    { "id": "gateway-1", "role": "writer", "key": "REPLACE_WITH_RANDOM_WRITER_KEY" },
    { "id": "dashboard", "role": "reader", "key": "REPLACE_WITH_RANDOM_READER_KEY" }
  ]
}
```

The strings above are placeholders, not usable credentials. Set `CREDENTIALS_FILE`
to the file path and run the binary. The server listens on `:8080`; it serves
plain HTTP and expects TLS to be supplied by a trusted reverse proxy. An invalid
or missing credentials file prevents startup. The entire file is reread every
second, including after Kubernetes projected Secret updates. An invalid reload
fails closed and makes readiness fail; revoked active connections are closed.
Kubernetes Secret projection itself may take longer than the polling interval.
Do not use a `subPath` mount, which does not receive Secret updates.

Optionally, writer credentials can also be validated by an independent
RFC 7662 introspection service, while file-based writers and readers continue
to work. Configure all four `WRITER_INTROSPECTION_*` variables below or none.
Supply the client secret through a secret manager, not source control. The
issuer must implement the [writer introspection contract](docs/TOKEN_INTROSPECTION.md).
With this option enabled, `remote:` is reserved and cannot start any file
credential ID. An invalid credentials file still fails closed, including for
online writers. Reader keys never authorize writes.

| Environment variable | Default | Meaning |
| --- | ---: | --- |
| `CREDENTIALS_FILE` | required | Path to JSON credentials |
| `MAX_CLIENTS` | 256 | Distinct retained writer identities |
| `MAX_STATE_BYTES` | 268435456 | Total bytes of retained raw batches |
| `MAX_DEDUP_ENTRIES` | 800000 | Replay records |
| `DEDUP_RETENTION` | `1h` | Replay retention, at least `1h` |
| `MAX_WRITERS` | 256 | Concurrent WebSocket connections, plus one temporary takeover slot |
| `MAX_READERS` | 10 | Concurrent SSE streams and separately concurrent snapshot requests |
| `READER_BUFFER` | 64 | Pending changes per SSE stream |
| `MAX_INFLIGHT_BATCHES` | 8 | Concurrent batch validations and commits |
| `WRITER_INTROSPECTION_URL` | unset | HTTPS introspection endpoint |
| `WRITER_INTROSPECTION_CLIENT_ID` | unset | Introspection client ID |
| `WRITER_INTROSPECTION_CLIENT_SECRET` | unset | Introspection client secret |
| `WRITER_INTROSPECTION_AUDIENCE` | unset | Required writer token audience |

Numbers must be positive integers. The state-byte limit excludes replay
metadata, validation allocations, buffers, and pending SSE updates: set the pod
memory limit with ample headroom. One SSE subscriber can retain up to
`READER_BUFFER` batch references, each up to 1 MiB. The in-memory replay table
also has per-entry overhead. For example, 200 gateways at one batch per second
can create 720,000 entries per hour. Benchmark the actual payloads and
container limits before production use.

Online credentials are rechecked every 60 minutes. A previously verified
credential may continue or reconnect for up to 30 minutes from the first
transient verification failure; reconnecting does not extend that deadline.
The disconnected-token cache lasts at most 30 minutes, is bounded and is lost
on restart. Explicit rejection or expiry is never granted a grace period.
Consequently, revocation can take roughly 60 minutes normally, or 90 minutes
plus request timeout during an outage. This is not per-user read isolation.

Build and test with Go 1.27:

```sh
go test -race ./...
go vet ./...
go build ./cmd/server
docker build -t verse-data-server:local .
```

Patch Go and dependencies regularly: Go supports a shorter release window than
an LTS runtime. No metrics or persistence service is required.

For an isolated Kubernetes demo with ten synthetic gateway connections, see
the [simulation guide](docs/DEMO.md).

The opt-in synthetic concurrency check is `RUN_LOAD_TEST=1 go test -run
TestLoad200 -v ./internal/server`. One development run with a 2-CPU, 2-GiB
container used 200 writers, 10 SSE readers and 600 batches of 519 bytes over
about 15 seconds; the largest measured ACK latency was below 1 ms. Go's reported
heap allocation at the end was about 9 MiB. This is a local in-process test,
not an ingress, production-capacity, maximum-payload or latency guarantee.

## Container image publishing

The GitHub Actions workflow publishes the server image for `linux/amd64` to
`ghcr.io/zolij/verse-data-server` (or the corresponding repository name in a
fork). Pushing a Git tag beginning with `v`, such as `v1.2.3`, publishes the
matching image tag and `sha-<full-commit-sha>`. Git tag characters unsupported
in Docker tags are replaced with `-`. A manual workflow run publishes the SHA
tag; when run on `main`, it also updates `latest`. Pushes to `main` do not
automatically publish an image, and version tag pushes do not update `latest`.
The simulator image is not published by this workflow.

The workflow authenticates with `GITHUB_TOKEN` and requires permission to write
packages. GHCR packages may initially be private; configure package visibility
or registry credentials for consumers as needed. For Kubernetes, select a
published image tag and configure an `imagePullSecret` if the cluster cannot
pull the package anonymously.

## API

All API paths except health checks require `Authorization: Bearer <key>`. Do
not put keys in URLs. No CORS policy is enabled; serve the future browser UI
from the same origin through the trusted proxy, or configure a narrowly scoped
CORS policy at that proxy. Browser SSE must use `fetch` (native `EventSource`
cannot set the bearer header).

- `GET /v1/telemetry/stream` upgrades authenticated writer requests to WebSocket.
  Text messages may be fragmented and are limited to 1 MiB. The maximum rate is
  five messages/second per writer identity with a burst of ten, including
  across reconnects. Duplicate JSON object keys and nesting over 32 levels are
  rejected. The gateway's
  configured endpoint can use `wss://<host>/v1/telemetry/stream`.
- `GET /v1/clients` returns `{epoch, revision, clients}`. Each client contains
  its stable `id`, `connected`, its most recent `revision`, and, after a batch
  arrives, `received_at` and `batch`.
- `GET /v1/events` is an SSE stream. It starts with `snapshot_begin` containing
  `{epoch, revision}`, zero or more `snapshot_client` events containing one
  client object each, and `snapshot_end` containing the same epoch and revision.
  The snapshot is consistent as of that revision. Subsequent `change` events
  carry `{epoch, revision, client}`; revisions are monotonically increasing.
  `heartbeat` events carry `{epoch}`. Buffer the initial snapshot until
  `snapshot_end`, then apply changes in order. On any disconnect, missing
  revision or epoch change, discard the partial view and reconnect for a new
  snapshot. There is no replay cursor. Slow readers are disconnected rather
  than silently losing changes. SSE response buffering must be disabled.
- `GET /health/live` and `GET /health/ready` return 204 when healthy. Restrict
  their exposure at the ingress as appropriate.

## Kubernetes

The [base manifest](deploy/kubernetes.yaml) uses placeholders. To deploy with
local, environment-specific values without committing them, copy the example
Kustomize overlay and edit the copy:

```sh
cp -R overlays/local.example overlays/local
```

The Deployment runs as UID and GID 65532, matching the distroless image's
nonroot user and allowing Kubernetes to verify `runAsNonRoot`.

In `overlays/local/kustomization.yaml`, set the image name and a
published tag, Ingress class, TLS Secret name, and hostname in **both** the TLS
and rule patches. To target a namespace, uncomment and edit the `namespace`
field; the namespace must already exist. Without it, kubectl uses the current
context's namespace. The `local` directory is ignored by Git; the tracked
example contains only placeholders.

Copy your private credentials file into the overlay. Kustomize generates the
`verse-data-server-credentials` Secret with a fixed name from this file, in the
same namespace as the Deployment. Keep the local file private; it is not
encrypted by Git or Kubernetes.

```sh
install -m 600 /secure/path/credentials.json overlays/local/credentials.json
kubectl config current-context
```

Review the rendered resources with care: `kubectl kustomize overlays/local`
prints the Secret, whose base64-encoded contents are not encrypted. Do not put
the output in logs or source control. Provision the TLS Secret with a
certificate for the configured hostname in the same namespace. For example,
with the TLS Secret name from the example overlay:

```sh
kubectl -n <namespace> create secret tls verse-data-server-tls \
  --cert=/secure/path/tls.crt --key=/secure/path/tls.key
kubectl -n <namespace> apply -k overlays/local
```

Replace `<namespace>` with the overlay namespace, or the context namespace if
the overlay does not set one. Use the existing TLS Secret if already
provisioned. After changing credentials, update the local file and apply the
overlay again; the server reloads projected Secret updates automatically.

For online writers, add the following environment entries to the Deployment
and provision the referenced Secret securely. The audience and client
credentials must match the issuer's configuration; trust its HTTPS certificate.

```yaml
- name: WRITER_INTROSPECTION_URL
  value: https://issuer.example.org/oauth2/introspect
- name: WRITER_INTROSPECTION_AUDIENCE
  value: https://telemetry.example.org
- name: WRITER_INTROSPECTION_CLIENT_ID
  valueFrom:
    secretKeyRef:
      name: verse-data-introspection
      key: client-id
- name: WRITER_INTROSPECTION_CLIENT_SECRET
  valueFrom:
    secretKeyRef:
      name: verse-data-introspection
      key: client-secret
```

The ingress controller must forward `Authorization` and WebSocket Upgrade,
support idle connections longer than the gateway's 20-second ping interval and
10-second pong timeout (at least 60 seconds, preferably 90 or more), and avoid
buffering SSE. Configure the controller's actual timeout and buffering options;
the generic Ingress resource cannot express these portably. No redirect or
browser challenge may intercept the gateway route. Limit direct Service access,
apply network policies appropriate to the cluster, and secure the internal hop.
The deployment uses `Recreate` to avoid overlapping independent states. It is
not highly available: rollout, eviction or restart loses all runtime state.

## Future horizontal scaling

Multiple replicas require a shared state and cross-pod event mechanism: atomic
deduplication and latest-state updates, globally coherent revisions, fenced
connection ownership, and gap detection/resynchronization for SSE. Sticky
sessions alone do not provide these guarantees; a lossy pub/sub feed alone is
not a consistent snapshot. A future RAM-only backend may outlive individual
pods but still loses state when the complete backend stops; persistence must be
explicitly disabled if the runtime-only requirement remains. Backend choice,
failure semantics, partitioning and capacity need separate design and testing.

This is an independent community project, not affiliated with Cloud Imperium
Games.

The gateway's actual delivery client was also exercised through a local TLS
Nginx proxy. During an idle test it reconnected before the second batch, both
through the proxy and directly; delivery still recovered. A separate WebSocket
ping test stayed connected through the proxy. The cause of the gateway client's
idle reconnect has not been established.
