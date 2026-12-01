# Synthetic telemetry demo

This kit runs a **separate demo server** and simulator in Kubernetes. By
default the simulator uses ten independently authenticated WebSocket connections
and sends five-second v1 telemetry batches. The data is invented, not recorded
gameplay. No UI, real gateway, game installation, storage service, production
credentials or production server changes are required.

The ten synthetic members have different names and use vessel classes on
the same demo shard (game server), representing one fleet operation.
One is on foot; the others go through staggered parked, takeoff,
cruise and landing phases. The eight vessels use real Star Citizen model names
and game class identifiers: Avenger Titan, Cutlass Black, Corsair, Prospector,
Gladius, Carrack, C2 Hercules and Freelancer. Their individual names are
Stella Maris, Blackwake, Eventide, Auric Dawn, Peregrine, Far Horizon, Atlas and
Wayfarer; `vehicle.state.name` is separate from the model class.
Larger fleets repeat this lineup with numbered names. A pilot and gunner report
the same Cutlass Black, Blackwake. Speed and heart rate change continuously, fuel
decreases gradually, and shields and vessel hull health vary. Hull health uses
an illustrative 0–1 demo scale with distinct nominal, damaged and critical
vessels; it is separate from actor health and absent for on-foot pilots.
These values do not establish a guaranteed scale for real game telemetry.
Each batch contains a complete selected
snapshot and statistics computed from five synthetic samples. Pilots, places,
units and values are illustrative, not measurements of those ships in the game.
A spawn event appears in the first batch. Session/writer identifiers and all
telemetry values are synthetic; only the vessel model identities are real.

Members periodically leave and rejoin through actual WebSocket disconnections.
The default `-presence-cycle 120s` repeats these departures relative to simulator
startup: the Blackwake gunner is absent from 48s to 102s, the on-foot member from
60s to 90s, Stella Maris from 66s to 96s, and the Blackwake pilot from 84s to 108s.
This changes Blackwake's reporting crew from two to one to zero and back, while
six other members remain connected. Ship names, sessions and batch sequence
numbers survive planned departures, and unacknowledged batches are replayed.
Initial joins are staggered across one batch interval. Use `-presence-cycle 0`
for a fixed fleet or a cycle of at least twelve batch intervals for a faster demo.
Disconnected writers remain in the receiver's snapshot with their last telemetry.

## Safety and prerequisites

- Use a **dedicated demo namespace** and a trusted cluster. The manifest has
  its own server, Service and credentials Secret; never replace the Secret of
  an existing production server.
- This demo sends unencrypted `ws://` only within the cluster and deliberately
  opts in with `-allow-insecure`. Kubernetes networking is not automatically
  confidential: restrict access and protect this hop as appropriate. For an
  external receiver, use `wss://`, a valid trusted certificate, and omit
  `-allow-insecure`.
- The generated file contains ten writer keys **and a reader key**, all of
  which are demo secrets. Keep it private, do not commit it, and treat anyone
  who can read the Secret or mount it as able to access the demo data. The
  simulator container receives the same Secret as the demo server for
  simplicity. Do not reuse this arrangement or these keys in production.
- The server and simulator each need one replica. Scaling the simulator with
  identical keys makes its instances replace one another's connections.
- Install `kubectl`, Docker and Python 3 locally. Build images using the
  repository root as the build context, and make both images available to the
  cluster (push to an accessible registry or import into a local cluster).

## Build and create demo credentials

Replace the example image tags below with tags available to your cluster.

```sh
docker build -t verse-data-server:demo .
docker build -f Dockerfile.simulator -t verse-data-simulator:demo .

# Keep this directory outside the repository and retain it while using the demo.
DEMO_DIR="$(mktemp -d)"
docker run --rm --user "$(id -u):$(id -g)" \
  -v "$DEMO_DIR:/demo" verse-data-simulator:demo \
  init -out /demo/credentials.json -clients 10
```

`init` generates independent cryptographically random keys and a reader key,
creates the file with mode `0600`, and refuses to overwrite an existing file.
Use `-clients` from 1 to 256 to change the number of simulated writers; the
server's configured client and connection limits must accommodate that number.
The output file stays on the operator's machine until deliberately removed.

## Deploy

Use an exclusive namespace that does not contain production resources. Create
it if it does not exist, then create the demo Secret from the generated file:

```sh
kubectl create namespace verse-data-demo
kubectl -n verse-data-demo create secret generic verse-data-demo-credentials \
  --from-file=credentials.json="$DEMO_DIR/credentials.json"
kubectl -n verse-data-demo apply -f deploy/demo.yaml
```

The manifest intentionally uses invalid placeholder image names. Replace them
with your cluster-accessible tags, for example:

```sh
kubectl -n verse-data-demo set image deployment/verse-data-demo-server \
  server=YOUR_REGISTRY/verse-data-server:demo
kubectl -n verse-data-demo set image deployment/verse-data-demo-simulator \
  simulator=YOUR_REGISTRY/verse-data-simulator:demo
kubectl -n verse-data-demo rollout status deployment/verse-data-demo-server
kubectl -n verse-data-demo rollout status deployment/verse-data-demo-simulator
kubectl -n verse-data-demo logs deployment/verse-data-demo-simulator
```

Connection and retry status is logged without keys or telemetry values.
Wait a few seconds for the staggered clients to connect. If the demo Secret is
rotated, restart the simulator Deployment: it reads the credentials at startup.
The server reloads them as documented in the main README.

## Inspect the data

In another terminal, with the same `DEMO_DIR` value:

```sh
kubectl -n verse-data-demo port-forward svc/verse-data-demo 8080:80
```

In the original terminal, query the reader API without printing the key:

```sh
python3 - "$DEMO_DIR/credentials.json" <<'PY'
import json, sys, urllib.request
with open(sys.argv[1], encoding="utf-8") as file:
    credentials = json.load(file)["credentials"]
key = next(item["key"] for item in credentials if item["role"] == "reader")
request = urllib.request.Request(
    "http://127.0.0.1:8080/v1/clients",
    headers={"Authorization": "Bearer " + key},
)
with urllib.request.urlopen(request) as response:
    print(json.dumps(json.load(response), indent=2))
PY
```

The API and SSE protocol are documented in the main [README](../README.md).
The port-forwarded HTTP connection is suitable only on a trusted local machine.
Stop the port-forward and delete the dedicated demo resources and private
credentials when finished. Do not delete a namespace containing unrelated work.

## Simulator behavior

Each writer keeps its own session, stream, sequence, and key. It sends one
batch at a time and verifies the matching ACK. If a connection or ACK is lost,
the exact pending batch is retried after reconnect; temporary rate-limit
responses are respected. Permanent authentication/protocol failures terminate
the simulator with a visible error. A continuous receive and ping/pong loop
keeps idle connections alive.

This tool is a demo generator, not the gateway itself: it does not reproduce
the gateway's complete offline buffer or every telemetry field. During an
outage it retains one unacknowledged batch per writer, not a history of all
missed windows. Press Ctrl-C or terminate the pod to stop it; retained server
snapshots then show the clients as disconnected.

To run directly with an existing **demo-only** credentials file:

```sh
go run ./cmd/simulator run -credentials /secure/demo/credentials.json \
  -endpoint wss://demo.example.org/v1/telemetry/stream -interval 5s
```

The interval is configurable from 1 to 300 seconds; TLS certificate validation
is never disabled. The URL must not contain credentials, query parameters or a
fragment. The simulator does not follow redirects.
