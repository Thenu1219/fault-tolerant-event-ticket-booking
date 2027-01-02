# fault-tolerant-event-ticket-booking

A fault-tolerant distributed event ticket booking system developed for the
SCS2314 Middleware Architecture group assignment.

## Team

| Name                 | Index Number | Email                          | Role                      |
|----------------------|--------------|--------------------------------|---------------------------|
| T.L. Atapattu            | 24000213     | thenugi19@gmail.com            | Time & ordering           |
| W.K.Y. Rasanjana               | 24001724     | yasirurasanjana37@gmail.com    | Consensus                 |
| H.D.R. Kumarasinghe  | 24001104     | dinethkumarasinghe03@gmail.com | Replication & consistency |
| G.C. Radeesa         | 24001678     | cradeesa@gmail.com             | Fault tolerance           |

## How to run

For the Eventra customer portal, dashboard and isolated demonstrations, see the [Eventra startup and examiner guide](ui/README.md).

### Prerequisites

- Python 3.12 on Windows x86-64 (C0 inventory: 3.12.3).
- Git and PowerShell.
- For the Docker deployment: Docker Desktop with Linux/amd64 containers and Compose.

### 1. Clone the repository

```powershell
git clone https://github.com/Thenu1219/fault-tolerant-event-ticket-booking.git
cd fault-tolerant-event-ticket-booking
```

### 2. Create and activate a virtual environment

Use a fresh Git clone for release verification. Do not overwrite an existing
virtual environment or reuse a database from another cluster.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```powershell
python --version
python -m pip --version
python -m pip install -r requirements.txt -c constraints-windows.txt
python -m pip check
python -m pip list --format=json
python -m client --help
```

The four direct pins remain in `requirements.txt`. The two constraints files
contain the exact application/test dependency closure for the inventoried
Windows Python 3.12 host and Linux/amd64 image, respectively. The Windows
closure includes colorama; the Linux closure does not. Existing platform
version differences are preserved rather than upgraded. Bootstrap pip (and
setuptools/wheel if present) is recorded separately, not constrained as an
application dependency. Check the installed graph against the corresponding
constraints file as well as running pip check: pip check alone does not
prove exact versions or absence of unrelated installed packages. Do not use
the Windows constraints for the image or silently fall back to unconstrained
installation. A different interpreter patch or platform requires fresh
verification and recorded provenance.

### 4. Run the application

Start three separate PowerShell terminals in the repository root with the virtual
environment active. In each, run the following configuration, changing
`$nodeNumber` to 1, 2 or 3 respectively. Keep membership identical;
each node needs its own database and port.

```powershell
$nodeNumber = 1
$env:NODE_ID = "node$nodeNumber"
$env:CLUSTER_MEMBERS = '{"node1":"http://127.0.0.1:8001","node2":"http://127.0.0.1:8002","node3":"http://127.0.0.1:8003"}'
$env:DB_PATH = Join-Path $env:LOCALAPPDATA "FTB/local/node$nodeNumber.sqlite3"
python -m uvicorn src.main:app --host 127.0.0.1 --port (8000 + $nodeNumber) --workers 1
```

- Health endpoint (node1): http://127.0.0.1:8001/health
- Local Raft status (node1): http://127.0.0.1:8001/cluster/status
- Swagger API documentation (node1): http://127.0.0.1:8001/docs

Live startup requires valid node configuration and a writable, independent
SQLite database path. Do not launch multiple processes against one database.
Missing configuration or invalid durable state fails startup rather than
silently resetting state. An existing legacy v1 database requires the explicit
offline upgrade described in FTB-024 below. Stop local nodes before using
overlapping Docker ports.

Expected health response:

```json
{"status": "ok"}
```

The health endpoint indicates application process liveness only.

### 5. Run automated tests

Stop the server using Ctrl+C and execute:

```powershell
python -m pytest -v
```

## Docker Compose deployment foundation

The same Python 3.12 image runs one Uvicorn worker per node. Each node has its
own process, configuration and named storage volume. This is a deployment
foundation with live Raft startup: configured nodes initialize or restore
their own SQLite database, replay committed entries, and participate in
elections, heartbeats and replication using the existing controllers.
`GET /health` proves **process liveness only**; `GET /cluster/status` reports
local protocol state (503 if unavailable), not quorum or authoritative
booking results. The internal vote/append RPCs use typed JSON envelopes.
Public booking and replicated-read submission are described below. The internal
peer routes are intended for the trusted local demo cluster, not public access.

### Docker prerequisites

- Docker Desktop with Linux containers (or Docker Engine with the Compose v2
  plugin).
- Git and PowerShell for the verification commands.
- Host ports 8001–8005 available on loopback.

Run from the repository root:

```powershell
docker version
docker compose version
docker info
```

Check that the Docker server is reachable and reports Linux containers.
The image installs the existing direct pins using `constraints-linux.txt`.
The Dockerfile pins the Linux/amd64 manifest of the Python 3.12 slim image:
`sha256:c0f2c86bffc717a7b42cb53ff6022ff5f51f25f355ef496fca4b06b316e78fcd`.
FTB-031 C0 registry inspection associated that descriptor with index
`sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76`
and Python 3.12.16 slim-trixie. The historical FTB-030 base digest was not
available; this is a fresh pinned release candidate, not a claim that the
historical images used this digest. Existing app image IDs are not base
registry digests. Builds require registry/index access; do not bypass TLS,
authentication, or dependency checks. Exact version and digest selection
does not imply byte-identical builds or a supply-chain security audit.
Record actual architecture, Python, pip, SQLite, image ID and packages.

### Clean demonstration quickstart

1. Complete the Windows host setup above and build/inspect the pinned Linux image.
2. Start only the three-node cluster below with fault controls disabled; use
   the bounded health and configuration checks. Health is liveness, not
   readiness. Check /cluster/status and wait for an agreed leader before
   booking. The existing healthy workload verifier performs stronger
   election, commit and durable-state verification.
3. From the host venv use the CLI examples in FTB-025 below. Use a fresh
   demo project or unused request IDs and seats. Stop the three-node project
   with its own compose flags before optionally starting five nodes.
4. For reproducible measured gates, stop demo projects and run the existing
   healthy workload controls and release checklist below from a clean,
   reviewed Git checkout.

### Cluster layouts

| Node | Internal URL | Host health URL |
| --- | --- | --- |
| node1 | http://node1:8000 | http://localhost:8001/health |
| node2 | http://node2:8000 | http://localhost:8002/health |
| node3 | http://node3:8000 | http://localhost:8003/health |
| node4 (five only) | http://node4:8000 | http://localhost:8004/health |
| node5 (five only) | http://node5:8000 | http://localhost:8005/health |

The three-node project (`ftb-dev`) has configured quorum 2. The standalone
five-node project (`ftb-five`) has configured quorum 3. Internal peer URLs use
service DNS, not host-published ports, and all services listen on port 8000.
Host ports bind to `127.0.0.1`. All nodes in a given cluster use the same fixed
membership and their own volume mounted at `/data`, with
`DB_PATH=/data/node.sqlite3`. Runtime startup creates the file on a new
volume or restores its correctly bound v2 database; it never intentionally
reseeds an existing damaged database. For retained v1 volumes, follow the
offline adoption procedure below before starting the new image. The entire directory is persistent so SQLite
database, WAL and SHM files remain together.

The projects use distinct project-scoped networks and named volumes but
intentionally overlap host ports. Run **only one full cluster at a time** on
this machine. Use the exact project and file flags below for every command.
Do not change membership when stopping one node.

### 1. Build and inspect the image

```powershell
docker build --pull -t ftb-node:local .
docker run --rm --entrypoint python ftb-node:local --version
docker run --rm --entrypoint python ftb-node:local -m pip --version
docker run --rm --entrypoint python ftb-node:local -m pip check
docker run --rm --entrypoint python ftb-node:local -m pip list --format=json
docker image inspect ftb-node:local --format '{{.Id}} {{.Os}} {{.Architecture}} {{json .Config.Cmd}} {{.Config.User}}'
docker run --rm --entrypoint python ftb-node:local -c "from pathlib import Path; import os,tempfile,sqlite3; assert (os.geteuid(),os.getegid()) == (10001,10001); root=Path('/app'); assert {p.name for p in root.iterdir()}=={'requirements.txt','constraints-linux.txt','src'}; assert all(p.suffix=='.py' for p in (root/'src').rglob('*') if p.is_file()); f=tempfile.TemporaryFile(dir='/data'); f.write(b'ok'); f.close(); print('Only required runtime files found; writable data directory; SQLite',sqlite3.sqlite_version)"
```

Expect Python 3.12, Linux/amd64, no broken requirements, the single-worker
command without reload, and user 10001:10001. Compare the installed package
list against Linux constraints, ignoring only recorded bootstrap packages.
The final command runs in a disposable container without mounting an
existing volume; it verifies application contents and /data writability.
The Dockerfile copies only requirements, Linux constraints and source;
`.dockerignore` excludes local/sensitive artifacts from the build context.
For release verification, use one fresh `docker build --pull --no-cache
-t ftb-node:local .` while all experiment projects are stopped.

### 2. Start one cluster

Three-node development deployment (normal operation; fault controls off):

```powershell
Remove-Item Env:FTB_ENABLE_FAULTS -ErrorAction SilentlyContinue
docker compose -p ftb-dev -f docker-compose.yml config
docker compose -p ftb-dev -f docker-compose.yml up --build -d
docker compose -p ftb-dev -f docker-compose.yml ps
docker compose -p ftb-dev -f docker-compose.yml logs --tail 50
```

Before switching to the five-node configuration, stop the development
deployment normally:

```powershell
docker compose -p ftb-dev -f docker-compose.yml down
```

Five-node demonstration deployment:

```powershell
docker compose -p ftb-five -f docker-compose.five.yml config
docker compose -p ftb-five -f docker-compose.five.yml up --build -d
docker compose -p ftb-five -f docker-compose.five.yml ps
docker compose -p ftb-five -f docker-compose.five.yml logs --tail 50
```

Run the following verification for the chosen running deployment before
switching clusters. The five-node file is complete by itself, not an override.

### 3. Verify real service configuration, health and storage

Set the matching project, file and size in the current PowerShell session:

```powershell
# Three-node deployment:
$project = 'ftb-dev'
$composeFile = 'docker-compose.yml'
$size = 3

# For the five-node deployment, use these values instead:
# $project = 'ftb-five'
# $composeFile = 'docker-compose.five.yml'
# $size = 5
```

Use a bounded health check so startup is not mistaken for failure:

```powershell
function Wait-FtbHealth {
    param([int]$Port)
    for ($attempt = 1; $attempt -le 30; $attempt++) {
        try {
            $r = Invoke-RestMethod "http://127.0.0.1:$Port/health" -TimeoutSec 3
            if ($r.status -eq 'ok') {
                Write-Host "Port $Port health OK"
                return
            }
        } catch {}
        if ($attempt -lt 30) { Start-Sleep -Seconds 1 }
    }
    throw "Health check failed on port $Port"
}
1..$size | ForEach-Object { Wait-FtbHealth (8000 + $_) }
```

Check each container's real NodeConfig and inspect its actual mount:

```powershell
$configProbe = "import sys; from pathlib import Path; import tempfile; from src.config import load_config; n=int(sys.argv[1]); i=int(sys.argv[2]); c=load_config(); expected={f'node{j}':f'http://node{j}:8000' for j in range(1,n+1)}; assert c.node_id == f'node{i}' and c.cluster_members == expected and c.cluster_size == n and c.quorum_size == n//2+1 and c.db_path == Path('/data/node.sqlite3'); assert (c.heartbeat_interval_ms,c.election_timeout_min_ms,c.election_timeout_max_ms,c.rpc_timeout_ms)==(150,750,1500,300); f=tempfile.TemporaryFile(dir=c.db_path.parent); f.write(b'ok'); f.flush(); f.seek(0); assert f.read()==b'ok'; f.close(); print(c.model_dump_json(), 'quorum=', c.quorum_size, 'volume writable')"
$volumeNames = @()
1..$size | ForEach-Object {
    $i = $_
    docker compose -p $project -f $composeFile exec -T "node$i" python -c $configProbe $size $i
    if ($LASTEXITCODE -ne 0) { throw "NodeConfig failed for node$i" }
    $id = docker compose -p $project -f $composeFile ps -q "node$i"
    if ($LASTEXITCODE -ne 0 -or -not $id) { throw "Missing node$i container" }
    $mounts = docker inspect $id --format '{{json .Mounts}}' | ConvertFrom-Json
    if ($LASTEXITCODE -ne 0) { throw "Inspect failed for node$i" }
    $mount = @($mounts | Where-Object { $_.Destination -eq '/data' })
    if ($mount.Count -ne 1 -or $mount[0].Type -ne 'volume' -or -not $mount[0].RW -or $mount[0].Name -ne "${project}_node$i-data") {
        throw "Invalid /data mount for node$i"
    }
    $volumeNames += $mount[0].Name
    $mount[0] | Format-List Name, Source, Destination, RW
}
if (@($volumeNames | Select-Object -Unique).Count -ne $size) {
    throw "Volumes are not independent"
}
```

Check internal HTTP connectivity from every node to every other node:

```powershell
$peerProbe = "import urllib.request,json,sys; from src.config import load_config; c=load_config(); peers=c.peers; responses={p:json.load(urllib.request.urlopen(u+'/health',timeout=5)) for p,u in peers.items()}; assert all(v=={'status':'ok'} for v in responses.values()); print(c.node_id,responses)"
1..$size | ForEach-Object {
    docker compose -p $project -f $composeFile exec -T "node$_" python -c $peerProbe
    if ($LASTEXITCODE -ne 0) { throw "Internal HTTP check failed for node$_" }
}
```

The mount names must be distinct within each cluster and start with the
correct project name. The same logical volume keys in the other Compose file
resolve to separate project-scoped volumes.

### 4. Verify isolated stop, restart and recreation

Run only on a disposable development/demo deployment that you own. Use a fresh
marker identifier for each run, not a real database or booking record.

```powershell
$probe = [guid]::NewGuid().ToString('N')
$writeProbe = "import sys,os; from pathlib import Path; p=Path(os.environ['DB_PATH']).parent/('.ftb019-volume-probe-'+sys.argv[1]); p.touch(exist_ok=False); p.write_text(sys.argv[1]); print(p)"
$absentProbe = "import sys,os; from pathlib import Path; assert not (Path(os.environ['DB_PATH']).parent/('.ftb019-volume-probe-'+sys.argv[1])).exists(); print('marker absent')"
$readProbe = "import sys,os; from pathlib import Path; p=Path(os.environ['DB_PATH']).parent/('.ftb019-volume-probe-'+sys.argv[1]); assert p.read_text()==sys.argv[1]; print('marker retained')"

docker compose -p $project -f $composeFile exec -T node2 python -c $writeProbe $probe
if ($LASTEXITCODE -ne 0) { throw "Marker creation failed" }
1..$size | Where-Object { $_ -ne 2 } | ForEach-Object {
    docker compose -p $project -f $composeFile exec -T "node$_" python -c $absentProbe $probe
    if ($LASTEXITCODE -ne 0) { throw "Volume isolation failed for node$_" }
}

$stoppedId = docker compose -p $project -f $composeFile ps -q node2
if ($LASTEXITCODE -ne 0 -or -not $stoppedId) { throw "Missing node2 container" }
docker compose -p $project -f $composeFile stop node2
if ($LASTEXITCODE -ne 0) { throw "Stop failed" }
$running = docker inspect $stoppedId --format '{{.State.Running}}'
if ($LASTEXITCODE -ne 0 -or $running -ne 'false') { throw "Node2 is not stopped" }
docker compose -p $project -f $composeFile ps -a
1..$size | Where-Object { $_ -ne 2 } | ForEach-Object {
    Wait-FtbHealth (8000 + $_)
}
$node2Responds = $false
try {
    Invoke-WebRequest -Uri 'http://127.0.0.1:8002/health' -UseBasicParsing -TimeoutSec 3 -ErrorAction Stop | Out-Null
    $node2Responds = $true
} catch { Write-Host "Stopped node2 health unavailable" }
if ($node2Responds) { throw "Stopped node2 still responds" }
# Membership must not change when node2 is stopped.
1..$size | Where-Object { $_ -ne 2 } | ForEach-Object {
    docker compose -p $project -f $composeFile exec -T "node$_" python -c $configProbe $size $_
    if ($LASTEXITCODE -ne 0) { throw "Membership check failed" }
}

docker compose -p $project -f $composeFile start node2
if ($LASTEXITCODE -ne 0) { throw "Start failed" }
Wait-FtbHealth 8002
docker compose -p $project -f $composeFile exec -T node2 python -c $readProbe $probe
if ($LASTEXITCODE -ne 0) { throw "Restart persistence failed" }

$oldNode2 = docker compose -p $project -f $composeFile ps -q node2
docker compose -p $project -f $composeFile up -d --no-deps --force-recreate --no-build node2
if ($LASTEXITCODE -ne 0) { throw "Recreation failed" }
Wait-FtbHealth 8002
$newNode2 = docker compose -p $project -f $composeFile ps -q node2
if (-not $oldNode2 -or -not $newNode2 -or $oldNode2 -eq $newNode2) {
    throw "Node2 container was not replaced"
}
docker compose -p $project -f $composeFile exec -T node2 python -c $readProbe $probe
if ($LASTEXITCODE -ne 0) { throw "Recreation persistence failed" }
1..$size | Where-Object { $_ -ne 2 } | ForEach-Object {
    docker compose -p $project -f $composeFile exec -T "node$_" python -c $absentProbe $probe
    if ($LASTEXITCODE -ne 0) { throw "Volume isolation failed after recreation" }
    Wait-FtbHealth (8000 + $_)
}
```

Record actual output, including the container recreation and retained marker.
Only after recording evidence, remove the marker from node2:

```powershell
$removeProbe = "import sys,os; from pathlib import Path; p=Path(os.environ['DB_PATH']).parent/('.ftb019-volume-probe-'+sys.argv[1]); assert p.read_text()==sys.argv[1]; p.unlink(); print('marker removed')"
docker compose -p $project -f $composeFile exec -T node2 python -c $removeProbe $probe
if ($LASTEXITCODE -ne 0) { throw "Marker cleanup failed" }
```

Keep the probe identifier if a check fails so only that disposable marker can
be recovered/removed. These commands demonstrate volume persistence and
independent process control, not replay of committed bookings or Raft failover.

### 5. Logs, normal shutdown and repeat runs

```powershell
docker compose -p $project -f $composeFile logs --tail 50
docker compose -p $project -f $composeFile down
```

Normal `down` retains named volumes. Do not use `down -v`, delete database
files, or prune volumes to switch configurations. New named volumes inherit
the image's writable `/data` directory for the non-root runtime user.
If an existing volume has incompatible ownership, inspect and coordinate a
scoped migration; do not silently change or remove its contents.

Repeat the checks for the other deployment using its own flags. To reproduce a
run, use the same project and file names; its volumes remain independent of
the other project. After both deployments are stopped, run the existing host
Python regression:

```powershell
python -m pytest -q
python -m pip check
```

### 6. Verify live Raft election, replicated NOOP and recovery

Use fresh, dedicated Compose project names (for example `ftb-live3` and
`ftb-live5`) rather than reusing an unknown database. Run only one cluster
at a time. The following commands are for a disposable three-node run:

```powershell
$project = 'ftb-live3'
$composeFile = 'docker-compose.yml'
$size = 3
docker compose -p $project -f $composeFile up --build -d
docker compose -p $project -f $composeFile ps
1..$size | ForEach-Object {
    Invoke-RestMethod "http://127.0.0.1:$(8000 + $_)/cluster/status" -TimeoutSec 3
}
```

Poll with a bounded deadline (e.g. 30 seconds), then observe stability across
multiple heartbeat/election windows: exactly one observed leader, matching
term and leader hint, and equal committed/applied/log indices greater than zero.
Lamport clocks must be positive and may differ between nodes. Record the
actual elected leader and indices; do not assume node1 or term 1.

Read the durable committed log and business digest without changing the DB
(repeat for each running service):

```powershell
$probe = "import sqlite3,os; from src.replication.storage import SQLiteStore; from src.replication.recovery import state_digest; db=sqlite3.connect('file:'+os.environ['DB_PATH']+'?mode=ro',uri=True); db.execute('BEGIN'); s=SQLiteStore(db).load(); print(s); print(db.execute('SELECT log_index,term,command_json FROM raft_log WHERE log_index <= ? ORDER BY log_index',(s.commit_index,)).fetchall()); print('digest',state_digest(db)); db.rollback(); db.close()"
1..$size | ForEach-Object {
    docker compose -p $project -f $composeFile exec -T "node$_" python -c $probe
    if ($LASTEXITCODE -ne 0) { throw "Durable inspection failed" }
}
```

Compare the actual committed prefixes, verify a current-term NOOP and matching
applied indices/digests. Stop only the observed leader in this dedicated
cluster, record elapsed time until the surviving majority converges in a
higher term with another committed NOOP, then start the same service on its
existing volume. Poll again and compare prefixes against the original.
For example, if the observed leader is node2:

```powershell
docker compose -p $project -f $composeFile stop node2
docker compose -p $project -f $composeFile ps -a
# Record replacement status and durable log proof before restarting.
docker compose -p $project -f $composeFile start node2
# Record all-node status, durable prefix and same-index digest again.
docker compose -p $project -f $composeFile logs --tail 50
docker compose -p $project -f $composeFile down
```

Repeat stable election and durable NOOP convergence for a fresh five-node
project with `docker-compose.five.yml`, quorum 3, and all five independent
volumes. Stop it normally; never delete volumes to make a test pass.
The automated real TCP tests can also run without Docker:

```powershell
python -m pytest tests/integration/test_live_node.py -v -s
```

These tests and deployment checks demonstrate the live control plane,
NOOP replication and durable catch-up. They do not establish concurrent
booking correctness, partition safety under client writes or workload
performance. Those require the later client submission and fault tests.

## Internal leader proposal submission (FTB-022)

The live runtime now exposes the **internal** asynchronous boundary
`await runtime.submit(command, timeout=3.0)`. It accepts validated BOOK,
READ_SEATS and READ_REQUEST commands only on the active leader. This is not
a public HTTP API: the production routes and Compose configuration are
unchanged.

- One existing persistent Lamport clock and PendingQueue admit commands under
  the shared Raft protocol lock. The existing 5 ms batching window, maximum
  cohort of 32 and capacity of 256 are retained. Client-supplied ordering
  keys cannot select the order.
- The proposal worker appends a contiguous current-term batch at the
  durable tail, without writing business rows or advancing commitment.
  The ordinary Raft heartbeat/AppendEntries path remains the only
  replication and majority-commit mechanism. Only the exact AppliedResult
  from verified durable state-machine application completes a submission.
- Pending and appended waiters are bounded; outstanding unapplied log
  slots (including any inherited suffix and leader NOOP) also consume
  the admission budget. A timeout/cancel after append never truncates
  that log. An isolated old leader cannot confirm a new write or an
  authoritative read without the original fixed majority.
- NotLeaderError and QueueFullError are pre-admission rejections.
  ProposalOutcomeUnknown means the result cannot be determined (including
  timeout, leadership loss or shutdown); it does not mean the operation
  was aborted. Actual caller cancellation propagates. A BOOK retry must
  keep its original request ID and payload; READ invocations use fresh IDs.
  Automatic retry and HTTP result/error mapping belong to later tickets.
- Results are matched by generation, log index, term and invocation ID.
  BOOK replay keeps the original applied index; committed reads reflect
  their own log position. No local/cached-read shortcut exists. The RPC
  clock exhaustion limit is enforced at admission, append and notification,
  without resetting the durable clock.

Run the focused and real-process validation from the project environment:

```powershell
python -m pytest tests/unit/test_proposal.py -v
python -m pytest tests/integration/test_live_proposals.py -v -s
python -m pytest tests/integration/test_live_node.py -v -s
python -m pytest -q
python -m pip check
```

The business-command integration test creates a **test-only loopback**
submission wrapper in child Uvicorn processes with isolated temporary
databases, actual network RPC and fixed 3/5-member membership. It tests
concurrent booking/replay, committed reads, leader replacement, restart,
majority/minority and retry, then compares committed prefixes and state
digests at matching application boundaries. Do not deploy the test harness.
Run the existing three- and five-node production Docker smoke separately;
it verifies startup, election, failover and persistent volumes, not public
business endpoints (added in FTB-023 below). These are intermediate backend
integration checks, not the final fault-injection/performance evaluation.


## Public booking and committed read API (FTB-023)

Run the existing three- or five-node deployment; use /cluster/status only
to locate the currently observed leader. The public routes are available
under /api/v1 and documented at /docs. A local leader hint is advisory;
admission and majority commitment are decided by Raft, not by the HTTP
adapter.

| Request | Result |
| --- | --- |
| GET /api/v1/events | Immutable seed catalog (available runtime; no quorum assertion) |
| POST /api/v1/bookings | 201 new confirmation, 200 confirmed replay, 409 conflict or ID reuse, 404 committed missing event/seat |
| GET /api/v1/events/{event_id}/seats | 200 committed availability or 404 committed absent event |
| GET /api/v1/requests/{request_id} | 200 existing stored outcome (including negative results), 404 absent at committed read index |

Example (choose the observed leader port, not a fixed node):

```powershell
$leader = "http://127.0.0.1:8001" # replace with the observed leader
$body = @{
    request_id = "demo-request-1"
    client_id = "demo-client"
    event_id = "event-1"
    seat_id = "A01"
} | ConvertTo-Json
Invoke-RestMethod "$leader/api/v1/events"
Invoke-WebRequest -UseBasicParsing "$leader/api/v1/bookings" -Method Post -ContentType "application/json" -Body $body
Invoke-WebRequest -UseBasicParsing "$leader/api/v1/bookings" -Method Post -ContentType "application/json" -Body $body
Invoke-RestMethod "$leader/api/v1/events/event-1/seats"
Invoke-RestMethod "$leader/api/v1/requests/demo-request-1"
```

Use a fresh deployment or unused request/seat for the first confirmation.
BOOK accepts exactly the four nonblank UTF-8 string fields above. Preserve
the exact request ID and payload across retries; changed payload with the
same ID gives ID_REUSE and does not replace the original result. IDs are
not trimmed or normalized; percent-encode IDs in URL paths. Invalid JSON,
duplicate keys, invalid identifiers and extra fields return 422
INVALID_REQUEST without admission. All intentional responses are JSON and
Cache-Control: no-store.

BOOK responses include the applied index of this attempt, original applied
index and replayed flag. Both authoritative GETs append fresh READ commands
with server-generated UUID invocation IDs. They return the captured
state-machine result at that read's applied index; no local database read
or cache fallback. A negative stored booking outcome is HTTP 200 on lookup.
An absent lookup has original_applied_index=null and does not prove that a
previous timed-out request will never commit.

| Status/code | Meaning |
| --- | --- |
| 503 NOT_LEADER | Local admission rejected; configured leader_id or null, no redirect |
| 503 QUEUE_FULL | Capacity rejection |
| 503 NODE_UNAVAILABLE | Runtime unavailable |
| 504 OUTCOME_UNKNOWN | Submission deadline or uncertain retirement; may have committed |
| 500 INTERNAL_ERROR | Unexpected failure; mutable attempt may have committed |

Retryable errors are not definitive booking failures. A timeout or lost
connection is also uncertain. The adapter calls submit once with the
existing 3-second deadline; no server retry, redirect or forward.
The immutable catalog is not proof of a majority. New-client validation
rejects all whitespace-only identifiers; historical valid whitespace BOOK
entries remain interpretable for recovery and replication. Raw native
Command, OrderingKey and LogEntry validation prevents unknown injected
attributes being hidden by serialization before durable writes.
Existing storage format and booking fingerprint are unchanged.

Verification:

```powershell
python -m pytest tests/unit/test_validation_hardening.py tests/unit/test_public.py -v
python -m pytest tests/integration/test_live_public.py -v -s
python -m pytest -q
python -m pip check
```

The new integration suite runs production HTTP endpoints on independent
loopback processes and checks committed log entries and same-index durable
state through concurrent requests, failover, restart and majority loss/heal.
Run actual three- and five-node Docker business checks separately before and
after merge; the previous control-plane smoke alone is not sufficient.
Keep volumes, use distinct project names, and shut down via Compose down
without -v. These are correctness checks, not the final workload evaluation.


## Durable node identity and exact SQLite schema (FTB-024)

New runtime databases are schema version 2. Each has a single local
`node_identity` row containing the configured node ID and the exact logical
member set (three or five IDs, sorted and stored as compact canonical JSON).
Each member must have its own database. Neither peer URLs nor the persisted
Raft vote establish ownership: a vote for another member is normal. Changing
valid endpoint addresses without changing IDs does not change the binding.

Startup rejects wrong-node, wrong-membership, unknown-version, malformed and
structurally incompatible databases before replay, election or RPC work. It
checks the exact canonical table inventory and DDL, column metadata, foreign
keys and index signatures, as well as integrity and existing recovery
invariants. Equivalent hand-written schema definitions can be rejected;
extra tables, explicit indexes, views and triggers are not supported. Do not
manually modify the schema or identity. A valid identity alone does not
guarantee valid history. The shared recovery audit also validates the seed,
metadata, clock, committed history and business state before replay.

Identity is **local metadata**, not a replicated log entry, and is excluded
from the business digest. Existing booking outcomes, log ordering, quorum,
clock rules and HTTP contracts remain unchanged. The unbound low-level
`initialize(db)` adapter remains available for canonical v1 fixtures/offline
inspection; it is not a production node startup path.

### Explicit offline adoption of retained v1 databases

Fresh volumes need no upgrade. The runtime intentionally refuses even an
apparently empty legacy database. There is no automatic adoption, reassignment
or force flag. An operator must establish original node and membership from
trusted deployment records, not from a filename, term or vote. If provenance
cannot be established, quarantine the database and escalate rather than adopt.

Before building or starting the new version on retained data:

1. Quiesce the **entire affected cluster**; stop all processes, including
   local Uvicorn processes and any maintenance tasks using these files.
   Record the original project, compose file, node-to-volume mapping,
   logical membership, and last verified durable state. Keep the same IDs.
2. With exclusive offline ownership, take a verified backup of each database.
   The SQLite backup API captures a consistent snapshot, including committed
   data in the WAL. Alternatively retain a complete consistent stopped
   volume backup including relevant sidecars. Never copy only a live main
   file. Keep untouched backups separately; verify integrity and original
   table rows.
3. For each known v1 database use the explicit adoption command. It validates
   the old schema and full recovery state, checks the vote and operational
   clock, and atomically creates the identity and updates the version.
   It does not replay or mutate log, vote, clock, bookings, results or
   application watermarks. Matching v2 invocation is a validated no-op.
   An error or SQLite lock conflict fails without partial migration.
4. Compare all eight original table contents before and after: the only
   allowed change is schema_version 1 to 2. Verify the new identity of every
   member. Start all members on the new version only after every adoption
   has succeeded. Check stable leadership, replicated committed prefix,
   applied indices, same-index business digest and an existing booking
   replay. Normal startup replays any committed unapplied tail.

For local Windows deployment, with the entire cluster stopped and the
original mapping verified, use the same environment variables as the local
startup section. Example for the original node1 of a three-member cluster:

```powershell
$env:NODE_ID = 'node1'
$env:CLUSTER_MEMBERS = '{"node1":"http://127.0.0.1:8001","node2":"http://127.0.0.1:8002","node3":"http://127.0.0.1:8003"}'
$env:DB_PATH = Join-Path $env:LOCALAPPDATA 'FTB/local/node1.sqlite3'
$backup = @'
import os, sqlite3
from pathlib import Path
from contextlib import closing
p = Path(os.environ['DB_PATH']).resolve()
b = p.with_name(p.name + '.pre-v2-backup')
if b.exists():
    raise RuntimeError('Backup already exists; preserve it')
with closing(sqlite3.connect(p.as_uri() + '?mode=ro', uri=True)) as src:
    with closing(sqlite3.connect(b)) as dst:
        src.backup(dst)
        assert dst.execute('PRAGMA integrity_check').fetchall() == [('ok',)]
        print('Verified backup:', b)
'@
python -c $backup
if ($LASTEXITCODE -ne 0) { throw 'Backup failed; stop upgrade' }
python -m src.replication.migrate_identity --confirm-node node1 --acknowledge-legacy-ownership
if ($LASTEXITCODE -ne 0) { throw 'Adoption failed; stop upgrade' }
```

Repeat with each member's actual original environment. The acknowledgement
is the operator's assertion of verified provenance, not an automated proof.
Preserve the backup files separately before starting the new cluster.

For Compose, choose the actual existing project and matching file (not a
fresh or unrelated test project). Example for a three-node deployment:

```powershell
$project = 'ftb-dev'
$composeFile = 'docker-compose.yml'
docker compose -p $project -f $composeFile stop
if ($LASTEXITCODE -ne 0) { throw 'Stop failed' }
docker compose -p $project -f $composeFile ps -a
# Verify all services stopped and correct named volumes/membership.
docker compose -p $project -f $composeFile build
if ($LASTEXITCODE -ne 0) { throw 'Build failed' }
# Reuse the backup Python code from above; DB_PATH is supplied by Compose.
# These backups are in the stopped volumes. Preserve independent copies securely.
foreach ($node in @('node1','node2','node3')) {
    docker compose -p $project -f $composeFile run --rm --no-deps -T $node python -c $backup
    if ($LASTEXITCODE -ne 0) { throw "Backup failed for $node" }
}
# Verify and retain separate backup copies and confirm original ownership.
foreach ($node in @('node1','node2','node3')) {
    docker compose -p $project -f $composeFile run --rm --no-deps -T $node python -m src.replication.migrate_identity --confirm-node $node --acknowledge-legacy-ownership
    if ($LASTEXITCODE -ne 0) { throw "Adoption failed for $node" }
}
# Only after verifying every member's original rows and binding:
docker compose -p $project -f $composeFile up -d --no-build
```

For five nodes use the original five-node project, five-node file and all
five original members. Do not switch an existing three-member volume to a
five-member configuration. If any check fails, keep the cluster stopped,
preserve evidence and coordinate the recovery decision with the team.
Rollback of a version upgrade requires a coordinated stopped-cluster
procedure from verified backups before accepting new writes. Never restore
one stale backup into a running cluster as a repair or replace a failed
member's database with another member's file. Do not use `down -v`, delete
databases, prune volumes or mix v1 and v2 runtime versions during upgrade.

### Verification and limits

```powershell
python -m pytest tests/unit/test_identity_schema.py -q
python -m pytest tests/integration/test_live_identity.py -v -s
python -m pytest -q
python -m pip check
```

The real TCP tests exercise identity admission failure, stopped-volume
continuity, explicit legacy adoption, replay and catch-up. On Docker,
separately check fresh three- and five-node projects, distinct named volumes,
canonical identities, same-index durable evidence, business requests,
leader replacement, minority safety and correct-owner restarts. Use an
isolated one-shot process (no listener, no published ports) on a stopped
disposable volume for wrong-owner and wrong-membership probes. Compare
logical snapshots, including journal mode, before/after rejection. Verify
legacy adoption and retained backups on a dedicated synthetic legacy project.
The external FTB-024 runtime verifier automates these checks if available.
Retain logs, elapsed observer times and named volumes for review. Startup
now performs a full read-only preflight before configuring journal mode and
recovery revalidates before replay; this adds validation work proportional
to retained history. Measure observed startup/convergence; no fixed
performance claim is made.

This trusted teaching cluster assumes exclusive database ownership and
crash-recovery faults, not Byzantine behavior. The binding is not
cryptographic authentication, dynamic membership, or a backup/restore
service. Separate clusters with identical logical IDs, same-ID clones and
concurrent same-ID processes cannot be distinguished by this binding.
SQLite may perform incidental WAL/SHM housekeeping on open/close; rejection
guarantees no intentional logical mutation, not byte-for-byte file equality.

## Fault-tolerant command-line client (FTB-025)

The external Python client uses the existing public API and needs no server
configuration or local database. Run it from the repository root in the
existing Python 3.12 virtual environment. Start a fresh three-node Docker
Compose project using the deployment instructions above (or an existing
compatible cluster with unused IDs and seats).

```powershell
$env:FTB_CLIENT_NODES = '{"node1":"http://127.0.0.1:8001","node2":"http://127.0.0.1:8002","node3":"http://127.0.0.1:8003"}'
python -m client --help
python -m client events
python -m client seats --event-id event-1
python -m client --start-node node2 book --client-id client-a --event-id event-1 --seat-id A01 --request-id demo-ftb025-1
python -m client book --client-id client-a --event-id event-1 --seat-id A01 --request-id demo-ftb025-1
python -m client lookup --request-id demo-ftb025-1
python -m client seats --event-id event-1
```

For the five-node deployment use the complete five-node external map:

```powershell
$env:FTB_CLIENT_NODES = '{"node1":"http://127.0.0.1:8001","node2":"http://127.0.0.1:8002","node3":"http://127.0.0.1:8003","node4":"http://127.0.0.1:8004","node5":"http://127.0.0.1:8005"}'
```

The map must contain exactly three or five distinct IDs and root HTTP(S)
origins, with no credentials, query, fragment or additional path. Default
ports, hostname case, IPv6 spelling and trailing root slash are normalized.
Different DNS aliases are not resolved during validation. The CLI does not
use Docker-internal service names, server NODE_ID, DB_PATH or CLUSTER_MEMBERS.

### Discovery, deadlines and results

Each logical operation starts at the optional configured start node, otherwise
the first map entry. A validated NOT_LEADER hint to an untried configured ID
takes priority; otherwise rotate cyclically over untried nodes. After a round,
rotate again. There is no shared leader cache, redirect following, proxy
environment use, implicit transport retry, or quorum inference from /health.
Each attempt has an outer timeout of at most three seconds and the remaining
budget. The default and maximum total budget is ten seconds; specify a shorter
positive budget before the subcommand (e.g. `--budget 5`). A positive
exponential backoff of 100, 200, 400 and then 500 ms is clipped to the
remaining budget. These are monotonic deadlines, not a hard real-time SLA.

Only validated wire responses can be definitive. Transport failures, malformed
or mismatched responses, 503/504 and 500 can trigger retries. BOOK exhaustion
is OUTCOME_UNKNOWN; reads/catalog exhaustion is UNAVAILABLE, with no stale
data. A valid 422 is terminal, but cannot erase prior uncertain BOOK attempts.
The underlying server may still commit a BOOK after a client's timeout or
interrupt. No local response or leader hint establishes commitment.

| Exit code | Meaning |
| --- | --- |
| 0 | Confirmed BOOK, successful catalog/seat read, or existing lookup (including stored negative BOOK outcome) |
| 1 | Definitive business non-success, e.g. conflict, ID reuse, missing event/seat or absent lookup |
| 2 | Invalid arguments, configuration or explicit validated input rejection |
| 3 | BOOK outcome unknown, or read/catalog unavailable |
| 4 | Unexpected local client/logging failure |
| 130 | Interrupted; no further retry in that invocation |

With a fresh seat and ID the first confirmation is HTTP 201. The same four
strings (request_id, client_id, event_id, seat_id) can be explicitly repeated
and return HTTP 200 for a confirmed replay. A negative BOOK result can also
be replayed. Never replace the ID or alter any payload field to retry an
uncertain booking. ID_REUSE means the existing ID belongs to a different
payload; it is not proof that no booking exists. A lookup returning
REQUEST_NOT_FOUND shows absence at one committed read index, not proof a
pending BOOK cannot later commit. Immutable catalog reads are not quorum
evidence. The client does not guarantee one log entry per request: server
deduplication guarantees one business effect for the same request identity.

### Concurrent clients and observations

Use fresh IDs and an unused seat A02. Run these in two independent terminals
at the same time with the same external map:

```powershell
# Terminal 1
python -u -m client book --client-id contender-a --event-id event-1 --seat-id A02 --request-id race-a-unique | Tee-Object -FilePath "$env:TEMP/ftb025-a.jsonl"
$LASTEXITCODE
# Terminal 2
python -u -m client book --client-id contender-b --event-id event-1 --seat-id A02 --request-id race-b-unique | Tee-Object -FilePath "$env:TEMP/ftb025-b.jsonl"
$LASTEXITCODE
```

Under stable majority, one distinct contender confirms and the other gets a
committed SEAT_ALREADY_BOOKED. If uncertain, keep the original ID and exact
payload and repeat after quorum recovers. With no `--request-id`, the CLI
generates one UUID4 before sending. Preserve the flushed operation_start line
to recover all four fields for an explicit replay after a timeout or Ctrl-C.
Keep logs in separate files outside Git.

JSONL stdout contains operation_start, numbered attempt and operation_result
records, correlated by operation_id. It records actual contacted IDs, HTTP
status, validated outcomes/metadata, ignored or accepted hints, UTC timestamps
and monotonic elapsed milliseconds, plus the final validated response and exact
BOOK payload. Error categories are not manufactured server responses. A
cancelled operation produces a cancellation observation when possible.
UTC is for display/correlation; compare monotonic elapsed time for latency.
Server-assigned Lamport timestamps and log terms are not fabricated by clients.

The reusable async library can run independent operations concurrently in
one owned HTTP context:

```python
import asyncio
import os
from client import BookingClient, parse_nodes

async def main():
    async with BookingClient(parse_nodes(os.environ["FTB_CLIENT_NODES"])) as client:
        catalog, seats = await asyncio.gather(client.events(), client.seats("event-1"))
        print(catalog.category, seats.category)

asyncio.run(main())
```

Use a fast synchronous observer callback if needed. Callback data is a
detached snapshot; logging failure propagates instead of starting another
operation. Importing the package has no network effect. The library is
independent of server storage, timing, consensus and ordering mechanisms.

### Verification and boundaries

```powershell
python -m compileall -q src client tests
python -m pytest tests/unit/test_client_retry.py tests/unit/test_client_cli.py -q
python -m pytest tests/integration/test_live_client.py -v -s
python -m pytest -q
python -m pip check
```

Live TCP tests use separate real server processes and files, including actual
CLI subprocesses, fault-controlled leader stop/restart, an obscured real
committed reply, majority/minority behavior and same-index durable evidence.
The test transport seam simulates loss of a real response, not a fault-control
API. Run separate three- and five-node Docker verification with the actual CLI
and isolated volumes; retain the output, elapsed observer measurements and
named volumes, and stop only the verification projects with compose down
(without -v). Process stops simulate crash/unavailability, not network
partition controls. Fault-injection controls, workload benchmarking and
final evaluation remain separate tasks.

## FTB-026: local lab peer faults and live partition verification

The default app is unchanged: `FTB_ENABLE_FAULTS` unset or `0` means
the fault admin router is absent. Set it to `1` only on a trusted isolated
lab network (no authentication is provided by the fault controls). Other
values fail configuration. The Compose host ports remain loopback only.
Use separate test project names and named data volumes; never use a real
or teammate's existing data volume for destructive experiments.

The optional node-local control plane at `/admin/v1/faults` provides
GET status, PUT full replacement and DELETE clear. GET/PUT/DELETE return
the node ID, fixed member list, canonical policy, revision and bounded
per-peer/action counters. Configuration is volatile, not replicated or
stored in SQLite. Restart clears only that node's fault policy. Clear
does not reset diagnostic counters. Strict JSON validation rejects
duplicate keys and invalid rules without mutation.

From the repository root (PowerShell, five-node example):

```powershell
$env:FTB_ENABLE_FAULTS = "1"
$env:FTB_CLIENT_NODES = '{"node1":"http://127.0.0.1:8001","node2":"http://127.0.0.1:8002","node3":"http://127.0.0.1:8003","node4":"http://127.0.0.1:8004","node5":"http://127.0.0.1:8005"}'
docker compose -p ftb026-demo -f docker-compose.five.yml up -d --build
python -m scripts.faults status
```

Example directed rule file `request-delay.json` (store outside the repo
if it is a temporary evidence input):

```json
{"partition_groups": null, "rules": [{"peer_id":"node2","phase":"request","action":"delay","delay_ms":50}]}
```

```powershell
python -m scripts.faults set --node node1 --rule-file request-delay.json
python -m scripts.faults clear --node node1
# Example only: choose groups based on actual leader identification so
# the old leader is in the minority, with every node still running.
python -m scripts.faults partition --groups node1,node2,node3 node4,node5
python -m scripts.faults status
# Observe direct minority requests and majority progress before healing.
python -m scripts.faults heal
python -m scripts.faults status
docker compose -p ftb026-demo -f docker-compose.five.yml down
Remove-Item Env:FTB_ENABLE_FAULTS
```

For three nodes use docker-compose.yml and a complete map of node1–3;
groups must be 2/1 for the majority demonstration. Partition activation
is sequential; only the complete readback is the experiment barrier.
The partition command will not silently overwrite unrelated rules.
If installation or heal is partial, the operator reports failure and
unverified nodes; manually clear/restart missing nodes and retry heal
before making cluster-wide claims. Only one operator should change
policies at a time. Never put credentials into the endpoint map.

Request and response rules affect the caller's vote and append traffic
(including heartbeat/replication). Delay must be an integer 1–5000 ms;
drop has no delay. Both injected waits share the existing RPC timeout,
with no lock held across a delay. A partition blocks both call directions
and the inbound admission/reply gates. A valid request admitted before
the barrier can finish durable work; its reply may be lost. Changing
policy invalidates in-flight attempts, including delayed work that
resumes after heal. Clearing a cut does not undo committed work or
fabricate successful acknowledgements. This is an application-level peer
network partition over actual TCP; physical network interfaces are not
disconnected. A static event catalogue response in minority is not an
authoritative read; use direct minority endpoint probes, not full-map
CLI retry, for CP safety. A minority can report an old leader locally
without being able to commit new bookings.

Run repeatable verification (from repo root, no other clusters using
8001–8005):

```powershell
python -m pytest -q tests/unit/test_faults.py tests/unit/test_fault_transport.py tests/unit/test_fault_api.py tests/unit/test_fault_cli.py
python -m pytest -q -s tests/integration/test_live_faults.py
python -u -m scripts.verify_live_faults --mode both
```

`--mode three`, `five`, or `both` start isolated unique Docker projects
in sequence, check default-off separately, compare actual durable
committed prefixes and same-index business state after cut/heal/restart,
and stop only their owned clusters. Named volumes are retained. Save
stdout/stderr (outside Git) and inspect the actual failure/exit status;
do not infer completion from a partial log. Timings are observation
intervals including HTTP/polling/CLI scheduling, not pure detection times
or an SLA. The real TCP tests and Docker verifier require actual
available local ports, and Docker tests require a running Linux engine.

## FTB-027: live application wall-clock skew and causal ordering

The clock lab is disabled by default. With the existing trusted local
`FTB_ENABLE_FAULTS=1` option, each running node owns a **volatile** application
wall clock and bounded observation buffer. This does not adjust the host or
container clock, change Raft/transport/client timers, change a database
schema, alter the peer fault policy, or insert any new logical ticks.
Restarting the same node resets the lab controls, while the real persistent
Lamport counter and committed state recover normally.

The local endpoints are `GET/PUT/DELETE /admin/v1/clock` and
`GET /admin/v1/clock/trace`. PUT takes exactly
`{"offset_ms":10000,"capture_enabled":true}`, replacing the offset (strict
integer −60000 through 60000) and capture flag. All replies are no-store.
A new off→on capture increments the generation and clears previous records;
turning capture off freezes them, and DELETE restores zero offset and
disables capture without erasing the last window. Trace storage retains up
to 1,024 observations per node; eviction and diagnostic error counters are
reported explicitly. Never interpret incomplete or evicted observations as
proof of causal correctness.

For an example three-node trusted local lab with a complete endpoint map:

```powershell
$env:FTB_ENABLE_FAULTS = "1"
$env:FTB_CLIENT_NODES = '{"node1":"http://127.0.0.1:8001","node2":"http://127.0.0.1:8002","node3":"http://127.0.0.1:8003"}'
docker compose -p ftb027-demo -f docker-compose.yml up -d --build
python -m scripts.clock_skew status --node node2
python -m scripts.clock_skew set --node node2 --offset-ms 10000 --capture
python -m scripts.clock_skew set --node node2 --offset-ms 10000
python -m scripts.clock_skew trace --node node2
python -m scripts.clock_skew set --node node2 --offset-ms -10000 --capture
python -m scripts.clock_skew clear --node node2
docker compose -p ftb027-demo -f docker-compose.yml down
Remove-Item Env:FTB_ENABLE_FAULTS
Remove-Item Env:FTB_CLIENT_NODES
```

Use the existing five-node Compose file and full node1–5 map for a five-node
lab. Clear every experimentally modified node, confirm zero offset/capture
off, and report any unreachable or unclear readback before interpreting
results. These are unauthenticated lab-only routes, not production admin
endpoints. Do not expose them beyond a trusted local environment.

The example is a control usage demonstration, **not** full causal evidence.
The verifier below opens short matched windows across all nodes, freezes
them, validates actual identities/generations, local recurrence and matched
send/receive edges plus correlated request/reply chains. A successful stamp
is a **send attempt**, not a delivery guarantee. A physical inversion means
the sender's sampled wall time exceeds the receiver's sampled wall time;
the matched Lamport causal edge must still increase. Unmatched attempts and
transition edges are reported separately. Business operations continue under
the same offsets after short trace capture, avoiding buffer overflow from
slow operations. The verifier checks actual committed indexes, command
ordering keys, concurrent conflicting bookings, same-ID replay, and equal
common-index durable state after reset and restart. Committed log index—not
wall time or global Lamport sorting—is the authoritative replicated order.
No wall-clock subtraction is used as network latency.

Run the authoritative verifiers from the repository root using the pinned
environment and isolated local clusters, with no port collisions:

```powershell
python -m pytest -q tests/unit/test_clock_controls.py tests/unit/test_clock_api.py tests/unit/test_ordering_trace.py tests/unit/test_clock_operator.py tests/unit/test_ordering_experiment.py
python -m pytest -q -s tests/integration/test_live_skew.py
python -u -m scripts.measure_ordering
python -u -m scripts.verify_live_skew --mode both
python -u -m scripts.verify_live_faults --mode both
python -m pytest -q
```

The skew Docker verifier uses unique owned projects, sequential 3/5-node
runs and checks default-off routes separately. Named volumes are retained
for evidence; do not delete volumes during verification. Save raw logs and
actual exit codes outside Git. No run is declared successful until its final
marker and exit code are available.

The isolated benchmark records real per-operation nanoseconds plus
microsecond summary (median, nearest-rank p95, min/max and count).
It uses disposable initialized SQLite databases, real persisted counters and
reopen checks; no production database or configuration is changed. Warm-up
is excluded. Wall sampling is only a comparison baseline, not an equivalent
ordering mechanism. Durable operation times include validation and SQLite
transaction costs. Queue cohorts compare real 0 ms and 5 ms windows with the
same admissions; all proposals are drained and futures disposed, and actual
drain-group sizes are recorded. Cohort collection includes scheduling and
is not end-to-end commit latency or a throughput guarantee. P95 for fewer
than 100 samples is explicitly exploratory. Repeat representative workloads
before drawing performance conclusions.

### FTB-028: Active-write leader crash and consistency verification

Run the independent history verifier and live TCP tests from the repository root:

```powershell
python -m pytest tests/unit/test_workload_verification.py -q
python -m pytest tests/integration/test_live_workload.py -v -s
```

For the isolated Docker experiment, start Docker and ensure the selected
localhost ports (8001–8003 or 8001–8005) are unused. Stage reviewed source first.
Run the following command with the same Python environment as the tests:

```powershell
python -u -m scripts.verify_live_workload --mode both --condition both --repeat 1
```

The default runs four independent scenarios: 3-node control, 3-node crash,
5-node control and 5-node crash. Select `--mode three|five|both`,
`--condition control|crash|both` and `--repeat 1..10` to vary the bounded
experiment. Preserve complete stdout/stderr including failed trial records.
Each sample uses a fresh unique Compose project, with fault controls disabled;
only the owned project is stopped and its named volumes are retained.

Ten independent real HTTP clients submit four primary bookings each, with a
pre-workload marker, a fresh probe, a contested seat, and same-ID replays.
The crash run verifies the observed current leader, actual body-send overlap,
a Compose SIGKILL (exit 137, not OOM), and a closed target port. It requires
fresh confirmation while that leader is down, then restarts the exact
container and volume and verifies a common durable watermark. The control
uses the same plan without a kill. Read-only SQLite snapshots and actual
client responses are checked against an independent replay of the committed
history, including exact request results, ownership, and authoritative reads.
Only an overlap miss can trigger a fresh trial (maximum three per sample);
safety failures abort. Never use graceful stop as crash evidence.

JSON logs contain candidate Git tree, environment, run IDs, observer monotonic
timestamps, actual outcomes, durable prefixes, and trial summaries. Throughput
counts distinct new primary confirmations over the primary workload window;
replays are not new bookings. Latencies use observed operation intervals.
Failover and availability measurements are observer bounds, not exact crash
instants; small-sample p95 is exploratory. Compare control and crash separately
for each topology; a successful run is not proof of general linearizability or
an SLA. The final Docker pass marker appears only after all selected scenarios
and their scoped cleanup complete.

### FTB-029 — strict cluster configuration and peer RPC integrity

Every configured member must be a root HTTP(S) origin: for example
`http://node1:8000`, `http://localhost:8001/` or
`https://[2001:db8::1]:8443`. Paths other than a single optional trailing
slash, query/fragment markers (even empty), credentials, encoded or malformed
hosts, whitespace/control characters, invalid ports and ambiguous IPv4
spellings are rejected. Valid original addresses and member identifiers are
preserved. Distinct members cannot share the same canonical origin (scheme,
case-insensitive DNS/IDNA, optional terminal DNS dot, standard IP spelling,
default port and trailing slash). This is syntactic uniqueness, not DNS
resolution or proof of distinct physical machines.

`CLUSTER_MEMBERS` must be a UTF-8 JSON object without duplicate keys, including
escaped equivalents. Failed configuration validation occurs before runtime
assembly or database creation. Cluster sizes, quorum, timing defaults and
defensive membership copies remain unchanged.

Internal vote/append requests and successful peer HTTP responses are checked
as original UTF-8 JSON for duplicate keys at any depth, malformed or trailing
JSON, non-object roots and non-finite numbers. The existing strict typed
JSON-mode validation still operates on the original bytes. An invalid inbound
envelope returns HTTP 422 before protocol observation; a malformed successful
response raises `InvalidResponseError` without accepting its Lamport stamp.
The outbound request itself may already have been stamped once. Availability,
fault gates, non-2xx errors, identity/correlation, typed protocol semantics
and existing deadlines retain their original ordering. The additional parse
has CPU/memory cost; this change does not establish a hard parse-time bound
or introduce a new body-size limit.

Focused verification (including raw wire input, genuine ASGI routes, HTTPX
transport, durable snapshots and unchanged peer behavior):

```powershell
python -m pytest tests/unit/test_wire_validation.py tests/unit/test_server_config_integrity.py tests/unit/test_peer_wire_integrity.py -q
```

For the final candidate, run the full suite and
`python -u -m scripts.verify_live_faults --mode both` once; record their actual
results against the candidate tree. Keep FTB-027 and FTB-028 runtime checks
in the integrated release gate. Do not infer successful live-network
verification merely from passing focused tests.

## FTB-030: Measured follower backlog and recovery

The measurement tool stops one **follower**, not the leader, in a fresh scoped
three- or five-node Compose project. Fault controls are disabled. It uses
ordinary public APIs to confirm a unique booking for A01, then generates
exactly 10, 50 or 100 sequential Raft-ordered seat reads through the majority
leader while the follower is stopped. The committed read commands grow the
log without creating more bookings. Actual lag is W1 - W0, where W0 is the
verified pre-stop durable watermark and W1 is the majority watermark before
restart. The script checks invocation IDs, read outcomes, prior committed
prefix, same-index replica snapshots, marker booking and request result.

```powershell
python -m pytest tests/unit/test_cluster_recovery_measurement.py -q
python -u -m scripts.measure_cluster_recovery --mode three --gap 10
python -u -m scripts.measure_cluster_recovery --mode three --gap 50
python -u -m scripts.measure_cluster_recovery --mode three --gap 100
python -u -m scripts.measure_cluster_recovery --mode five --gap all
```

Stage the reviewed candidate first; retain the raw output, exact tree and
environment metadata. Reuse the three/10 smoke in the six-case matrix only
if the tree and settings are identical. Each case uses its own owned project,
verified abrupt follower stop, original container and named volume restart.
Only its containers/network are removed; named volumes and logs are retained.
A failed or incomparable required case exits nonzero; it is not silently
retried. No ordered reads/writes run during restart observation. Additional
NOOPs or observed leadership/term changes invalidate the strict comparison
even if safety evidence passes.

Restart durations are monotonic host observations, including Docker helper
start/identity checks and polling overhead, not internal SQLite replay time
or a guaranteed recovery SLA. First reachable and first caught-up are
observed after the restart call returns; if already caught up, report the
observed upper bound. Record status counts, polling interval and final
stable convergence separately. Per-read latency is end-to-end; p95 at fewer
than 100 observations is exploratory.

The script estimates JSON **body bytes**, not actual network traffic, using
the existing typed AppendEntries envelope and HTTPX serializer over the
actual committed suffix. The synthetic empty heartbeat uses the same
boundary and envelope metadata; bytes exclude headers, framing and retries.
No protocol or transport changes are made. For healthy booking comparisons,
retain the original FTB-028 control provenance or run its existing controls
once on the comparable environment:
```powershell
python -u -m scripts.verify_live_workload --mode both --condition control --repeat 1
```
Compare 3/5 nodes using the same 40-primary-write workload and denominators,
not read latency versus booking throughput. Neither isolated samples nor
client round trips establish a peer RPC timing margin, scalability limit,
or universal absence of failures. Run one full regression on the final
candidate, retain all failures, and independently reproduce the focused
checks plus one representative recovery case before merge.


## FTB-031 release readiness checklist

- Verify Git tree, constraints files and clean checkout, and keep dependency,
  package, image, runtime and test evidence outside the repository. Record
  the installed host and container graph, Python/pip/SQLite versions, Docker
  Engine and Compose versions, base registry descriptor and actual image IDs.
  Keep generated virtual environments, databases, SQLite WAL/SHM/journals,
  evidence, credentials and backup archives out of commits. Ignore rules
  do not remove files already tracked by Git.
- In the clean Windows venv run the focused release hygiene tests, CLI help,
  dependency checks and one full candidate regression. After image inspection,
  render both Compose configurations with fault controls disabled, checking
  fixed membership, loopback ports and isolated named volumes. For actual
  healthy three-/five-node operation run the existing control verifier once:

  ```powershell
  python -m pytest tests/unit/test_release_hygiene.py -q
  python -m client --help
  python -m pip check
  python -u -m scripts.verify_live_workload --mode both --condition control --repeat 1
  python -m pytest -q
  ```

- On a fresh candidate, preserve the actual results (including warnings);
  record the existing Starlette TestClient/httpx deprecation warning if
  observed. Do not upgrade or suppress it simply to remove the warning.
  Reuse gates after merge only with the exact tested tree and applicable
  environment identity. Existing fault verifiers (FTB-026/027/028) still
  provide the crash, partition, skew and active-write scenarios for the final
  integrated evaluation; follow their earlier enablement/cleanup instructions.
  Retain FTB-030 evidence with its original environment and limitations.
- If setup fails, check the Linux engine, registry/index access, architecture,
  exact constraints and pip check before investigating the app. Verify ports
  8001–8005 are unused by unrelated processes. If no stable leader emerges,
  inspect each node's /cluster/status and logs; do not treat health as quorum.
  Missing or invalid DB binding must be corrected or migrated offline using
  the existing FTB-024 procedure. Never delete a named volume, prune the
  system, reset data or weaken checks to make a demo pass. Tear down only
  the owned Compose project with its own flags, without -v.
- Final assignment readiness (FTB-032): retain actual results for all five
  required fault scenarios, design and trade-off explanations for each
  member, and genuine independent reviews. Prepare the report PDF, YouTube
  demo (maximum 15 minutes), and live demo/viva. The official submission ZIP
  contains only the submission README (names, index numbers, emails, roles,
  GitHub and video links) and report PDF. This repository README is the
  setup guide, not the submission README. Deployment readiness alone is
  not completion of the final assessment.
