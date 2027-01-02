# Eventra | Local startup and examiner guide

Run PowerShell from the repository root. Use a trusted local computer with Git, Windows x64 Python 3.12 (baseline 3.12.3), Docker Desktop running Linux containers and Compose v2 with !override support. Keep Docker accessible to the current user. The Python gateway and CLI run on the host. There are no new application dependencies.

## Fresh checkout

Use the reviewed revision containing ui/. Before merge, select the feature branch after the team publishes it. After merge, use main. Skip the clone and environment setup on an existing prepared checkout.

~~~powershell
git clone https://github.com/Thenu1219/fault-tolerant-event-ticket-booking.git
Set-Location fault-tolerant-event-ticket-booking
# Only for a published pre-merge branch
# git switch feature/eventra-ui-integration
py -3.12 -m venv .venv
./.venv/Scripts/python.exe -m pip install -r requirements.txt -c constraints-windows.txt
./.venv/Scripts/python.exe -m pip check
docker compose version
~~~

## Select one stack

Choose **one** of these lines before running the common startup block. Use the same window for shutdown.

| Mode | PowerShell selection | Compose project | Loopback node ports |
|---|---|---|---|
| Customer, three | `$mode = 'normal3'` | eventra05normal3 | 28001–28003 |
| Customer, five | `$mode = 'normal5'` | eventra05normal5 | 28001–28005 |
| Laboratory, three | `$mode = 'lab3'` | eventra05lab3 | 18001–18003 |
| Laboratory, five | `$mode = 'lab5'` | eventra05lab5 | 18001–18005 |

~~~powershell
if ($mode -notin 'normal3','normal5','lab3','lab5') { throw 'Select one mode first' }
$n = [int]$mode.Substring($mode.Length-1)
$lab = $mode.StartsWith('lab')
$base = if ($n -eq 3) {'docker-compose.yml'} else {'docker-compose.five.yml'}
$stack = @('compose','-p',"eventra05$mode",'-f',$base,'-f',"ui/$mode.yml")
$python = './.venv/Scripts/python.exe'
$env:FTB_ENABLE_FAULTS = if ($lab) {'1'} else {'0'}
docker @stack up --build -d --wait --wait-timeout 90
if ($LASTEXITCODE) { throw 'Check port ownership and Docker output' }
if ($lab) { & $python -B ui/gateway.py --nodes $n --lab } else { & $python -B ui/gateway.py --nodes $n }
~~~

Open [Eventra](http://127.0.0.1:8028/) using the numeric address. For a gateway-only restart, repeat the last line in the same session. Wait for leader election before booking. The prototype uses 8027. Leave any existing listener alone. If 8028 is occupied, append `--port 18028` to the chosen gateway command for an isolated check and use that port in the browser. Browser storage is origin-specific.

Each size has separate volumes and an isolated image tag. Stop the stack before switching size or mode. Never change an existing cluster's membership. Existing UI-04 history and data remain separate. Keep the client and Docker on the same trusted machine. Local processes can access the fault-enabled lab node ports. No browser endpoint runs operators or arbitrary commands.

## Examiner walkthrough

1. In customer mode, choose a seat, review it, confirm and copy the exact case-sensitive request reference. Reload and use Find Booking. A lookup alone cannot verify an uncertain local payload. Retry the stored payload unchanged. An ID_REUSE outcome remains explicit.
2. Open [Overview](http://127.0.0.1:8028/#overview), Node Status and Activity. Compare roles, terms and majority with the nodes observed. HTTP reachability alone cannot establish commit authority. Activity is local to this gateway. Demo Tools reports disabled actions in customer mode.
3. Shut down and start a lab. Open [Demo Tools](http://127.0.0.1:8028/#tools). In another root PowerShell window set the matching size. Run one command at a time. Wait for each to finish. Avoid competing manual writes during the experiments. Each booking consumes real demo inventory.

~~~powershell
$n = 3 # use 5 for lab5
$python = './.venv/Scripts/python.exe'
& $python -B ui/operator_lab.py --lab $n race
& $python -B ui/operator_lab.py --lab $n partition
& $python -B ui/operator_lab.py --lab $n skew
& $python -B ui/operator_lab.py --lab $n crash
& $python -B ui/operator_lab.py --lab $n restore
~~~

| Action | Evidence to explain |
|---|---|
| race | BookingClient races two independent requests for one free seat. Check one confirmation, one conflict and one fewer available seat. Identical replay preserves the booking ID and original applied index. |
| partition | scripts/faults.py applies a peer partition over TCP. Compare direct minority probes and unchanged durable state with a majority confirmation. Verify empty policies and matching committed prefix and business state after healing. |
| skew | scripts/clock_skew.py and verify_live_skew compare matched causal edges under an application offset of +10 seconds. Look at Lamport ordering and wall inversions. The OS clock stays unchanged. |
| crash | verify_live_workload checks active writes at hard-stop dispatch, replacement leadership and fresh BookingClient confirmations. Recovery compares a fixed target, committed prefix and business state after restart on the original volume. |
| restore | Read back healed policies, zero clock offsets and disabled capture. All selected lab members must be running. |

Crash uses its own fresh project on 19001–19003 or 19005. The crash card shows that project's observations. The topology stays on the primary lab. A temporary copy adjusts only two port assertions in the backend verifier. Its overlap checks are retained. Crash volumes persist after cleanup. If an operator is interrupted, treat Running as incomplete and inspect the log and Docker state. Check the PID in ui/runs/operator.lock before removing a confirmed stale lock.

## Shutdown and evidence export

Press Ctrl+C in the gateway window. After operators finish, run in that same window with the original variables.

~~~powershell
if ($lab) {
  & $python -B ui/operator_lab.py --lab $n restore
  if ($LASTEXITCODE) { throw 'Check lab recovery before stopping' }
}
docker @stack stop
$env:FTB_ENABLE_FAULTS = '0'
~~~

Stop retains named volumes. Avoid volume removal. The operator creates ui/runs automatically. Each action writes a unique log and updates the deployment summary. Export after activity ends. This copies reports and logs outside Git, excluding Chrome profiles.

~~~powershell
$export = Join-Path (Resolve-Path ..) ("Eventra-evidence-" + (Get-Date -Format yyyyMMdd-HHmmss))
New-Item -ItemType Directory -Path $export -ErrorAction Stop
Copy-Item ui/runs -Recurse -Destination $export
if (Test-Path ui/evidence) { Get-ChildItem ui/evidence -File -Filter '*.json' | Copy-Item -Destination $export }
~~~

## Focused checks

Use a dedicated test stack. Browser tests and verify.py consume seats. Node.js 22 or later and Chrome are needed only for browser or JS checks. Set CHROME_PATH if installed outside the default Program Files location.

~~~powershell
node ui/scope-test.cjs
# With normal5 running and the test gateway port free
./.venv/Scripts/python.exe -B ui/check_identity.py 5
./.venv/Scripts/python.exe -B ui/check_live.py 5 normal --browser --alternate
# With lab3 running and the test gateway port free
./.venv/Scripts/python.exe -B ui/check_live.py 3 lab --alternate
~~~

check_live starts and stops its own gateway. The alternate flag selects 18028. For a running isolated test gateway, run `./.venv/Scripts/python.exe -B ui/verify.py --alternate` against that port. See [API and identity boundaries](API.md). Historical evidence belongs in the external UI-04 archive.
