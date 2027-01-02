"""Run the reviewed workload oracle on isolated host ports 19001–19005."""
import asyncio
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
from scripts import verify_live_workload as original

ROOT = Path(__file__).resolve().parent


def isolated_oracle(directory):
    # The upstream oracle asserts two exact host ports. Change only the
    # publication base in a temporary copy. Keep container port 8000 intact.
    source = Path(original.__file__).read_text(encoding="utf-8")
    if source.count("8000+int(") != 2:
        raise RuntimeError("Review upstream port assertions first")
    file = Path(directory) / "isolated_oracle.py"
    file.write_text(source.replace("8000+int(", "19000+int("),encoding="utf-8")
    spec = importlib.util.spec_from_file_location("isolated_oracle",file)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    module.ROOT = original.ROOT
    return module


def trial(size,note):
    with tempfile.TemporaryDirectory(dir=ROOT/"runs") as directory:
        oracle = isolated_oracle(directory)
        lab = oracle.DockerWorkloadLab(size)
        lab.members.update({n:f"http://127.0.0.1:{19000+int(n[4:])}" for n in lab.members})
        override = Path(directory)/"ports.yml"
        override.write_text("services:\n"+"".join(
            f'  {n}:\n    image: eventra05-crash{size}:baseline\n    ports: !override ["127.0.0.1:{19000+int(n[4:])}:8000"]\n'
            for n in lab.members))
        lab.base.compose.extend(["-f",str(override)])
        lab.preflight()
        note("Fresh crash project " + lab.name)
        scenario = oracle.WorkloadScenario(lab,"crash")
        emit = scenario.trace.emit

        def record(marker, **data):
            emit(marker,**data)
            if marker=="hard_crash":
                note(f"{data['target']} term {data['term']} · dispatch {data['dispatch_ns']} ns · verified stop {data['stop_ns']} ns · exit {data['exit_code']}")
            elif marker=="first_observed_replacement":
                node = data["status"]
                note(f"Replacement {node['node_id']} term {node['term']} · {data['since_dispatch_s']:.3f} s after dispatch")
            elif marker=="verified_overlap":
                note("Active write overlap verified by workload oracle")
            elif marker=="fresh_availability":
                note(f"Fresh booking {data['stop_to_confirmation_s']:.3f} s after verified stop")
            elif marker=="restart_catchup":
                n = data["statuses"][data["node"]]
                note(f"Restart to prefix and state check {data['elapsed_s']:.3f} s · log {n['last_log_index']} commit {n['commit_index']} applied {n['last_applied']}")
            elif marker=="verification":
                note(f"History verified through {data['final_index']}")
        scenario.trace.emit = record
        try:
            lab.up()
            summary = asyncio.run(scenario.run())
            oracle.require(lab.identities(tuple(lab.members)) == lab.owned,"Final ownership mismatch")
            print(json.dumps(summary))
        finally:
            try:
                for n in list(lab.stopped):
                    lab.restart_owned(n,{"identity_stopped":lab.stopped[n]})
            finally:
                lab.close()
