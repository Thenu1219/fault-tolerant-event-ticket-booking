"""Fixed local deployment names and read-only ownership checks."""
import hashlib
import json
import subprocess


def project(size, lab):
    if size not in (3, 5):
        raise ValueError("Expected 3 or 5 nodes")
    if lab:
        return f"eventra05lab{size}"
    return f"eventra05normal{size}"


def docker(*args):
    return json.loads(subprocess.check_output(["docker", *args], timeout=8, text=True))


def check(info, name, node, size, faults, base):
    cfg = info["Config"]
    labels = cfg["Labels"]
    env = dict(item.split("=",1) for item in cfg["Env"] if "=" in item)
    expected = {f"node{i}": f"http://node{i}:8000" for i in range(1,size+1)}
    mount, = info["Mounts"]
    if not (node in expected and labels["com.docker.compose.project"] == name
            and labels["com.docker.compose.service"] == node and env["NODE_ID"] == node
            and env["DB_PATH"] == "/data/node.sqlite3"
            and json.loads(env["CLUSTER_MEMBERS"]) == expected
            and env["FTB_ENABLE_FAULTS"] == str(int(faults))
            and mount["Name"] == f"{name}_{node}-data" and mount["Type"] == "volume"
            and mount["Destination"] == "/data" and mount["RW"]
            and info["HostConfig"]["PortBindings"] == {"8000/tcp":[
                {"HostIp":"127.0.0.1","HostPort":str(base+int(node[4:]))}]}):
        raise ValueError("Deployment ownership mismatch")


def identity(size, lab):
    name = project(size, lab)
    nodes = [f"node{i}" for i in range(1,size+1)]
    containers = docker("inspect","--type=container",*[f"{name}-{n}-1" for n in nodes])
    volumes = docker("volume","inspect",*[f"{name}_{n}-data" for n in nodes])
    running = sum(c["State"]["Running"] for c in containers)
    if running < (size if lab else size//2+1):
        raise ValueError("Deployment not active")
    stamps = []
    for n, info, volume in zip(nodes, containers, volumes, strict=True):
        check(info,name,n,size,lab,18000 if lab else 28000)
        if (volume["Labels"]["com.docker.compose.project"] != name or
                volume["Name"] != f"{name}_{n}-data"):
            raise ValueError("Unexpected volume owner")
        stamps.append([volume["Name"],volume["CreatedAt"],volume["Labels"].get("com.docker.compose.version")])
    return name + "-" + hashlib.sha256(json.dumps(stamps).encode()).hexdigest()[:24]
