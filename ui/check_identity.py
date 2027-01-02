"""Read-only ownership and reset checks using live normal metadata."""
from unittest.mock import patch
from copy import deepcopy
from identity import docker,identity

import sys
size = int(sys.argv[1]) if len(sys.argv)>1 else 3
assert size in (3,5)
containers = docker("inspect","--type=container",*[f"eventra05normal{size}-node{i}-1" for i in range(1,size+1)])
volumes = docker("volume","inspect",*[f"eventra05normal{size}_node{i}-data" for i in range(1,size+1)])

def scope(c,v):
    with patch("identity.docker",side_effect=[c,v]):
        return identity(size,False)

original = scope(containers,volumes)
assert original == identity(size,False)
new = deepcopy(volumes)
new[0]["CreatedAt"] = "different-generation"
assert scope(containers,new) != original
for key in ("owner","mount","membership","faults","binding","running"):
    c = deepcopy(containers)
    node = c[0]
    if key=="owner":
        node["Config"]["Labels"]["com.docker.compose.project"]="other"
    elif key=="mount":
        node["Mounts"][0]["Name"]="other"
    elif key=="membership":
        node["Config"]["Env"].append("CLUSTER_MEMBERS={}")
    elif key=="faults":
        node["Config"]["Env"].append("FTB_ENABLE_FAULTS=1")
    elif key=="binding":
        node["HostConfig"]["PortBindings"]={}
    else:
        for n in c:
            n["State"]["Running"]=False
    try:
        scope(c,volumes)
    except ValueError:
        continue
    raise AssertionError(key)
print("PASS stable identity, changed generation, six rejected deployment mismatches")
