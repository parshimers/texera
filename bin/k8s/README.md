<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# Kubernetes Deployment

Refer to https://github.com/Texera/texera/wiki/Install-Texera for details.

## Allocating computing units with Slurm

With `workflowComputingUnitManager.slurm.enabled`, users can choose **Slurm** as a computing-unit
type. The computing-unit manager submits each unit as a Slurm job through slurmrestd's unix socket.
The prolog of the job's partition starts the unit's container on the node Slurm chose, with an address
of its own on a private VLAN that the nodes share with the front-end, the host that runs Texera.
Traffic between units and Texera stays on that VLAN.

```
browser -> gateway ---- private VLAN ----> computing unit's container on a Slurm node
             ^                                   |
             | the unit's address                | PostgreSQL, Lakekeeper, object store, LakeFS,
             |                                   v file service, at slurm.clusterAddress
computing-unit manager -- socket (hostPath) --> slurmrestd -> slurmctld -> job -> prolog
```

Setting it up takes slurmrestd and the VLAN on the front-end, described here, and the partition's
prolog and epilog on the nodes, which are your site's own: see
[What the prolog must provide](#what-the-prolog-must-provide).

### On the host

Run slurmrestd on the host itself, as the Slurm user computing units should run as, listening on a
socket in a directory of its own:

```bash
slurmrestd -a rest_auth/local -s openapi/slurmctld unix:/srv/slurmrestd/slurmrestd.socket
```

`rest_auth/local` decides who is calling from the socket's peer credentials, which sets two
requirements. A request answered `401` means one of them is unmet, and the manager logs which:

- The manager must run as slurmrestd's uid. Set `slurm.runAsUser` and `slurm.runAsGroup` to it.
- slurmrestd must not run in a container of its own, even with the right uid. In its own PID
  namespace it cannot see the pod's pid, and refuses it.

On **rootless k3s or k3d** a pod's uid is not the uid slurmrestd sees, because the pod runs in a
user namespace. With the usual `/etc/subuid` entry starting at 100000, uid `n` in a pod appears on
the host as `100000 + n - 1`, and only those uids and the user running k3s, or the rootless podman
or docker under k3d, can be matched at all. Either:

- Keep `runAsUser: 1001`, and run slurmrestd as host uid 101000. Jobs run as that uid, which must
  exist on the Slurm nodes.
- Set `runAsUser: 0` and `runAsGroup: 0`, and run slurmrestd as the user running k3s, which pod
  uid 0 maps to. Jobs run as that user. The manager is root only inside its user namespace.

Rootless k3s also shapes the rest of the setup:

- Pods see a copy of `/run`, `/var/lib` and `/etc` taken when k3s starts, so a socket directory
  created there later is missing for them (`hostPath type check failed`). The default
  `/srv/slurmrestd` avoids this.
- Pods reach the host at its real IP address, and only `LoadBalancer` services are forwarded to the
  host, so `slurm.clusterAddress` needs servicelb enabled. Without it the published services never
  get a port, and installs wait on an object store they cannot reach.
- A service port below 1024 gains 10000: the gateway's port 80 becomes 10080, which browsers refuse
  to open by default.

### The private VLAN

Give the front-end an address on the VLAN, here `192.0.2.10/24` on an interface named `vlan78`. Units
run users' code, so let the VLAN reach only the five published services, route nothing to or from
it, and let only the cluster connect to units:

```
table inet texera_units {
  chain input {
    type filter hook input priority filter - 10; policy accept;
    iifname "vlan78" jump from_units
  }
  chain from_units {
    ct state established,related accept
    icmp type { echo-request, destination-unreachable, time-exceeded, parameter-problem } accept
    ip saddr 192.0.2.0/24 ip daddr 192.0.2.10 tcp dport { 5432, 8181, 8000, 9092, 9000 } accept
    drop
  }
  chain forward {
    type filter hook forward priority filter - 10; policy accept;
    iifname "vlan78" drop
    oifname "vlan78" drop
  }
  chain output {
    type filter hook output priority filter - 10; policy accept;
    oifname "vlan78" ct state new meta skuid != { 0, <uid running k3d's podman or docker> } reject
  }
}
```

Units take whatever comes from the front-end's VLAN address for the gateway. The `output` chain keeps its
local users from passing for it, and the `forward` chain keeps out machines on other networks, which
would arrive from that address wherever the front-end masquerades, as docker and libvirt make it do.

Load it before the interface comes up, at every boot. It fits a **rootless** k3d, whose connections
begin and end in sockets of the user running it. A rootful docker routes them instead, so there the
`forward` chain has to admit the five ports and the cluster's connections to units.

Units get no DNS and no internet access this way, so a UDF cannot download packages or data. If yours
need to, give the VLAN a router of its own.

### On rootless k3d

k3d's nodes are containers, so a hostPath names a path inside the node's container, and only ports
given to k3d's load balancer reach the host. Create the cluster with the socket's directory mounted
into the server, and a port on the front-end's VLAN address for each service that
`slurm.clusterAddress` publishes:

```bash
export DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock   # for rootless podman
published=()
for port in 5432 8181 8000 9092 9000; do
  published+=(--port "192.0.2.10:$port:$port@loadbalancer")
done
k3d cluster create texera --agents 0 \
  --k3s-arg "--disable=traefik@server:0" \
  --k3s-arg "--kubelet-arg=feature-gates=KubeletInUserNamespace=true@server:*" \
  --port "8080:80@loadbalancer" "${published[@]}" \
  --volume /srv/slurmrestd:/srv/slurmrestd@server:0
```

- The ports are PostgreSQL, Lakekeeper, LakeFS, the file service and the object store, at the chart's
  defaults. A unit fails when it cannot reach one, and the cluster's own pods use the object store's
  too (see [below](#reaching-the-cluster-from-a-unit)).
- Binding them to the VLAN address keeps them, and their default credentials, off other networks.
  The gateway's port goes wherever users reach it.
- `k3d cluster edit texera --port-add` and `--port-delete` change the ports of an existing cluster, by
  replacing only its load balancer. Deleting a port from one address stops it on every other address
  too, although they still accept connections: to move a port, delete it, then add it.
- Without `KubeletInUserNamespace`, k3s exits at start in rootless podman's user namespace, unable
  to open `/dev/kmsg`.
- Pods reach units from the front-end's VLAN address, the only one a unit's node should admit.
- Rootless podman does not start containers at boot, and the load balancer cannot start before the
  VLAN address exists. Run `k3d cluster start texera` from a systemd user service, with lingering
  enabled for the user, that first waits for the address:
  `ExecStartPre=/bin/sh -c 'until ip -4 -o address | grep -qF " 192.0.2.10/"; do sleep 2; done'`
- After restarting the server container, restart `k3d-texera-serverlb` too, or use
  `k3d cluster stop`/`start`: the load balancer keeps the server's old address, and the API and every
  published port stop answering.
- With a single server, `slurm.nodeSelector` can stay empty.

[`values-slurm-rootless.yaml`](values-slurm-rootless.yaml) is a working overlay for this setup:

```bash
sed 's/192.0.2.10/<front-end address>/' bin/k8s/values-slurm-rootless.yaml > slurm.yaml
bin/k8s/install.sh -f slurm.yaml
```

### Using each user's Slurm token instead

If your cluster uses `rest_auth/jwt`, users can give a Slurm user name and token when they create a
unit, and its job runs as that user. Nothing in the chart changes. Leaving both blank uses
`rest_auth/local` as above.

In `slurm.conf`, with a key of 32 random bytes that only `SlurmUser` can read (Debian packages the
plugin separately, as `slurm-wlm-jwt-plugin`):

```
AuthAltTypes=auth/jwt
AuthAltParameters=jwt_key=/var/lib/slurm/ctld/jwt_hs256.key
```

Then run slurmrestd with only that plugin:

```bash
SLURM_JWT=daemon slurmrestd -a rest_auth/jwt -s openapi/slurmctld unix:/srv/slurmrestd/slurmrestd.socket
```

Do not also load `rest_auth/local`. It decides alone when both are loaded: a matching uid is accepted
with any token at all, even an invalid one, and the job runs as slurmrestd's uid, while any other uid
is refused even with a valid token.

With `rest_auth/jwt`, `runAsUser` no longer has to match slurmrestd's uid, and slurmrestd may run in
a container of its own, as long as the manager can open the socket. The user must exist on the Slurm
nodes and be allowed to use the partition, but needs no access to docker. A user gets a token with
`scontrol token lifespan=<seconds>`.

The token goes to the manager and stays in its memory. It is not written to the database, the job, or
any log, which has consequences:

- **A restart or an expired token.** When the manager restarts, or Slurm stops accepting a token, the
  unit's status becomes `Unknown` and it says why. The job keeps running and the gateway keeps routing
  to it, but the manager can no longer read or cancel it. Terminating the unit only stops tracking it,
  so the job runs on until someone uses `scancel` or it reaches `time_limit`. Make the token's lifespan
  at least `time_limit`, and expect upgrades that restart the manager to do this to every such unit.
- **One replica.** Tokens are not shared between pods, so keep `workflowComputingUnitManager.numOfPods`
  at 1.
- **An occupied address.** Until such a unit is terminated it keeps its address, because its job may
  still be there. Once the job has ended its address is given to new containers, and a unit that gets it
  stays `Pending`. Units at other addresses, on the same node or not, are unaffected.
- **Changing modes.** A unit created without a token cannot be read or terminated by a slurmrestd that
  only has `rest_auth/jwt`. Terminate those units before switching.

The manager only ever uses a unit's own token on that unit's job. On Slurm 24.11.5, cancelling another
user's job through slurmrestd took 10 seconds to fail and then left slurmctld unresponsive to everyone,
so take care with any other client of this slurmrestd.

### Values

| Value (under `workflowComputingUnitManager.slurm`) | Meaning |
| --- | --- |
| `socketHostDir`, `socketFileName` | Where the socket is on the host. The directory is mapped in read-only, so a restarted slurmrestd's new socket is seen. |
| `nodeSelector` | Must select the host running slurmrestd. |
| `runAsUser`, `runAsGroup` | slurmrestd's uid and gid, which units' jobs run as. |
| `apiVersion` | The `v0.0.xx` slurmrestd serves: `slurmrestd -d list`. |
| `jobJson` | The body of `POST /slurm/<apiVersion>/job/submit`. |
| `unitAddressTemplate` | How the gateway reaches a unit: see [below](#how-the-gateway-finds-a-unit). |
| `clusterAddress` | Where units reach this cluster: see [below](#reaching-the-cluster-from-a-unit). |

The hostPath needs a release namespace that admits it: the `baseline` and `restricted` Pod Security
Standards do not.

### The job JSON

The job JSON decides the job's partition and resources, and users only choose a name. What runs, the
image included, is up to the partition's prolog. For example:

```yaml
workflowComputingUnitManager:
  slurm:
    enabled: true
    nodeSelector:
      kubernetes.io/hostname: slurm-login-1
    jobJson: |
      {"job": {
        "partition": "texera",
        "cpus_per_task": 8,
        "memory_per_node": {"set": true, "number": 32000},
        "time_limit": {"set": true, "number": 720},
        "current_working_directory": "/tmp",
        "environment": [
          "PATH=/usr/bin:/bin",
          "JAVA_OPTS=-Xmx16g"
        ]
      }}
```

- **Partition.** Must be the one whose prolog starts units. Anywhere else the job fails at once, and its
  output says that the node started no container.
- **Script.** The manager's script passes the job's environment to the unit's container, copies the
  container's output to the job's `standard_output`, and ends with its exit code. A `script` of your
  own replaces it.
- **Environment.** The manager adds to `job.environment` what a unit needs, as it does for a pod:
  storage endpoints and credentials, `TEXERA_CU_ID`, and the owner's `USER_JWT_TOKEN`. Its addresses
  are cluster-internal unless `clusterAddress` is set. Your entries win, except for `TEXERA_CU_ID`
  and `USER_JWT_TOKEN`. The container gets every entry except those that describe the node: `PATH`,
  `HOME`, `USER`, `LOGNAME`, `SHELL`, `PWD`, `TMPDIR`, `HOSTNAME`, `JAVA_HOME` and `LD_LIBRARY_PATH`.
- **Units per node.** Each unit has its own address, so units can share a node, as many as fit its
  resources and its range of addresses.
- **Requeueing.** The manager submits jobs with `"requeue": false` unless the job JSON sets it, because a
  unit's state does not survive a requeue.
- **Workspace.** `current_working_directory` must be writable on the node.
- **Time limit.** The idle sweep (`KUBERNETES_COMPUTING_UNIT_IDLE_CLEANUP_ENABLED`) only covers
  Kubernetes units, so `time_limit` is what bounds a forgotten unit.

### What the prolog must provide

The partition's prolog and epilog run as root on the node and are not part of Texera. Before the job's
script starts, the prolog:

- Starts the computing-unit image (`texera-workflow-execution-coordinator`, of the same version as the
  rest of Texera) on the VLAN, with an address of its own and the job's CPUs and memory as its limits,
  which a container outside the job's cgroup does not get otherwise.
- Admits only the front-end's VLAN address to the container, on port 8085: see [Isolation](#isolation).
- Records the container's address as the job's `AdminComment`, exactly `texera-cu-address=<IPv4 address>`.
- Creates `/run/texera-cu/<job id>`, which only the job's user can enter, with three named pipes that the
  container and that user can both read and write:

  | Pipe | |
  | --- | --- |
  | `environment` | The job writes the unit's variables, as NUL-terminated `NAME=value` records and then an empty record. The container exports them, then runs the image's command. |
  | `output` | The container writes the unit's output, and the job copies it to its own. |
  | `status` | The container writes the unit's exit code and a newline when the unit ends. |

  The container must have all three open for reading and writing before the prolog returns, and nothing
  outside it may keep `output` open: the job takes the end of `output` to mean that the container is gone.
- If it cannot start the container, leaves a file `error` there with the reason, readable by the job's
  user, and no pipes. The job prints it and fails.

The epilog removes the container and the directory however the job ended, since cancelling a job does
not stop a container that docker runs. It should clear the `AdminComment` first, in case the job is
requeued. An address should not be reused at once: until Texera notices that a unit has ended, its owner's
requests still go there.

The pipes exist because a prolog cannot see the job's environment, which holds the unit's credentials. If
your prolog passes it on another way, give the job JSON a `script` of your own that does its part. It must
run for as long as the unit does.

### How the gateway finds a unit

The prolog gives the unit's container an address on the VLAN and records it in the job's
`AdminComment`, as `texera-cu-address=<address>`. The manager reads it from slurmrestd, and the gateway
routes to what `unitAddressTemplate` makes of it, by default `{container}:8085`. Until the address is
there, a unit whose job is running stays `Pending`.

Only root and Slurm's operators can set an `AdminComment`, so a job's user cannot send the gateway,
and the identity headers it adds, somewhere else. For units that a `script` of your own starts another
way, the template can use `{address}`, the node's `NodeAddr`, or `{node}`, its name, instead.
`{address}` costs a request to slurmrestd per running unit per listing.

### Reaching the cluster from a unit

A unit on a Slurm node needs PostgreSQL, Lakekeeper, the object store, LakeFS and the file service,
none of which is reachable outside the cluster by default. Set `slurm.clusterAddress` to the address
units can reach this cluster's `LoadBalancer` services at, the front-end's VLAN address with the k3d
ports above, and the chart:

- Publishes each as a `LoadBalancer` service named `<release>-slurm-*`.
- Adds their addresses to the front of `job.environment`, so entries of your own still win.
- Moves the deployment's object-store endpoint to that address. Lakekeeper tells whoever reads a
  table which endpoint to use, so a unit must be able to use the same one as everyone else, and pods
  must be able to reach the address too.

These services' credentials default to values published in `values.yaml`, so restrict the address to
the units and the cluster.

Decide on the address before the first install. To change it later, delete the completed
`<release>-lakekeeper-init` Job, which otherwise makes the upgrade fail because its fields are
immutable. Lakekeeper's existing warehouses also keep the endpoint they were created with, until you
change each through its API (`POST /management/v1/warehouse/<id>/storage`).

Set `LAKEFS_BLOCKSTORE_S3_PRE_SIGNED_ENDPOINT` as well, in `lakefs.extraEnvVars`. Presigned dataset
URLs otherwise name `localhost`, which only works where the object store's `NodePort` is forwarded.

If you can reach these services another way, leave `clusterAddress` empty and give their addresses
in `job.environment`, and set `storage.s3.endpoint` to an address that works everywhere.

### Isolation

Users need no docker access, and neither the job nor its user chooses the container's image or
options. A unit's container is on the VLAN rather than its node's network. A Slurm unit is still not as
isolated as a pod. Before offering this to mutually untrusting users, consider that:

- A unit's environment holds the database and object-store credentials, the owner's token, and
  `AUTH_JWT_SECRET`, the key that signs every user's Texera token. Anyone who can read it can forge a
  token for any user, including an administrator. That is the code a unit runs, as on Kubernetes, and
  also the job's Slurm user, from the job itself. With tokens, every user who creates a unit can
  therefore read it through their own Slurm account, without a UDF.
- That environment also passes through Slurm: it is stored in slurmctld's `StateSaveLocation` while the
  job exists, and in the accounting database if `AccountingStoreFlags` includes `job_env`.
- With `rest_auth/local`, every unit's job runs as one Slurm user, and whoever can act as that user can
  read and cancel them all. With tokens each job runs as its own user.
- A unit trusts the identity headers the gateway sets, so whoever else reaches its port 8085 can act as
  any user. The nodes must admit only the front-end's VLAN address there, and not other units. The
  cluster's pods all share that address, so if you also offer Kubernetes units, their code can reach
  Slurm units.
- The code in a unit can reach the five published services, with the credentials above. Lakekeeper asks
  for none, even to change a warehouse. Local users of the front-end can reach these services too.
