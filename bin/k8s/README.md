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
The job runs the computing-unit image in a container on the node Slurm chose, and the gateway routes
to that node.

```
browser -> gateway -> computing unit's container on a Slurm node, once Slurm reports the job running
             ^                    |
             |                    | PostgreSQL, Lakekeeper, object store, LakeFS, file service
             |                    v at slurm.clusterAddress
             | the unit's recorded address
             |
computing-unit manager -- socket (hostPath) --> slurmrestd -> slurmctld -> job
```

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

### On rootless k3d

k3d's nodes are containers, so a hostPath names a path inside the node's container, and only ports
given to k3d's load balancer reach the host. Create the cluster with the socket's directory mounted
into the server, and a port on the head node's private address for each service that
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
  too (see [below](#reaching-the-cluster-from-a-slurm-node)). `k3d cluster edit texera --port-add`
  adds one later, recreating the load balancer.
- Binding them to the private address keeps them, and their default credentials, off other networks.
  The gateway's port goes wherever users reach it.
- Without `KubeletInUserNamespace`, k3s exits at start in rootless podman's user namespace, unable
  to open `/dev/kmsg`.
- The gateway needs no DNS for the compute nodes: by default `unitAddressTemplate` gives it each
  node's `NodeAddr`. With `{node}` instead, names resolve as the head node resolves them, through
  podman's DNS. `--host-alias` is no substitute: k3s drops its entries from CoreDNS whenever the
  server's address changes, which under rootless podman is every restart.
- After restarting the server container, restart `k3d-texera-serverlb` too, or use
  `k3d cluster stop`/`start`: the load balancer keeps the server's old address, and the API and every
  published port stop answering.
- With a single server, `slurm.nodeSelector` can stay empty.

[`values-slurm-rootless.yaml`](values-slurm-rootless.yaml) is a working overlay for this setup, with
slurmrestd on the head node and units on compute nodes:

```bash
sed 's/192.0.2.10/<head node address>/' bin/k8s/values-slurm-rootless.yaml > slurm.yaml
bin/k8s/install.sh -f slurm.yaml
```

### On the compute nodes

A unit's job runs the computing-unit image with `slurm.containerRuntime`, as the job's Slurm user.
Every node needs:

- **The runtime, usable by that user.** For docker that means the `docker` group, which is root on
  the node in all but name: see [Isolation](#isolation). Rootless podman instead needs the user's
  `/etc/subuid` and `/etc/subgid` entries, and an `XDG_RUNTIME_DIR` that a batch job does not get by
  default: set one in `job.environment`.
- **That membership, as the job sees it.** Since 23.11 slurmctld looks up a job's supplementary groups
  on its own host and sends them along, so a `docker` group that only the compute nodes have never
  reaches the job, and docker answers `permission denied while trying to connect to the Docker daemon
  socket`. Either give the user the same membership, with the same gid, where slurmctld runs, or set
  `LaunchParameters=disable_send_gids` in `slurm.conf` so that each node looks the groups up itself.
- **The image.** `slurm.image`, by default the image Kubernetes units run, which nodes pull as
  `slurm.imagePullPolicy` says, by default as Kubernetes units do (`KUBERNETES_IMAGE_PULL_POLICY`,
  `IfNotPresent` in `values.yaml`). With a tag that moves, such as `latest`, `IfNotPresent` keeps
  whichever image a node pulled first: use `Always` there. A unit counts as `Running` once Slurm
  starts its job, so the first unit on a node only answers once the image has been pulled.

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
nodes and be able to use the container runtime there. A user gets a token with `scontrol token
lifespan=<seconds>`.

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
  still be there. Other units on that address stay `Pending`.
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
| `containerRuntime` | `docker` or `podman`: what runs a unit's image on a Slurm node. |
| `image`, `imagePullPolicy` | The image a unit runs, and when a node pulls it. Empty means those of Kubernetes units. |
| `unitAddressTemplate` | How the gateway reaches a unit: `{address}` becomes the node's `NodeAddr` (its name when none is set), `{node}` its name. `{address}` costs a request to slurmrestd per running unit per listing. |
| `clusterAddress` | Where Slurm nodes reach this cluster: see [below](#reaching-the-cluster-from-a-slurm-node). |

The hostPath needs a release namespace that admits it: the `baseline` and `restricted` Pod Security
Standards do not.

### The job JSON

The job JSON decides everything about the job but what runs, and users only choose a name. The
manager adds a script that runs the unit's image on the node. For example:

```yaml
workflowComputingUnitManager:
  slurm:
    enabled: true
    nodeSelector:
      kubernetes.io/hostname: slurm-login-1
    jobJson: |
      {"job": {
        "partition": "texera",
        "shared": ["none"],
        "cpus_per_task": 8,
        "memory_per_node": {"set": true, "number": 32000},
        "time_limit": {"set": true, "number": 720},
        "current_working_directory": "/tmp",
        "environment": [
          "PATH=/usr/bin:/bin",
          "JAVA_OPTS=-Xmx16g",
          "STORAGE_JDBC_URL=jdbc:postgresql://db.hpc.example.edu:5432/texera_db?currentSchema=texera_db,public"
        ]
      }}
```

- **Script.** The manager's script runs the image on the node's network, so the unit's ports are the
  node's, and writes its output to the job's `standard_output`. With docker it gives the container the
  job's CPUs and memory, which Slurm's cgroup does not reach, and it removes the container when the
  job ends, which docker would otherwise keep running, holding those ports. A `script` of your own
  replaces the manager's.
- **Environment.** The manager adds to `job.environment` what a unit needs, as it does for a pod:
  storage endpoints and credentials, `TEXERA_CU_ID`, and the owner's `USER_JWT_TOKEN`. Its addresses
  are cluster-internal unless `clusterAddress` is set. Your entries win, except for `TEXERA_CU_ID`
  and `USER_JWT_TOKEN`. The container gets every entry, by name so that no value appears in the
  script or on a command line, except those that describe the node and stay with the script:
  `PATH`, `HOME`, `USER`, `LOGNAME`, `SHELL`, `PWD`, `TMPDIR`, `HOSTNAME`, `JAVA_HOME`,
  `LD_LIBRARY_PATH`, `XDG_RUNTIME_DIR`, `DOCKER_HOST` and `CONTAINER_HOST`.
- **One unit per node.** A unit binds fixed ports (8085 and 2552), so the job JSON must keep units on
  separate nodes: `"shared": ["none"]` as above (`"exclusive": ["true"]` before `v0.0.42`), or a
  dedicated GRES. A job Slurm places on a node already hosting a unit is refused an address, so its
  user is never routed to the other unit, but it will fail when it cannot bind those ports.
- **Network.** The gateway must reach each node on 8085, at the address `unitAddressTemplate`
  gives: by default the `NodeAddr` slurmctld itself uses.
- **Workspace.** `current_working_directory` must be writable on the node.
- **Time limit.** The idle sweep (`KUBERNETES_COMPUTING_UNIT_IDLE_CLEANUP_ENABLED`) only covers
  Kubernetes units, so `time_limit` is what bounds a forgotten unit.

### Reaching the cluster from a Slurm node

A unit on a Slurm node needs PostgreSQL, Lakekeeper, the object store, LakeFS and the file service,
none of which is reachable outside the cluster by default. Set `slurm.clusterAddress` to the address
Slurm nodes can reach this cluster's `LoadBalancer` services at, and the chart:

- Publishes each as a `LoadBalancer` service named `<release>-slurm-*`.
- Adds their addresses to the front of `job.environment`, so entries of your own still win.
- Moves the deployment's object-store endpoint to that address. Lakekeeper tells whoever reads a
  table which endpoint to use, so a Slurm node must be able to use the same one as everyone else,
  and pods must be able to reach the address too.

These services hold credentials that default to values published in `values.yaml`, so restrict the
address to the Slurm nodes and the cluster.

Set `LAKEFS_BLOCKSTORE_S3_PRE_SIGNED_ENDPOINT` as well, in `lakefs.extraEnvVars`. Presigned dataset
URLs otherwise name `localhost`, which only works where the object store's `NodePort` is forwarded.

If you can reach these services another way, leave `clusterAddress` empty and give their addresses
in `job.environment`, and set `storage.s3.endpoint` to an address that works everywhere.

### Isolation

A Slurm unit does not have the isolation of a pod. Before offering this to mutually untrusting users,
consider that:

- With `rest_auth/local`, every unit runs as one Slurm user, and whoever can act as that user can act
  on every unit's job and container. A UDF runs inside its unit's container, without that user's
  Slurm credentials or files, but on the node's network, so it reaches whatever listens on the node,
  its loopback included. With tokens each unit runs as its own user, which separates units from each
  other, but see below.
- With docker, the job's Slurm user is in the `docker` group, which can take over the node. With
  tokens, that is every user who creates a unit. Rootless podman does not grant this.
- A unit's environment holds the database and object-store credentials, the owner's token, and
  `AUTH_JWT_SECRET`, the key that signs every user's Texera token. Anyone who can read it, which
  includes the job's Slurm user and, through `docker inspect`, the `docker` group, can forge a token
  for any user, including an administrator. With tokens, that means every user who creates a unit,
  through their own Slurm account, without needing a UDF. It is also stored in slurmctld's
  `StateSaveLocation` while the job exists, and in the accounting database if `AccountingStoreFlags`
  includes `job_env`.
- A unit trusts the identity headers the gateway sets, and a pod is only reachable from inside the
  cluster. Port 8085 on a Slurm node must likewise be firewalled so that only the gateway reaches it,
  or anyone who can reach it can act as any user.
