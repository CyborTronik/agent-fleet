# Deploy on Nomad (the `nomad` runtime profile)

The job spec, configuration and procedure for running Agent Fleet workspaces on a generic
HashiCorp Nomad cluster. A workspace is one Nomad job at Count 0 or 1; the Control Plane
reaches it by an address it chose itself, so the cluster needs **neither Consul nor a CNI
plugin**.

The decisions and what they cost are in
[ADR 0150](https://github.com/k-k1/agent-fleet/blob/main/docs/decisions/0150-nomad-runtime.md),
which records the three measurements this target is built on.

## What the cluster needs

- A Nomad server and at least one client whose `docker` driver is healthy. `raw_exec` works
  too but runs the workspace as a process on the host, which is not the isolation the other
  profiles promise.
- Nothing else. A `service` block would add a Consul constraint and block the evaluation on
  a cluster without Consul, so the adapter writes none.
- A port range nothing else uses: `AF_NOMAD_PORT_MIN`..`AF_NOMAD_PORT_MAX`. The adapter reads
  the jobs to find which ports are taken, and a port held by a job that is *not* an
  Agent Fleet job is invisible to it.
- For `AF_NOMAD_VOLUME_MODE=bind`, the Docker daemon's `volumes` plugin option enabled on
  every client (`plugin "docker" { config { volumes { enabled = true } } }`). Without it the
  container driver refuses a host bind mount with "volumes are not enabled".

## What the Control Plane needs

```sh
AF_RUNTIME=nomad
AF_NOMAD_ADDR=http://nomad.internal:4646
AF_NOMAD_TOKEN=…                      # or NOMAD_TOKEN
AF_NOMAD_NAMESPACE=default            # the namespace every workspace job goes in
AF_NOMAD_DATACENTERS=dc1              # comma separated; Nomad refuses a job with none
AF_NOMAD_WORKSPACE_IMAGE=registry.example.com/af/workspace:v1
AF_NOMAD_JOB_PREFIX=af-ws
AF_NOMAD_PORT_MIN=20000
AF_NOMAD_PORT_MAX=29999
AF_NOMAD_DATA_ROOT=/var/lib/agent-fleet
AF_NOMAD_NETWORK=host               # bridge on a cluster with a CNI plugin; host without one
```

The rest have defaults and are worth reading in `control-plane/internal/runtime/runtime_nomad.go`:
`AF_NOMAD_DRIVER` (docker), `AF_NOMAD_PIN_IMAGE` (true), `AF_NOMAD_VOLUME_MODE` (bind),
`AF_NOMAD_VOLUME_TYPE` (host), `AF_NOMAD_LAYOUT_DRIVER` (none), `AF_NOMAD_HOME_UID` (1000),
`AF_LLM_HEALTH` (the readiness path of the engine `AF_LLM_URL` names — LiteLLM answers
`/health/liveliness` and closes `/health`, so point it there; readiness also falls back to the
engine's warm path `/models`, which every OpenAI-compatible gateway answers once a model is
loadable), `AF_NOMAD_REGISTRY_VAR` (a Nomad variable holding `registry_user` / `registry_pass`, read at
every start — the preferred home, see below), `AF_NOMAD_REGISTRY_USER` /
`AF_NOMAD_REGISTRY_PASS` (the same pair from the environment, used only when the variable is
absent), `AF_NOMAD_REGISTRY_SERVER` (defaults to the image's host),
`AF_NOMAD_NODE_ADDRESS` (override for a cluster whose nodes advertise an address the Control
Plane cannot dial), `AF_NOMAD_NODE_EXCLUDE` (comma-separated node names the scheduler must
never place a workspace on), `AF_NOMAD_CPU_MHZ`, `AF_NOMAD_MEMORY_MB`, `AF_NOMAD_EPHEMERAL_DISK_MB`.

Every refusal names the variable that caused it, so a boot failure is diagnosable from the
log line alone.

## When the workspace is running but the Agent never answers

The entrypoint prepares the workspace before it starts the Agent, and every preparation step
talks to the internet. On a node whose egress drops packets instead of refusing them those
steps retry on their own clock and the Agent can stay silent for a very long time while Nomad
still reports the allocation `running`. Two wall-clock budgets keep the bind independent of
that network: `AF_BOOT_INSTALL_BUDGET_SEC` (default 240) for the agent CLIs, and
`AF_START_NET_BUDGET_SEC` (default 180) for the toolchain installs, `claude update` and the
arch-repair reinstall; `0` lifts either. A step that runs out of budget logs a WARN and is
retried on the next start, so nothing is lost but time. The whole preparation also runs as a
child under `AF_START_PREP_BUDGET_SEC` (default 300, `0` lifts) and hands its environment to
the Agent through `~/.local/share/agent-fleet/start-env.sh`, so even a preparation step that
blocks forever cannot keep the Agent from answering — the Agent starts with whatever the
preparation finished, and the next start retries the rest.

Each start writes its own output to `~/.local/share/agent-fleet/start.log`, with the previous
start kept as `start.prev.log`; once the Agent answers, read those files from the Console's
file view instead of reaching for `docker logs` on the node. Set both budgets to `0` only on a
cluster whose egress you control.

## A workspace that never starts: check the image pull first

The Nomad docker driver presents no registry credentials, so a private workspace image can
only be pulled when the task carries auth. With `AF_NOMAD_REGISTRY_USER`/`_PASS` set the
adapter writes the driver's `auth` block and every node pulls the image itself; without them
the image has to be present already, and a node that lost it (a prune, a fresh cache, a new
node) fails the start with `error from registry: unauthorized` in the allocation's task
events. Read the events, not the Console: `nomad alloc status <id>` shows the driver's own
message, and the workspace job is `<AF_NOMAD_JOB_PREFIX>-<workspace name>`.

## Which network a workspace gets

`AF_NOMAD_NETWORK` decides how the Control Plane reaches the Agent, and the cluster decides
which value is the right one.

**`bridge` (the default)** gives the workspace its own network namespace. The Agent listens
on 7700 inside it and the cluster maps the port the Control Plane chose onto that. This is
the mode a cluster with a **CNI plugin** runs.

**`host`** is the mode for a cluster **without** one. Such a cluster has no portmap to honour
the reservation with, so the mapping is never created: the workspace starts, reports running,
and never answers, because the port the Control Plane dials has nothing behind it. There the
task runs on the node's network and the Agent binds the chosen port itself.

The default is `bridge` because that is what the adapter was built and measured against, and
because it is the mode that keeps a workspace off the node's own ports. **Check your cluster
before you deploy**: if every Docker job on it sets `network_mode = "host"`, it has no CNI
plugin and you need `host` here too. A wrong value is not a crash — it is a workspace that
looks healthy and does not answer.

`AF_NOMAD_NODE_ADDRESS` matters more in `host` mode than in `bridge` mode. The Control Plane
dials the node's address directly, so a node that advertises an address the Control Plane
cannot reach needs the override.

## The two storage modes

**`bind` (the default)** mounts three directories of the node's disk —
`<data root>/<job id>-home`, `-state`, `-keep` — into the container at `/home/dev`,
`/var/lib/af/claude` and `/var/lib/af/keep`. Docker creates a missing source as root and the
workspace image ends with `USER dev`, so without help the agent starts and cannot write its
own home. `AF_NOMAD_LAYOUT_DRIVER=raw_exec` (or any driver whose client runs as root) adds a
`prestart` task that creates the directories and chowns them to `AF_NOMAD_HOME_UID`. The
default is `none` because the chown needs a root client and an operator whose storage already
owns the directory does not want a root task on every node.

**`nomad`** asks the cluster for three volumes instead, and mounts them. What provisioner
answers, and whether a `host` volume has to be registered into the client first, is the
operator's cluster's question; `AF_NOMAD_VOLUME_SOURCE` names the prefix each volume is built
from.

In both modes the home outlives the job. `Destroy workspace` removes the job and returns the
names of the areas it could not remove, so the audit log records what survived.

## The acceptance run

This target has been built and its tests pass, but it has not been run against a live Nomad
cluster. Before calling a deployment production, run this on the cluster itself:

1. `AF_RUNTIME=nomad` with the configuration above against the cluster, and confirm the
   Control Plane logs `runtime=nomad addr=… image=… driver=docker volumeMode=bind`.
2. Start one workspace. Confirm in the cluster that a job appeared at Count 1, that its
   evaluation is **not** blocked, and that the allocation reaches `running`.
3. Confirm the Control Plane's workspace list shows the workspace `running` and that its
   address is the node's address and the port the job's `Meta` records — not the loopback
   fallback. A loopback address means the node advertises an address the Control Plane cannot
   dial; set `AF_NOMAD_NODE_ADDRESS`. A node whose firewall drops the workspace port range is
   worse than an unadvertised address: the allocation runs and nothing answers it. Exclude that
   node with `AF_NOMAD_NODE_EXCLUDE` so the scheduler places workspaces only where the Control
   Plane can reach them.
4. Open a terminal in the workspace and confirm the agent answers.
5. Stop it and confirm the job reads Count 0 and the allocation goes down. A stop issued
   while the job is still placing takes a few seconds longer than the same stop on a settled
   job: Nomad refuses the scale with `job scaling blocked due to active deployment` until the
   deployment settles, and the Control Plane retries inside its stop budget. Confirm a start
   immediately afterwards is refused while any allocation is still up, and succeeds once it
   has settled.
6. Restart twice and confirm the job keeps the same port both times.
7. With `AF_NOMAD_LAYOUT_DRIVER` set, confirm the `home-layout` task runs before the agent
   and that the agent can write `/home/dev`.
8. Run `Destroy workspace` and confirm the audit log names the three areas that survived.

## Known gaps

- The per-start environment, including `AGENT_TOKEN` and the DEK, travels in the task's `Env`
  and is readable from the job spec by anyone the cluster's ACLs let read jobs. Nomad has no
  object equivalent to a Kubernetes Secret. An operator who needs the stronger guarantee
  should not use this profile.
- The port range is a deployment-wide resource shared by reading the jobs. It does not see
  ports held by jobs that are not Agent Fleet jobs.
- `ResizeHome` is not claimed: the home's size is what the cluster's storage provides, and
  the Console shows the number without offering to change it.
- Home operations (member Recreate, administrator Clean home, offboarding) are not claimed,
  so the Console does not offer them on this profile.
