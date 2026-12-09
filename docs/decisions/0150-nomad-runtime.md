# 0150. Agent Fleet runs on a generic HashiCorp Nomad cluster as a `nomad` runtime profile, with the workspace reached by an address the Control Plane chose

English | [日本語](0150-nomad-runtime.ja.md)

- Status: **proposed**. The adapter is built and its tests pass; nothing has been run against
  a live Nomad cluster yet, and the profile is therefore not yet marked verified anywhere.
  Measurements quoted below were taken against a Nomad 2.1.1 development agent on the
  developer's machine, which is not a production cluster.
- Tracking: none yet — see `deploy/nomad/README.md` for what a live acceptance run needs.
- Reopens: nothing. This adds a profile; it changes no existing one.
- Related: [0106](0106-kubernetes-runtime.md) (the kubernetes profile, and the rule that a
  new substrate is a new profile) / [0045](0045-ec2-persistent-workspace.md) (decision 10-1:
  a new substrate is a new profile) / [0104](0104-long-lived-member-workspace.md) (why a
  workspace has a persistent home) /
  [docs/build/21](../build/21-add-a-deploy-target.md) (what a target must provide)

## Context

### The demand

A deployment whose platform is Nomad rather than Kubernetes asked for Agent Fleet on it. The
shape of the request is the same one [0106](0106-kubernetes-runtime.md) records: the obstacle
is not Agent Fleet's core, it is that every existing target speaks one vendor's control
plane. A Nomad cluster already schedules long-running containers, already has the ACLs, the
namespaces and the observability the operator wants, and already has a place where a
workspace's lifecycle belongs.

### What the core asks of a target

`docs/build/21` reduces a target to five things: a profile in `runtime.NewFactory`, an
adapter, the optional capabilities it claims, a tree under `deploy/`, and a way to ship it.
Everything target-specific lives behind the `Runtime` port; the rest of the Control Plane
does not know which scheduler is underneath. That is what makes a second scheduler a new
file rather than a change to the core.

### What Nomad does not give the adapter

Six facts about the Nomad HTTP API shaped every decision below. All six were measured
against a Nomad 2.1.1 development agent, not read from a document:

1. **A `service` block blocks placement where there is no Consul.** Adding one makes Nomad
   attach a Consul constraint to the allocation. On a cluster without Consul the evaluation
   comes back blocked, and the filter is reported as
   `${attr.consul.version} semver >= 1.8.0`. The allocation never places.
2. **The API does not report the port of a dynamic allocation.** `GET /v1/allocation/<id>`
   carries no port: `NetworkStatus` is empty and `AllocatedResources.Networks` is null. On
   the same agent a `volume { type = "host" }` request is filtered with "missing compatible
   host volumes", and `GET /v1/host-volumes` is not served at all (404) — host volumes have
   to be configured into the client before a job can ask for one.
3. **A `count = 0` job reads back as `Status: "dead"`.** Nomad's word for stopped and
   Agent Fleet's word for stopped are not the same word, and the adapter is the only place
   that knows to translate.
4. **The allocation list carries no `Job`.** `GET /v1/job/<id>/allocations` answers with list
   stubs that have no `Job` key at all; `GET /v1/allocation/<id>` is the only place the
   generation is readable. A gate written against the stub reads a field that is not there,
   skips every allocation, and `State` never leaves `starting`.
5. **A scale is refused while a deployment settles, and nothing says so.** About eleven
   seconds after a job starts placing allocations,
   `PUT /v1/job/<id>/scale` answers `400 job scaling blocked due to active deployment` on
   every attempt. Through that window `GET /v1/job/<id>` still reports `"Deployments": []`
   and `Status: running`, the job's allocations never change, and its evaluations are only
   `complete` and `pending`. The same scale against a job that has placed nothing yet is
   accepted at once, so the refusal is a property of the settling, not of the endpoint.
6. **A successful reply is larger than a failed one.** Nomad's error bodies are short, but
   the cluster-wide allocation list measured 78 KiB. A read bound sized for the errors cuts
   the success off mid-document, and what comes back is not a refusal but
   `unexpected end of JSON input`.

## Decision

### 1. A new profile, `nomad`

`AF_RUNTIME=nomad`. Not a variant of `kubernetes`: a new substrate is a new profile
([0045](0045-ec2-persistent-workspace.md) decision 10-1), and the two share nothing but the
image. `runtime.NewFactory` gains one case and the unknown-profile error gains one name, so
`scripts/docs-check.py` derives the new row of `guide/ref/deploy-targets.md` from the code
rather than from a human remembering.

### 2. Hand-written JSON types and a stdlib client

`control-plane/internal/runtime/runtime_nomad_types.go` and
`runtime_nomad_client.go`, in the shape `runtime_kubernetes_types.go` and
`runtime_kubernetes_client.go` are in: no HashiCorp SDK, no code generation, only the fields
the adapter writes or reads. The Kubernetes adapter dropped `client-go` for the same reason
and the measurement that justified it is in [0106](0106-kubernetes-runtime.md). A missing
field is a field the adapter drops from what it sends and ignores in what it reads, so every
write is a whole-job register of an object the adapter owns and never a read-modify-write of
a job somebody else may have edited.

The client keeps two read bounds, not one: 4 KiB on a failed call's body and 8 MiB on a
successful payload, with an error past the second rather than a truncation. Fact 6 is why
the second exists — the bound that serves Nomad's errors is two orders of magnitude below
what a cluster's allocation list measures at.

### 3. One job per workspace, and `Count` is the stopped state

A workspace is a job at Count 0 or 1 with one task group and one task. Every object is found
by a deterministic job id, so a restarted or second Control Plane recovers everything from
the cluster and the adapter keeps nothing but the boot phase and the resolved endpoint in
the process.

`Start` requires the settled stop of the previous run before it writes Count 1, and refuses
while an allocation of that job is still up. `Stop` scales the group to 0 through
`PUT /v1/job/<id>/scale` rather than re-registering the job: the spec a `Start` wrote belongs
to that `Start`, and a `Stop` that rewrote it would race another Control Plane's `Start` over
the environment. A `Stop` whose allocation never goes down returns an error rather than
reporting a success the workspace did not earn.

That scale is retried inside `Stop`'s own budget. Fact 5 is the reason: a job whose placement
has just begun refuses it for about eleven seconds, and since nothing observable marks the
window closing, a client that gave up on the first refusal left every workspace it stopped
unable to be stopped.

The start generation is recorded in the job's own `Meta`
(`agent-fleet.io/start-generation`), and `State` only counts an allocation whose generation
matches. That is what keeps an agent of the start before from passing for the agent of the
start now, on the same rule as the Kubernetes adapter's pod annotation.

Every gate that reads a placement reads the full allocation, never the list stub, in the same
order everywhere: fetch the allocation, check the task is running, then compare the
generation. Fact 4 is why. `State`, `Endpoint` and the held-address set all go through it, so
a change to one does not leave the other two gating on a field that is absent.

### 4. No `service` block

The workspace is reached by address, not by service discovery. The Control Plane dials the
node's address and the port the workspace holds; `Runtime.Endpoint` resolves both from the
running allocation and the node. This is the one decision made by a measurement rather than
by a preference, and it is the reason the adapter works on a cluster that has no Consul at
all — which is most of them.

### 5. A bridge network, and a port the Control Plane chooses

The group's network is a bridge carrying one reserved port: the port the Control Plane
chooses, mapped with `to` onto `nomadAgentPort`, the port the Agent listens on. The Control
Plane picks the host port from `AF_NOMAD_PORT_MIN`..`AF_NOMAD_PORT_MAX`, and records it in
the job's `Meta` (`agent-fleet.io/port`) so a second Control Plane finds it there rather
than in its memory. The used set comes from one
`GET /v1/jobs?prefix=<jobPrefix>&meta=true`, so two Control Planes pick the same way and
neither has to remember anything.

The mapping is the whole point of the chosen port, and the reason this is a bridge and not
`mode = "host"`. The Agent's listener is fixed at `nomadAgentPort` — the same number every
other target uses — so under the host network the Agent would bind that port on the node
itself: the port the Control Plane dials would have nothing behind it, and a second
workspace placed on the same node would collide with the first on 7700. Every other adapter
reaches the Agent through a mapping onto 7700 as well (a published port, a Service's
targetPort, a task definition's containerPort); this one maps with `to`.

A restart keeps the port its job already holds, so the range does not walk upwards with every
restart. A full range is an error that says so, not a port the cluster will refuse later.

`AF_NOMAD_NETWORK=host` is the other cluster: one with no CNI plugin. Such a cluster has no
portmap to honour the reservation with, so the mapping above is never created and the port
the Control Plane dials has nothing behind it — a workspace starts, reports running, and
never answers. There the task sets `network_mode = "host"`, reserves no port, and the Agent
binds the chosen port itself through `AGENT_ADDR`, which the adapter sets after the
operator's `WS_ENV` is merged so that no workspace can be pointed somewhere the Control
Plane is not dialing. Two workspaces on one node stay apart because the Control Plane never
gives them the same port, which is the property the bridge's namespace was carrying.

### 6. The per-start environment travels in the task's `Env`, and that is a known gap

`AGENT_TOKEN` and the DEK go in the task's `Env`, which is readable from the job spec by
anyone the cluster's ACLs let read jobs. **Nomad has no object equivalent to a Kubernetes
Secret**, and the adapter does not pretend otherwise: the mitigation is namespace and ACL
isolation, and this ADR records the gap instead of hiding it behind a comment in the code.
An operator who needs the stronger guarantee should not use this profile.

The fixed settings (`CLAUDE_CONFIG_DIR`, `AF_WS_KEEP`, `AGENT_STOP_GRACE_SEC`) are written
after the operator's `WS_ENV` and cannot be moved by it, as on every adapter.

### 7. The home outlives the job, and `Destroy` says so

In the bind-mount mode the home, the state and the keep area are directories of the node's
disk under `AF_NOMAD_DATA_ROOT`; in `AF_NOMAD_VOLUME_MODE=nomad` they are volumes the
cluster's storage owns. Either way the Control Plane cannot remove them, and `Destroy`
returns their names so the audit log records what survived rather than reading as though
everything were gone.

### 8. The layout task is a prestart sidecar, not a shell in front of the agent

Docker creates a missing bind-mount source as root, and the workspace image ends with
`USER dev`, so without help the agent starts and cannot write its own home.
`AF_NOMAD_LAYOUT_DRIVER` turns on a second task with `lifecycle { hook = "prestart" }` that
creates the directories and chowns them to `AF_NOMAD_HOME_UID`. It is a task of its own
because Nomad signals the agent's PID directly: a shell in front of it would have to forward
SIGTERM for the two-stage stop to mean anything. The default is `none`, because the chown
needs a client running as root and an operator whose storage already owns the directory does
not want a root task on every node.

### 9. The two-stage stop is Nomad's, with the same numbers

`KillTimeout` is `AF_STOP_GRACE_SEC` and `KillSignal` is `SIGTERM`, so Nomad sends the
signal, waits the deployment's grace, and only then kills — the same shape as the Kubernetes
adapter's `terminationGracePeriodSeconds`. The agent is told `AGENT_STOP_GRACE_SEC`, the
grace less the margin it gets to wind its panes down.

A crashed agent is restarted, and killing a workspace because its agent fell over is not this
adapter's call. Nomad offers two levers and only one of them is unlimited, so the adapter
states the one that carries the guarantee. The **restart** policy restarts a task in place
and is bounded: `mode = "delay"` with `attempts = 0` is refused at registration as ambiguous,
and `attempts = 0` under `mode = "fail"` means no restarts at all, so there is no "restart
forever" to ask for and Nomad's own default is left to stand. The **reschedule** policy is
the unlimited one — a task that exhausts its restarts is replaced by a fresh allocation
rather than left failed — and the adapter writes `Unlimited` into the job instead of resting
it on a default that could change.

### 10. `AF_NOMAD_NODE_EXCLUDE` keeps workspaces off nodes the Control Plane cannot dial

A placement runs an agent the Control Plane dials at the address the node advertises plus the
port the job records. A node whose firewall drops that port range produces a workspace that is
running and unreachable, which reads as a dead workspace rather than as a placement the
deployment never wanted. `AF_NOMAD_NODE_EXCLUDE` is a comma-separated list of node names that
becomes one `${node.unique.name} !=` constraint per name on every workspace job: Nomad 2.x
dropped the `in`/`not_in` operands, so a set is spelled as one `!=` per member (measured against
2.1.1's own validation, which answers "Unknown constraint type \"not_in\""). Measured 2026-12-08:
on one node of a five-node cluster, SYNs to the workspace port range timed out while every other
node answered with RST in about 6 ms — the agent was up and undialable.

### 11. A silent workspace binds: every pre-exec network step is budgeted

The image's entrypoint prepares the workspace — agent CLIs, toolchains, arch repair — before
it `exec`s the Agent, and every one of those steps talks to the internet. On a node whose
egress drops SYNs instead of refusing them, each step retries on its own clock, so the sum is
unbounded even when each step looks reasonable: measured 2026-12-08, an allocation stayed
`running` for 20+ minutes without ever binding `:20000`, and the Control Plane reported a dead
relay while Nomad considered the workspace healthy. Two wall-clock budgets close it, both
liftable with `0`: `AF_BOOT_INSTALL_BUDGET_SEC` (default 240) for the CLI boot-install, and
`AF_START_NET_BUDGET_SEC` (default 180) shared by the toolchain installs, `claude update` and
the arch-repair reinstall pass. An over-budget step logs a WARN and leaves its absence behind,
so the next start retries it; the Agent binds regardless.

Per-step budgets alone are not a guarantee, and the same measurement showed why: the workspace
stayed silent across four images while the same image bound in under 90 s locally, so the
blocking step was something no budget had been written for. Preparation therefore runs as a
*child* under `AF_START_PREP_BUDGET_SEC` (default 300, `0` lifts) and hands its environment —
`PATH`, `JAVA_HOME`, `GOROOT`, `TZ` — back through `start-env.sh`, which the parent sources
before it `exec`s the Agent. A step that blocks forever then costs one environment on one
start, never the workspace: the deadline is enforced from outside the shell that is blocked
inside it. This is the rule that matters in review — nothing in the preparation may be needed
for the Agent to answer `/healthz`. The start's output is also kept as
`~/.local/share/agent-fleet/start.log` (one previous start beside it) because `docker logs` on
a client node is exactly what this deployment's operator cannot reach. `make workspace-tests`
fails if a new pre-exec network call arrives without a cap.

### 12. A start that cannot converge re-submits the job

`State()` is derived from the cluster, so two situations read as `starting` for ever: the
scheduler refuses the placement, and the allocation failed and Nomad will not retry it. Both
are permanent, and both used to swallow the recovery — the Control Plane's start handler
answers `starting` without doing anything (a launch is normally converging), and `Start`
itself returned without writing the job because the job already had a `Count`. Measured
2026-12-09: a workspace whose image pull had failed once could not be started from the Console
or the API until its Nomad job was purged by hand.

The adapter answers `NeedsResubmit` (`runtime.StartNeedsResubmit`) for exactly those two: the
newest evaluation says `blocked`, or the newest allocation is `failed`. A converging start —
pending or running allocations — is still left alone. A resubmit bumps the start generation,
which is also what makes `State()` ignore the allocations of the attempt before.

### 13. The workspace job carries the registry's credentials

The docker driver pulls a task's image through the node's daemon and presents no registry
credentials of its own, so a private image only starts where it is already present. That holds
until something removes it — a prune, a reboot with a fresh cache, a node added later, a job
purged and re-submitted — and then the workspace fails with `error from registry: unauthorized`
while every other part of the deployment is healthy (measured 2026-12-09: a purged-and-restarted
workspace never started, and the task state said exactly that). A pre-pull step cannot cover it,
because it runs on a deploy, not on a start.

The driver's task config does accept an `auth` block (`username`, `password`,
`server_address`, verified in 2.1.1's own `drivers/docker/config.go`), so the adapter writes one
whenever `AF_NOMAD_REGISTRY_USER` and `AF_NOMAD_REGISTRY_PASS` are set, defaulting the server to
the image's own host. Half a credential is a boot error rather than a warning: it would silently
fall back to the unauthenticated pull this removes. With both unset nothing is written, which
keeps a public registry and a pre-pulled image working.

The pair is read from a Nomad variable (`AF_NOMAD_REGISTRY_VAR`) at every start rather than from
the job's environment: the environment only reaches a task through the job's `secret` block, and
Nomad renders a missing key there as the literal `${secret.…}` instead of failing — measured
2026-12-09, which is how a workspace ended up trying to authenticate as a placeholder string. A
variable read at start also picks up a rotation without a redeploy, and a miss is a log line
instead of a silent wrong value. The environment pair stays as the fallback.

The cost is that the credential is visible to anyone who can read jobs, the same exposure as the
Control Plane's Nomad token in decision 6; a deployment that cannot accept it should keep the
pre-pull and accept that a node can lose the image.

### 14. The engine's readiness is asked on more than `/health`

`AF_LLM_URL` makes the deployment's chat engine a row of the engine table, and the gateway asks
that row whether it is up before every call. `/health` is llama.cpp's; a gateway that is not one
may not serve it at all — LiteLLM answers `/health/liveliness` and `/health/readiness` and closes
`/health` — so the row read as "not answering" on every call while it was serving requests the
whole time, and every session got `engine_unavailable` ("the fleet's own inference engine did not
come up in time") for a model that was healthy. Measured 2026-12-09 on this cluster: the engine
answered `/v1/chat/completions` directly, the workspace's session could not, and 26 identical
wake failures were in the Control Plane's log.

Readiness is now asked on the declared health path **and** on the row's warm path when the two
differ; `AF_LLM_HEALTH` names the first explicitly. The warm path is the better question anyway:
it answers only once the engine holds a model a call can name, and it is what this deployment
sets to `/models`.

## Consequences

- A Nomad cluster with a Docker-capable client runs Agent Fleet workspaces with no Consul
  and no CNI plugin. That is the whole point, and it is what the tests pin.
- The port range is a deployment-wide resource. Two Control Planes share it correctly
  because they both read the jobs, but a port held by a job that is *not* an Agent Fleet job
  is not seen, and the cluster will refuse the placement. `AF_NOMAD_PORT_MIN`..`MAX` should
  be a range nothing else uses.
- The environment is visible to anyone who can read jobs. Recorded in decision 6.
- `ResizeHome` is not claimed: the home's size is what the cluster's storage provides, and
  the Console shows the number without offering to change it.
- The browser pane is not withheld. The adapter runs the same image with the docker driver's
  defaults, which is what `docker` does; whether a sandboxed Chromium starts on a given
  cluster is the operator's, and no live cluster has verified it.

## Out of scope

- **Consul service registration.** The `service` block is not written (decision 4). An
  operator who wants the workspace in their service mesh can add a Consul-registered
  sidecar; the adapter will not.
- **Nomad Auto Opscale.** The workspace's Count is the Control Plane's answer to "is this
  running", and an autoscaler that moves it would make `State` a lie.
- **CSI volumes verified live.** `AF_NOMAD_VOLUME_MODE=nomad` asks for a volume and mounts
  it; what provisioner answers, and whether a host volume needs registering into the client
  first, is a question for the operator's cluster. The bind-mount mode is the one that has
  been measured.
- **Federation, multi-region, and multiple datacenters per workspace.** `AF_NOMAD_DATACENTERS`
  names the datacenters a job may run in; it does not make a workspace follow its member.
- **A Helm chart or a Nomad Variables wrapper.** `deploy/nomad/` is a job spec, a runbook
  and the configuration the Control Plane needs. Packaging is a later decision.
