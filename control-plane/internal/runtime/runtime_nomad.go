// runtime_nomad.go — the `nomad` Runtime adapter: one Nomad job per workspace on a
// generic HashiCorp Nomad cluster, in the same shape as the `kubernetes` profile's
// StatefulSet (docs/build/21 §21.1).
//
// A workspace is a job at Count 0 or 1 with one task group and one task running the same
// workspace image every other target runs. Every object is found by a deterministic job id,
// so a restarted or second Control Plane recovers everything from the cluster; the adapter
// keeps nothing but the boot phase and the resolved endpoint in the process.
//
// Three choices make it work on a cluster that has neither Consul nor a CNI plugin:
//
//   - No `service` block. Registering one makes Nomad add a Consul constraint to the
//     allocation, and on a cluster without Consul the evaluation comes back blocked on a
//     Consul version filter, so the workspace never places (measured: a job with a service
//     block is filtered with "${attr.consul.version} semver >= 1.8.0"). The CP reaches the
//     agent by address instead — Endpoint.
//   - The host network with a port the CP chooses (`network { mode = "host" }` and a static
//     port), because the HTTP API does not report the port a dynamic allocation was given:
//     GET /v1/allocation/<id> carries no port, and on a cluster without a CNI plugin it
//     carries no address either. A static port is the CP's to pick, and it records the
//     choice in the job's own Meta so a second Control Plane finds it there rather than in
//     its memory.
//   - Count, not Job.Stop, is the stopped state. Nomad calls a job at Count 0 "dead"; the
//     CP calls it "stopped". Start requires the previous stop to have settled before it
//     writes Count 1, the same rule the StatefulSet's generation test enforces.
//
// The CP never deregisters a job it did not create, and never force-stops an allocation:
// freeing the name without proof that the agent is dead could run two agents on one home.
//
// The per-start environment, including AGENT_TOKEN and the DEK, travels in the task's Env
// and is therefore readable from the job spec by anyone the cluster's ACLs let read jobs.
// Nomad has no object equivalent to a Kubernetes Secret; the mitigation is namespace and
// ACL isolation, and it is recorded as a known gap in docs/decisions/0150 decision 6.
package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// nomadAgentPort is the port the workspace agent listens on, the same number every
	// other adapter uses (kubeAgentPort). The host port a workspace is reached on is chosen
	// per workspace and is not this.
	nomadAgentPort = 7700
	nomadGroup     = "agent"
	nomadTaskName  = "agent"
	nomadPortLabel = "agent"

	// The job's own Meta is where the adapter keeps what a second Control Plane has to be
	// able to read back: the workspace it belongs to, the port it holds, and the generation
	// of the start that wrote it.
	nomadMetaWorkspace  = "agent-fleet.io/workspace"
	nomadMetaMembership = "agent-fleet.io/membership"
	nomadMetaPort       = "agent-fleet.io/port"
	nomadMetaStartGen   = "agent-fleet.io/start-generation"
	nomadMetaImage      = "agent-fleet.io/image"

	nomadHomePath  = "/home/dev"
	nomadStatePath = "/var/lib/af/claude"
	nomadKeepPath  = "/var/lib/af/keep"
	// nomadDevUID is the image's dev user and group (workspace/Dockerfile, USER dev).
	nomadDevUID = 1000

	nomadDefaultJobPrefix   = "af-ws"
	nomadDefaultDriver      = "docker"
	nomadDefaultDataRoot    = "/var/lib/agent-fleet"
	nomadDefaultHomeGiB     = 50
	nomadDefaultEphemeralMB = 5000
	nomadDefaultPortMin     = 20000
	nomadDefaultPortMax     = 29999
	// nomadDefaultRescheduleDelay is the first backoff step of the reschedule policy the
	// adapter states. Nomad's own default for a service job; the adapter writes it down
	// rather than inheriting it, for the reason at the Reschedule block in buildJob.
	nomadDefaultRescheduleDelay = 30 * time.Second
	// nomadStopMargin is what Stop waits beyond the stop grace before it gives up, as on
	// every adapter: Nomad sends the signal, the agent winds down inside its own grace, and
	// Nomad's kill is what is left to wait for.
	nomadStopMargin = 15 * time.Second

	// nomadLayoutTask is the prestart sidecar of the bind-mount mode. It has to be a
	// separate task and not a shell in front of the agent: Nomad signals the agent's PID
	// directly, and a shell that does not forward SIGTERM would eat the two-stage stop.
	nomadLayoutTask = "home-layout"
	// nomadLayoutDriverNone turns the layout task off, for a cluster whose storage already
	// owns the directory with the right owner.
	nomadLayoutDriverNone = "none"

	// nomadVolumeHome/State/Keep are the three persistent areas a workspace asks the
	// cluster for when AF_NOMAD_VOLUME_MODE=nomad.
	nomadVolumeHome  = "home"
	nomadVolumeState = "state"
	nomadVolumeKeep  = "keep"
)

// nomadConfig is the deployment-wide placement, read once at boot from AF_NOMAD_*.
type nomadConfig struct {
	// onRelease records a workspace's address before Stop takes it away
	// (Config.OnAddressesReleasing).
	onRelease AddressReleaseHook

	addr      string
	token     string
	namespace string
	// datacenters is AF_NOMAD_DATACENTERS; Nomad refuses a job with none.
	datacenters []string
	nodePool    string
	jobPrefix   string

	image    string // AF_NOMAD_WORKSPACE_IMAGE: a tag; Start pins the digest
	driver   string // the task driver: docker by default
	pinImage bool   // resolve the tag to a digest before registering

	portMin, portMax int

	// volumeMode is "bind" or "nomad". bind mounts a directory of the node's own disk
	// through the task driver; nomad asks the cluster for a volume, the way the Kubernetes
	// profile asks for a claim.
	volumeMode   string
	volumeType   string // "host" or "csi", for volumeMode=nomad
	volumeSource string // the prefix a nomad volume's source is built from
	// layoutDriver creates and owns the bind-mount directories. It needs a client running
	// as root to chown; "none" leaves the directories to the operator.
	layoutDriver string
	// network is "bridge" or "host": whether the workspace gets its own network
	// namespace and a port mapped onto it, or binds the Control Plane's chosen port on
	// the node. See AF_NOMAD_NETWORK.
	network string
	// homeUID is who the home and the state have to be writable by.
	homeUID int

	dataRoot    string
	ephemeralMB int
	cpuMilli    int
	memoryMB    int

	// nodeAddress overrides the host Endpoint is built from, for a cluster whose nodes
	// advertise an address the CP cannot dial.
	nodeAddress string
	// nodeExclude is AF_NOMAD_NODE_EXCLUDE: node names the scheduler must never place a
	// workspace on, as a `node.name not in` constraint. For a node whose firewall drops
	// the workspace port range, a placement there would run an agent the Control Plane
	// can never dial (measured 2026-12-08: SYNs to the port range timed out on one node
	// while every other node answered with RST, so the agent was up and unreachable).
	nodeExclude []string

	// registryUser/registryPass are AF_NOMAD_REGISTRY_USER / _PASS: credentials for the
	// registry the workspace image lives in. The Nomad docker driver presents no
	// registry auth of its own, so a private image fails the pull with "unauthorized"
	// unless it is already on the node — and an image that a prune, a reboot or a fresh
	// node took away leaves a workspace that cannot start at all. The driver's task
	// config does carry an auth block, which is what these fill in: with it the node
	// pulls the image itself, so no pre-pull step has to run before a workspace start.
	// Measured 2026-12-09: a workspace purged and restarted on a node whose cached image
	// had gone failed with "error from registry: unauthorized" until the credentials
	// travelled with the job.
	registryUser string
	registryPass string
	// registryServer is AF_NOMAD_REGISTRY_SERVER, defaulted to the image's own host.
	registryServer string
	// registryVar is AF_NOMAD_REGISTRY_VAR: a Nomad variable holding the same pair, as
	// registry_user / registry_pass. Preferred over the env pair, because the env one travels
	// through the job's secret block and a missing key there renders as a literal placeholder
	// instead of failing — a silent way to end up with "${secret...}" as a username. The
	// variable is read at Start, where a miss shows up in the log.
	registryVar string

	sessionCmd  string
	templateEnv []string // Config.ExtraEnv: WS_ENV and the egress proxy variables
	// defaultMemBytes is Config.Memory (WS_MEMORY) in bytes; 0 = no default.
	defaultMemBytes int64
}

type nomadFactory struct {
	cfg  *nomadConfig
	c    *nomadClient
	pins imageResolver
	// poll is how often Stop re-reads the cluster while it waits.
	poll time.Duration
	// stopMargin is what Stop waits beyond the stop grace before it gives up.
	stopMargin time.Duration
}

var (
	_ RuntimeFactory = (*nomadFactory)(nil)
	_ Runtime        = (*nomadRuntime)(nil)
	_ TaskCounter    = (*nomadRuntime)(nil)
)

func newNomadFactory(mcfg Config) (RuntimeFactory, error) {
	cfg, err := nomadConfigFromEnv(envOr, mcfg)
	if err != nil {
		return nil, err
	}
	c, err := newNomadClient(cfg.addr, cfg.token, cfg.namespace)
	if err != nil {
		return nil, err
	}
	log.Printf("runtime=nomad addr=%s namespace=%s image=%s driver=%s volumeMode=%s network=%s",
		cfg.addr, cfg.namespace, cfg.image, cfg.driver, cfg.volumeMode, cfg.network)
	return &nomadFactory{
		cfg: cfg,
		c:   c,
		// A registry the CP cannot read anonymously still pulls fine on the node: the
		// driver asks the node's own credentials. Pinning is then best effort.
		pins:       newRegistryClient(nomadRegistryCreds),
		poll:       time.Second,
		stopMargin: nomadStopMargin,
	}, nil
}

// nomadRegistryCreds answers no credentials: the node's container runtime pulls with its
// own, and a Control Plane that could read a private registry is not the reason the node
// could not.
func nomadRegistryCreds(context.Context, string) (string, string, bool) { return "", "", false }

// nomadConfigFromEnv reads AF_NOMAD_* through get (envOr in production). Malformed values
// fail the boot: a port range or a size that silently fell back to a default would place
// workspaces where the operator said they must not go.
func nomadConfigFromEnv(get func(k, def string) string, mcfg Config) (*nomadConfig, error) {
	cfg := &nomadConfig{
		onRelease:    mcfg.OnAddressesReleasing,
		addr:         get("AF_NOMAD_ADDR", nomadDefaultAddr),
		token:        get("AF_NOMAD_TOKEN", get("NOMAD_TOKEN", "")),
		namespace:    get("AF_NOMAD_NAMESPACE", "default"),
		nodePool:     get("AF_NOMAD_NODE_POOL", ""),
		jobPrefix:    strings.TrimSpace(get("AF_NOMAD_JOB_PREFIX", nomadDefaultJobPrefix)),
		image:        get("AF_NOMAD_WORKSPACE_IMAGE", mcfg.Image),
		driver:       get("AF_NOMAD_DRIVER", nomadDefaultDriver),
		pinImage:     envBoolDefault("AF_NOMAD_PIN_IMAGE", true),
		dataRoot:     get("AF_NOMAD_DATA_ROOT", nomadDefaultDataRoot),
		layoutDriver: get("AF_NOMAD_LAYOUT_DRIVER", nomadLayoutDriverNone),
		homeUID:      nomadDevUID,
		nodeAddress:  strings.TrimSpace(get("AF_NOMAD_NODE_ADDRESS", "")),
		nodeExclude:  splitCSV(get("AF_NOMAD_NODE_EXCLUDE", "")),
		registryUser: strings.TrimSpace(get("AF_NOMAD_REGISTRY_USER", "")),
		registryPass: get("AF_NOMAD_REGISTRY_PASS", ""),
		registryVar:  strings.TrimSpace(get("AF_NOMAD_REGISTRY_VAR", "")),
		sessionCmd:   mcfg.SessionCmd,
		templateEnv:  append([]string(nil), mcfg.ExtraEnv...),
	}
	if cfg.image == "" {
		return nil, errors.New("nomad runtime: AF_NOMAD_WORKSPACE_IMAGE is required")
	}
	if _, err := parseImageReference(cfg.image); err != nil {
		return nil, fmt.Errorf("nomad runtime: AF_NOMAD_WORKSPACE_IMAGE: %w", err)
	}
	// The auth block needs a server address; the image's own host is the one that matters,
	// so an operator only names it when the registry answers on a different name than the
	// image reference uses.
	if ref, err := parseImageReference(cfg.image); err == nil && ref.host != "" {
		cfg.registryServer = ref.host
	}
	if v := strings.TrimSpace(get("AF_NOMAD_REGISTRY_SERVER", "")); v != "" {
		cfg.registryServer = v
	}
	// A placeholder that never rendered is not a username: the job's secret block leaves the
	// literal in place when the variable or the key is missing. Treat it as no credential, so
	// the failure is the honest "no auth" one and the variable path below gets its chance.
	if strings.HasPrefix(cfg.registryUser, "${secret.") {
		cfg.registryUser, cfg.registryPass = "", ""
	}
	// Half a credential is a boot error, not a warning: it would silently fall back to the
	// unauthenticated pull this exists to remove.
	if (cfg.registryUser == "") != (cfg.registryPass == "") {
		return nil, errors.New("nomad runtime: AF_NOMAD_REGISTRY_USER and AF_NOMAD_REGISTRY_PASS must be set together")
	}
	cfg.datacenters = splitCSV(get("AF_NOMAD_DATACENTERS", "dc1"))
	if len(cfg.datacenters) == 0 {
		return nil, errors.New("nomad runtime: AF_NOMAD_DATACENTERS must name at least one datacenter")
	}
	if cfg.jobPrefix == "" {
		return nil, errors.New("nomad runtime: AF_NOMAD_JOB_PREFIX must not be empty")
	}
	var err error
	if cfg.portMin, err = positiveInt(get("AF_NOMAD_PORT_MIN", ""), nomadDefaultPortMin); err != nil {
		return nil, fmt.Errorf("nomad runtime: AF_NOMAD_PORT_MIN: %w", err)
	}
	if cfg.portMax, err = positiveInt(get("AF_NOMAD_PORT_MAX", ""), nomadDefaultPortMax); err != nil {
		return nil, fmt.Errorf("nomad runtime: AF_NOMAD_PORT_MAX: %w", err)
	}
	if cfg.portMax < cfg.portMin {
		return nil, fmt.Errorf("nomad runtime: AF_NOMAD_PORT_MAX (%d) is below AF_NOMAD_PORT_MIN (%d)", cfg.portMax, cfg.portMin)
	}
	if cfg.ephemeralMB, err = positiveInt(get("AF_NOMAD_EPHEMERAL_DISK_MB", ""), nomadDefaultEphemeralMB); err != nil {
		return nil, fmt.Errorf("nomad runtime: AF_NOMAD_EPHEMERAL_DISK_MB: %w", err)
	}
	if v := get("AF_NOMAD_CPU_MHZ", ""); v != "" {
		if cfg.cpuMilli, err = strconv.Atoi(v); err != nil || cfg.cpuMilli <= 0 {
			return nil, fmt.Errorf("nomad runtime: AF_NOMAD_CPU_MHZ: want a positive integer, got %q", v)
		}
	}
	if v := get("AF_NOMAD_MEMORY_MB", ""); v != "" {
		if cfg.memoryMB, err = strconv.Atoi(v); err != nil || cfg.memoryMB <= 0 {
			return nil, fmt.Errorf("nomad runtime: AF_NOMAD_MEMORY_MB: want a positive integer, got %q", v)
		}
	}
	if v := get("AF_NOMAD_HOME_UID", ""); v != "" {
		if cfg.homeUID, err = strconv.Atoi(v); err != nil || cfg.homeUID < 0 {
			return nil, fmt.Errorf("nomad runtime: AF_NOMAD_HOME_UID: want a non-negative integer, got %q", v)
		}
	}
	cfg.volumeMode = strings.ToLower(strings.TrimSpace(get("AF_NOMAD_VOLUME_MODE", "bind")))
	switch cfg.volumeMode {
	case "bind", "nomad":
	default:
		return nil, fmt.Errorf("nomad runtime: AF_NOMAD_VOLUME_MODE: want bind or nomad, got %q", cfg.volumeMode)
	}
	cfg.volumeType = strings.ToLower(strings.TrimSpace(get("AF_NOMAD_VOLUME_TYPE", "host")))
	switch cfg.volumeType {
	case "host", "csi":
	default:
		return nil, fmt.Errorf("nomad runtime: AF_NOMAD_VOLUME_TYPE: want host or csi, got %q", cfg.volumeType)
	}
	cfg.volumeSource = strings.TrimSpace(get("AF_NOMAD_VOLUME_SOURCE", ""))
	if cfg.volumeMode == "nomad" && cfg.volumeSource == "" {
		return nil, errors.New("nomad runtime: AF_NOMAD_VOLUME_SOURCE is required when AF_NOMAD_VOLUME_MODE=nomad")
	}
	// bridge reserves a port the cluster maps onto the container's own namespace; host
	// lets the Agent bind the chosen port itself. A cluster with no CNI plugin has no
	// portmap to honour the reservation with, and only host places a reachable Agent.
	cfg.network = strings.ToLower(strings.TrimSpace(get("AF_NOMAD_NETWORK", "bridge")))
	switch cfg.network {
	case "bridge", "host":
	default:
		return nil, fmt.Errorf("nomad runtime: AF_NOMAD_NETWORK: want bridge or host, got %q", cfg.network)
	}
	if mcfg.Memory != "" {
		if cfg.defaultMemBytes, err = parseDockerBytes(mcfg.Memory); err != nil {
			return nil, fmt.Errorf("nomad runtime: WS_MEMORY: %w", err)
		}
	}
	return cfg, nil
}

func (f *nomadFactory) New(ws Workspace, keys SecretKeys, extraEnv []string) Runtime {
	mem := f.cfg.defaultMemBytes
	if ws.MemBytes > 0 {
		mem = ws.MemBytes
	}
	var cpuMilli int64
	if ws.CPUUnits > 0 {
		// Carried in Fargate units (1024 = one vCPU), as on every adapter.
		cpuMilli = max(int64(ws.CPUUnits)*1000/1024, 1)
	} else if f.cfg.cpuMilli > 0 {
		cpuMilli = int64(f.cfg.cpuMilli)
	}
	memMB := f.cfg.memoryMB
	if mem > 0 {
		memMB = int(mem / (1024 * 1024))
	}
	home := nomadDefaultHomeGiB
	if ws.DiskGB > 0 {
		home = ws.DiskGB
	}
	return &nomadRuntime{
		cfg:        f.cfg,
		c:          f.c,
		pins:       f.pins,
		poll:       f.poll,
		stopMargin: f.stopMargin,
		wsName:     ws.ContainerName,
		membership: ws.MembershipID,
		wsID:       ws.ID,
		jobID:      nomadJobID(f.cfg.jobPrefix, ws.ContainerName),
		token:      ws.AgentToken,
		keys:       keys,
		extraEnv:   append([]string(nil), extraEnv...),
		memBytes:   mem,
		cpuMilli:   cpuMilli,
		homeGiB:    home,
		memMB:      memMB,
	}
}

// WorkspaceImage is the configured image, for the banner and version info.
func (f *nomadFactory) WorkspaceImage() string { return f.cfg.image }

// SizingProfile — CPU and memory are the task's resources. The disk axis is the home, which
// the cluster's storage owns and which this adapter cannot grow: it claims no ResizeHome, so
// the Console shows the number and does not offer to change it.
func (f *nomadFactory) SizingProfile() WorkspaceSizing {
	return WorkspaceSizing{
		Runtime: "nomad", CPUEffective: true,
		MemMeaning: MemMeaningLimit, DiskMeaning: DiskMeaningHome,
		DiskDefaultGB: nomadDefaultHomeGiB, DiskGrowOnly: false,
	}
}

// CostProfile — no bill is read on this profile. It is claimed anyway so that version info
// names the runtime instead of falling back to `local` (cost_profile.go).
func (f *nomadFactory) CostProfile() CostProfile { return CostProfile{Runtime: "nomad"} }

// nomadJobID maps the CP's workspace name onto a Nomad job id. A long name keeps a readable
// prefix and gains a hash of the whole, the same rule as kubeObjectName: two names that
// share the prefix stay apart.
func nomadJobID(prefix, name string) string {
	const max = 48
	name = strings.ToLower(name)
	if len(name) <= max {
		return prefix + "-" + name
	}
	sum := sha256.Sum256([]byte(name))
	return prefix + "-" + strings.TrimRight(name[:max-9], "-") + "-" + hex.EncodeToString(sum[:])[:8]
}

// nomadRuntime is one workspace on the nomad profile.
type nomadRuntime struct {
	cfg        *nomadConfig
	c          *nomadClient
	pins       imageResolver
	wsName     string // the CP's name for the workspace (Workspace.ContainerName)
	membership string // for the address-release hook (cfg.onRelease)
	wsID       string
	jobID      string
	token      string
	keys       SecretKeys
	extraEnv   []string
	memBytes   int64
	cpuMilli   int64
	homeGiB    int
	memMB      int
	poll       time.Duration
	stopMargin time.Duration

	// mu guards endpoint and phase, both of which State refreshes and Endpoint and
	// BootPhase read without a context.
	mu       sync.Mutex
	endpoint string
	phase    string
}

func (n *nomadRuntime) Name() string  { return n.wsName }
func (n *nomadRuntime) Token() string { return n.token }

// Endpoint is where the Control Plane dials this workspace's agent.
//
// It is not derivable from the job alone: the workspace holds a port the CP chose, on the
// node Nomad placed it on, and neither is in the job spec. State resolves both and caches
// them, and Start resolves them too, so the common path is a warm cache. A cold one resolves
// here with a short deadline rather than answering a loopback the CP may not share: an
// address that is wrong is a connection refused, and an address that is missing is a
// workspace the CP can never reach.
func (n *nomadRuntime) Endpoint() string {
	n.mu.Lock()
	cached := n.endpoint
	n.mu.Unlock()
	if cached != "" {
		return cached
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if ep, ok := n.resolveEndpoint(ctx); ok {
		return ep
	}
	// Nothing placed yet, or the cluster is not answering. The port is the CP's own choice
	// and is already recorded in the job, so that is the best answer available without a
	// placement; a workspace that never placed is not reachable from anywhere anyway.
	return fmt.Sprintf("http://127.0.0.1:%d", n.configuredPort())
}

// configuredPort is the port this workspace's job holds, read from the cluster. It is only
// ever the fallback of Endpoint, which prefers a resolved address.
func (n *nomadRuntime) configuredPort() int {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	job, err := n.c.job(ctx, n.jobID)
	if err != nil || job == nil {
		return n.cfg.portMin
	}
	if p := jobPort(job); p > 0 {
		return p
	}
	return n.cfg.portMin
}

// resolveEndpoint reads the running allocation and builds the address from it. It reports
// whether it found one; a workspace that is not running has no address to cache.
func (n *nomadRuntime) resolveEndpoint(ctx context.Context) (string, bool) {
	a, ok := n.runningAllocation(ctx)
	if !ok {
		return "", false
	}
	host, port := n.addressOf(ctx, a)
	if host == "" || port <= 0 {
		return "", false
	}
	ep := fmt.Sprintf("http://%s:%d", host, port)
	n.mu.Lock()
	n.endpoint = ep
	n.mu.Unlock()
	return ep, true
}

// addressOf is the host:port a placement can be reached on. The node address comes from the
// node Nomad placed it on, or from AF_NOMAD_NODE_ADDRESS when the cluster's nodes advertise
// an address the CP cannot dial.
func (n *nomadRuntime) addressOf(ctx context.Context, a *nomadAllocation) (string, int) {
	host := n.cfg.nodeAddress
	if host == "" {
		node, err := n.c.node(ctx, a.NodeID)
		if err != nil {
			log.Printf("nomad endpoint: %s: read node %s: %v", n.jobID, a.NodeID, err)
			return "", 0
		}
		host = nodeHost(node)
	}
	if host == "" {
		log.Printf("nomad endpoint: %s: node %s advertises no address the CP can dial", n.jobID, a.NodeID)
		return "", 0
	}
	return host, jobPortOfAllocation(a)
}

// jobPort is the port the job holds, from its Meta or from its reserved port.
func jobPort(j *nomadJob) int {
	if j == nil {
		return 0
	}
	if p, ok := j.Meta[nomadMetaPort]; ok {
		if n, err := strconv.Atoi(p); err == nil && n > 0 {
			return n
		}
	}
	for _, g := range j.TaskGroups {
		for _, nw := range g.Networks {
			for _, rp := range nw.ReservedPorts {
				if rp.Label == nomadPortLabel && rp.Value > 0 {
					return rp.Value
				}
			}
		}
	}
	return 0
}

// jobPortOfAllocation is the port of the job as it was when this allocation was placed.
func jobPortOfAllocation(a *nomadAllocation) int {
	if a == nil || a.Job == nil {
		return 0
	}
	return jobPort(&nomadJob{Meta: a.Job.Meta})
}

// --- State ---

// State reports where the workspace is, from the cluster alone.
//
// `stopped` is Count 0, whether or not an allocation of the earlier start is still going
// down: a stop in progress must never read as `starting`, because the CP's start handler
// returns early on `starting` and the Start of a Recreate would be dropped
// (workspace_handlers.go). So `stopped` does not prove that nothing runs, and the adapter's
// own destructive operations check the settled stop themselves.
func (n *nomadRuntime) State(ctx context.Context) string {
	job, err := n.c.job(ctx, n.jobID)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("nomad state: %s: %v", n.jobID, err)
		}
		return "none"
	}
	if job == nil {
		n.setPhase("")
		return "none"
	}
	if job.Stop || groupCount(job, nomadGroup) == 0 {
		n.setPhase("")
		return "stopped"
	}
	gen := jobMetaGen(job)
	allocs, err := n.c.allocations(ctx, n.jobID, true)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("nomad state: list allocations of %s: %v", n.jobID, err)
		}
		return "starting"
	}
	for i := range allocs {
		stub := &allocs[i]
		if stub.ClientStatus != "running" {
			continue
		}
		// Both gates read the full allocation, never the list stub. Measured against a Nomad
		// agent: GET /v1/job/<id>/allocations answers with list stubs that carry no "Job"
		// key at all, so a generation gate written against the stub skips every allocation
		// and State reports "starting" for a workspace that is up.
		//
		// The generation is what keeps an old agent from passing for the new one: right
		// after Start writes the job, Nomad may not have replaced the earlier allocation
		// yet, and that one belongs to the start before.
		full, err := n.c.allocation(ctx, stub.ID)
		if err != nil || full == nil {
			continue
		}
		if full.Job == nil || full.Job.Meta[nomadMetaStartGen] != gen {
			continue
		}
		if !allocTaskRunning(full) {
			continue
		}
		n.setPhase("")
		if host, port := n.addressOf(ctx, full); host != "" && port > 0 {
			n.mu.Lock()
			n.endpoint = fmt.Sprintf("http://%s:%d", host, port)
			n.mu.Unlock()
		}
		return "running"
	}
	n.notePhase(ctx, allocs)
	return "starting"
}

// placementBlocked reports whether the scheduler is refusing this job right now, i.e. the
// job has a Count and will never get an allocation until someone changes it. Read from the
// job's own evaluations, newest first: Nomad starts a new one per placement attempt, and a
// blocked one stays blocked until a node's resources change.
//
// It is what makes a start able to rescue a workspace: State() is derived from the cluster,
// so a job nobody can place reads as `starting` for ever, and the CP's start handler used to
// treat that as a launch already converging and skip Start.
func (n *nomadRuntime) placementBlocked(ctx context.Context) bool {
	evals, err := n.c.evaluations(ctx, n.jobID)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("nomad state: %s: evaluations: %v", n.jobID, err)
		}
		return false
	}
	// Nomad does not promise an order here (a real cluster answered blocked/complete/
	// complete/complete interleaved by index), so the decision is made on the newest
	// attempt alone: the schedule that matters is the one it just made.
	var newest *nomadEvaluation
	for i := range evals {
		if newest == nil || evals[i].CreateIndex >= newest.CreateIndex {
			newest = &evals[i]
		}
	}
	return newest != nil && newest.Status == "blocked"
}

// NeedsResubmit is runtime.StartNeedsResubmit: true while this workspace's current start
// cannot converge without writing a fresh job — the scheduler refuses the placement, or the
// allocation failed and Nomad will not retry it (its restart policy is exhausted, which is
// what a failed image pull leaves behind). Both read as `starting` from the cluster and
// neither resolves by waiting, so Start has to re-submit for the workspace to be usable
// again. Measured 2026-12-09: a workspace whose pull had failed once stayed unstartable,
// because every Start answered "already converging" and returned.
func (n *nomadRuntime) NeedsResubmit(ctx context.Context) bool {
	if n.placementBlocked(ctx) {
		return true
	}
	allocs, err := n.c.allocations(ctx, n.jobID, true)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("nomad state: %s: allocations: %v", n.jobID, err)
		}
		return false
	}
	// The newest allocation speaks for the current start: an earlier failed one must not make
	// a converging start look dead, and a list stub carries no generation to filter on (Nomad
	// answers these without the embedded job — measured on 2.1.1).
	var newest *nomadAllocationListStub
	for i := range allocs {
		if newest == nil || allocs[i].CreateTime > newest.CreateTime {
			newest = &allocs[i]
		}
	}
	return newest != nil && newest.ClientStatus == "failed"
}

// allocTaskRunning is the half of `running` that keeps a container Nomad has started from
// passing for an agent that is up: the task has to be in Nomad's running state, not merely
// placed.
func allocTaskRunning(a *nomadAllocation) bool {
	if a == nil {
		return false
	}
	ts, ok := a.TaskStates[nomadTaskName]
	return ok && ts != nil && ts.State == "running"
}

// jobMetaGen is the start generation the job carries.
func jobMetaGen(j *nomadJob) string {
	if j == nil {
		return ""
	}
	return j.Meta[nomadMetaStartGen]
}

// groupCount is the Count of the named task group, or of the first one when the job does
// not have it. A job the adapter did not write has one group of its own.
func groupCount(j *nomadJob, name string) int {
	if j == nil {
		return 0
	}
	for _, g := range j.TaskGroups {
		if g == nil {
			continue
		}
		if g.Name == name {
			return g.Count
		}
	}
	if len(j.TaskGroups) > 0 && j.TaskGroups[0] != nil {
		return j.TaskGroups[0].Count
	}
	return 0
}

// setGroupCount writes the Count of the named task group, adding the group when the job the
// adapter is editing has lost it.
func setGroupCount(j *nomadJob, name string, count int) {
	for _, g := range j.TaskGroups {
		if g != nil && g.Name == name {
			g.Count = count
			return
		}
	}
	j.TaskGroups = append(j.TaskGroups, &nomadTaskGroup{Name: name, Count: count})
}

// RunningTasks satisfies TaskCounter: allocations whose workspace task is running, whether
// or not the agent answers. A running agent that has stopped answering is still a task, and
// the CP's start deadline must not stop it; an unreadable answer is an error, which the
// deadline treats as running.
func (n *nomadRuntime) RunningTasks(ctx context.Context) (int, error) {
	allocs, err := n.c.allocations(ctx, n.jobID, true)
	if err != nil {
		return 0, err
	}
	count := 0
	for i := range allocs {
		if allocs[i].ClientStatus != "running" {
			continue
		}
		full, err := n.c.allocation(ctx, allocs[i].ID)
		if err != nil || full == nil {
			continue
		}
		if allocTaskRunning(full) {
			count++
		}
	}
	return count, nil
}

// runningAllocation is the allocation of the job's current start that Nomad reports running.
func (n *nomadRuntime) runningAllocation(ctx context.Context) (*nomadAllocation, bool) {
	job, err := n.c.job(ctx, n.jobID)
	if err != nil || job == nil {
		return nil, false
	}
	gen := jobMetaGen(job)
	allocs, err := n.c.allocations(ctx, n.jobID, true)
	if err != nil {
		return nil, false
	}
	for i := range allocs {
		stub := &allocs[i]
		if stub.ClientStatus != "running" {
			continue
		}
		// Same rule as State: the generation comes off the full allocation, because the
		// list endpoint's stubs carry no job at all (measured against a Nomad agent).
		full, err := n.c.allocation(ctx, stub.ID)
		if err != nil || full == nil || !allocTaskRunning(full) {
			continue
		}
		if full.Job == nil || full.Job.Meta[nomadMetaStartGen] != gen {
			continue
		}
		return full, true
	}
	return nil, false
}

// HeldAddresses satisfies AddressReporter: the one address a running workspace holds, so
// that a workspace started and stopped between two recorder sweeps still leaves a record of
// it (addresses.go). A workspace that is not running holds nothing and reports nothing.
func (n *nomadRuntime) HeldAddresses(ctx context.Context, _ []string) (AddressReport, error) {
	a, ok := n.runningAllocation(ctx)
	if !ok {
		return AddressReport{}, nil
	}
	host, port := n.addressOf(ctx, a)
	if host == "" || port <= 0 {
		return AddressReport{}, nil
	}
	from := time.Unix(0, a.CreateTime)
	return AddressReport{Held: []HeldAddress{{
		Address: net.JoinHostPort(host, strconv.Itoa(port)),
		Ref:     a.ID,
		From:    from,
	}}}, nil
}

// --- Stop ---

// Stop scales the task group to 0 and returns once the stop has settled, or with an error
// after the stop grace plus nomadStopMargin. Nomad sends SIGTERM and waits KillTimeout —
// the same AF_STOP_GRACE_SEC every other adapter uses, less the margin the agent gets to
// wind its panes down — and then kills, the two stages of 21 §21.2.
//
// It scales rather than rewrites the job: the spec a Start wrote belongs to that Start, and
// a Stop that rewrote it would race another Control Plane's Start over the environment.
//
// An allocation on a node that stops answering never goes away by itself, and this returns
// an error for as long as it is there: recovering it is the operator's.
func (n *nomadRuntime) Stop(ctx context.Context) error {
	job, err := n.c.job(ctx, n.jobID)
	if err != nil {
		return fmt.Errorf("nomad stop %s: %w", n.jobID, err)
	}
	if job == nil {
		return nil
	}
	n.setPhase("")
	if !job.Stop && groupCount(job, nomadGroup) != 0 {
		noteReleasing(ctx, n.cfg.onRelease, n, n.membership, n.wsID)
		if err := n.c.scale(ctx, n.jobID, nomadGroup, 0); err != nil {
			if isNomadNotFound(err) {
				return nil
			}
			return fmt.Errorf("nomad stop %s: %w", n.jobID, err)
		}
	}
	budget := time.Duration(stopGraceSec())*time.Second + n.stopMargin
	return n.waitStopped(ctx, budget)
}

// waitStopped polls until no allocation of the job is still up, or the budget runs out.
func (n *nomadRuntime) waitStopped(ctx context.Context, budget time.Duration) error {
	deadline := time.Now().Add(budget)
	for {
		ok, why, err := n.stopSettled(ctx)
		if err != nil {
			return fmt.Errorf("nomad stop %s: %w", n.jobID, err)
		}
		if ok {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("nomad stop %s: not settled after %s: %s", n.jobID, budget, why)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("nomad stop %s: %w (%s)", n.jobID, ctx.Err(), why)
		case <-time.After(n.poll):
		}
	}
}

// stopSettled reports whether every allocation of the job is down. `pending` counts as up:
// an allocation Nomad has placed but not started is still going to run.
func (n *nomadRuntime) stopSettled(ctx context.Context) (bool, string, error) {
	allocs, err := n.c.allocations(ctx, n.jobID, true)
	if err != nil {
		return false, "", err
	}
	up := 0
	for i := range allocs {
		switch allocs[i].ClientStatus {
		case "running", "pending":
			up++
		}
	}
	if up > 0 {
		return false, fmt.Sprintf("%d allocation(s) still up", up), nil
	}
	return true, "", nil
}

// --- Start ---

// Start requires the settled stop of the previous run (or no job), picks the port a new job
// will hold, pins the image and then writes the job at Count 1. It does not wait for the
// agent: State follows the convergence, as on the ECS adapters (21 §21.2).
//
// A job already at Count 1 is a launch that is under way or done, and Start leaves it alone,
// as every adapter does for `running` and `starting` — the environment in particular is not
// rewritten under an allocation that may read it.
func (n *nomadRuntime) Start(ctx context.Context) error {
	job, err := n.c.job(ctx, n.jobID)
	if err != nil {
		return fmt.Errorf("nomad start %s: %w", n.jobID, err)
	}
	if job != nil {
		if !job.Stop && groupCount(job, nomadGroup) != 0 {
			// Count 1 and a job the scheduler will not place is not a launch "already
			// converging": it stays that way until someone changes the job. Re-registering
			// is the only way a corrected size, image or placement constraint reaches it,
			// so a start is allowed to do exactly that. Measured 2026-12-09: a workspace
			// answered `starting` for 30+ minutes after DimensionExhausted, and no start
			// could deliver the 22g fix because this returned nil.
			if !n.NeedsResubmit(ctx) {
				return nil
			}
		} else {
			ok, why, err := n.stopSettled(ctx)
			if err != nil {
				return fmt.Errorf("nomad start %s: %w", n.jobID, err)
			}
			if !ok {
				return fmt.Errorf("nomad start %s: the previous stop has not settled (%s); start again once it has", n.jobID, why)
			}
		}
	}
	port := jobPort(job)
	if port == 0 {
		if port, err = n.pickPort(ctx); err != nil {
			return fmt.Errorf("nomad start %s: %w", n.jobID, err)
		}
	}
	image := n.cfg.image
	if n.cfg.pinImage {
		if img, err := n.pins.resolve(ctx, n.cfg.image); err != nil {
			// The node pulls with its own credentials, so a registry the CP cannot read is
			// not a reason to refuse the start; it is a reason to say the image is not
			// pinned. A reference that already carries a digest is returned as it is.
			log.Printf("nomad start %s: cannot pin %s: %v", n.jobID, n.cfg.image, err)
		} else {
			image = img.pinned
		}
	}
	gen := int64(1)
	if prev, err := strconv.ParseInt(jobMetaGen(job), 10, 64); err == nil {
		gen = prev + 1
	}
	nj := n.buildJob(image, port, gen)
	if _, err := n.c.register(ctx, nj); err != nil {
		return fmt.Errorf("nomad start %s: register: %w", n.jobID, err)
	}
	n.setPhase("")
	// Resolve the endpoint here as well as in State: the Control Plane dials the agent right
	// after a Start and a first State has not necessarily run yet. Nothing is placed at this
	// instant, so this is best effort; State keeps refreshing it.
	n.resolveEndpoint(ctx)
	return nil
}

// pickPort chooses a host port no agent-fleet job holds. The used set comes from the jobs
// themselves, in one listing with ?meta=true, so a second Control Plane picks the same way
// and neither has to remember anything.
//
// A workspace that is restarting keeps the port its job already holds (Start reads it back),
// so the range does not walk upwards with every restart, and the port is free by the time
// Start writes Count 1 because Start waited for the settled stop.
func (n *nomadRuntime) pickPort(ctx context.Context) (int, error) {
	jobs, err := n.c.jobs(ctx, n.cfg.jobPrefix, true)
	if err != nil {
		return 0, fmt.Errorf("list jobs under %q: %w", n.cfg.jobPrefix, err)
	}
	used := make(map[int]bool, len(jobs))
	for _, j := range jobs {
		if p, ok := j.Meta[nomadMetaPort]; ok {
			if v, err := strconv.Atoi(p); err == nil && v > 0 {
				used[v] = true
			}
		}
	}
	for p := n.cfg.portMin; p <= n.cfg.portMax; p++ {
		if !used[p] {
			return p, nil
		}
	}
	return 0, fmt.Errorf("no free port in %d-%d: %d agent-fleet jobs hold one",
		n.cfg.portMin, n.cfg.portMax, len(jobs))
}

// --- the job spec ---

// buildJob is the whole workspace: one task group at Count 1, the host network with the port
// the CP chose, and the task running the workspace image.
//
// No `command` and no `args`: the image's own ENTRYPOINT and CMD are what every other target
// runs, and Nomad's container driver uses them when the task does not override them (verified
// against a Nomad agent: a task with no command starts the image's default).
func (n *nomadRuntime) buildJob(image string, port int, gen int64) *nomadJob {
	meta := map[string]string{
		nomadMetaWorkspace:  n.wsName,
		nomadMetaMembership: n.membership,
		nomadMetaPort:       strconv.Itoa(port),
		nomadMetaStartGen:   strconv.FormatInt(gen, 10),
		nomadMetaImage:      n.cfg.image,
	}
	task := &nomadTask{
		Name:   nomadTaskName,
		Driver: n.cfg.driver,
		Config: n.taskConfig(image),
		Env:    n.secretEnv(),
		Resources: &nomadResources{
			CPU: int(n.cpuMilli), MemoryMB: n.memMB, MemoryMaxMB: n.memMB,
		},
		// The two-stage stop of 21 §21.2: Nomad sends KillSignal and waits KillTimeout,
		// which is AF_STOP_GRACE_SEC, before it kills. The agent gets AGENT_STOP_GRACE_SEC,
		// the same grace less its margin, and winds its panes down inside it.
		KillTimeout: time.Duration(stopGraceSec()) * time.Second,
		KillSignal:  "SIGTERM",
		LogConfig:   &nomadLogConfig{MaxFiles: 3, MaxFileBytes: 10 << 20},
	}
	group := &nomadTaskGroup{
		Name:  nomadGroup,
		Count: 1,
		// The workspace's own scratch. The home and the state are not here: they are the
		// two areas that survive a stop (21 §21.2).
		EphemeralDisk: &nomadEphemeralDisk{SizeMB: n.cfg.ephemeralMB},
		Tasks:         []*nomadTask{task},
		Meta:          map[string]string{nomadMetaWorkspace: n.wsName},
		// An agent that crashes is restarted, and a workspace is not destroyed because its
		// agent fell over. Nomad has two levers and only one of them is unlimited, so the
		// adapter sets the one that carries the guarantee and leaves the other alone.
		//
		// The restart policy restarts a task in place and is bounded. Measured against a
		// Nomad agent: mode = "delay" with 0 attempts is refused at registration
		// ("ambiguous"), and 0 attempts under mode = "fail" means no restarts at all
		// ("Policy allows no restarts"). There is no "restart forever" to ask for, and a
		// large number would only look like the unlimited the restart policy cannot be,
		// so Nomad's own default (fail, 2 attempts, 15s apart over 30m) is left to stand.
		//
		// The reschedule policy is the unlimited one, and it is what says the workspace
		// comes back: a task that exhausts its restarts is replaced by a fresh allocation
		// rather than left failed. Nomad leaves it unlimited for a service job; stating it
		// here keeps that from resting on a default that could change underneath.
		Reschedule: &nomadReschedulePolicy{
			Attempts:  0,
			Unlimited: true,
			Delay:     nomadDefaultRescheduleDelay,
		},
		Update: &nomadUpdateStrategy{MaxParallel: 1},
	}
	// A bridge network, not the host's. The Agent listens on nomadAgentPort inside its
	// own network namespace and Nomad maps the port the Control Plane chose onto it.
	// Under mode = "host" the Agent would bind nomadAgentPort on the node itself:
	// the port the Control Plane dials would have nothing behind it, and a second
	// workspace placed on the same node would collide with the first on 7700.
	//
	// AF_NOMAD_NETWORK=host is the other cluster: one with no CNI plugin has no portmap
	// to honour the reservation with, so the mapping is never created and the port the
	// Control Plane dials has nothing behind it. There the Agent binds the chosen port
	// itself, which is also what keeps two workspaces on one node apart — they were
	// never given the same port.
	if n.cfg.network == "host" {
		// The listen address is a fixed setting, set after the operator's WS_ENV is
		// merged: a workspace whose Agent listens somewhere the Control Plane is not
		// dialing starts and never answers.
		task.Env["AGENT_ADDR"] = ":" + strconv.Itoa(port)
	} else {
		group.Networks = []*nomadNetwork{{
			ReservedPorts: []nomadPort{{Label: nomadPortLabel, Value: port, To: nomadAgentPort}},
		}}
	}
	if n.cfg.volumeMode == "nomad" {
		group.Volumes = map[string]*nomadVolumeRequest{
			nomadVolumeHome:  {Name: nomadVolumeHome, Type: n.cfg.volumeType, Source: n.volumeSource(nomadVolumeHome), Sticky: true},
			nomadVolumeState: {Name: nomadVolumeState, Type: n.cfg.volumeType, Source: n.volumeSource(nomadVolumeState), Sticky: true},
			nomadVolumeKeep:  {Name: nomadVolumeKeep, Type: n.cfg.volumeType, Source: n.volumeSource(nomadVolumeKeep), Sticky: true},
		}
		task.VolumeMounts = []*nomadVolumeMount{
			{Volume: nomadVolumeHome, Destination: nomadHomePath},
			{Volume: nomadVolumeState, Destination: nomadStatePath},
			{Volume: nomadVolumeKeep, Destination: nomadKeepPath},
		}
	} else if n.layoutNeeded() {
		// The prestart sidecar owns the directories before the agent runs. It has to be a
		// task of its own: Nomad signals the agent directly, and a shell in front of it
		// would have to forward SIGTERM for the two-stage stop to mean anything.
		group.Tasks = append([]*nomadTask{n.layoutTask()}, group.Tasks...)
	}
	job := &nomadJob{
		ID:          n.jobID,
		Name:        n.jobID,
		Type:        "service",
		Namespace:   n.cfg.namespace,
		NodePool:    n.cfg.nodePool,
		Datacenters: n.cfg.datacenters,
		Meta:        meta,
		TaskGroups:  []*nomadTaskGroup{group},
	}
	for _, name := range n.cfg.nodeExclude {
		// One constraint per name: Nomad 2.x dropped the `in`/`not_in` operands, so a
		// set has to be spelled as one `!=` per member (measured against 2.1.1's own
		// validation: "Unknown constraint type \"not_in\"").
		job.Constraints = append(job.Constraints, &nomadConstraint{
			LTarget: "${node.unique.name}",
			Operand: "!=",
			RTarget: name,
		})
	}
	return job
}

// layoutNeeded reports whether the bind-mount mode has to create and own the directories.
func (n *nomadRuntime) layoutNeeded() bool {
	return n.cfg.volumeMode == "bind" &&
		n.cfg.layoutDriver != "" && n.cfg.layoutDriver != nomadLayoutDriverNone
}

// volumeSource is the name a nomad volume is asked for. The cluster's provisioner decides
// what it means; the adapter only never reuses one between workspaces.
func (n *nomadRuntime) volumeSource(kind string) string {
	return n.cfg.volumeSource + "/" + n.jobID + "-" + kind
}

// bindHost is the directory of the node's disk a bind mount comes from.
func (n *nomadRuntime) bindHost(kind string) string {
	base := n.cfg.dataRoot
	if n.cfg.volumeMode == "nomad" {
		// Nothing is bind-mounted in this mode; the path is still what Destroy reports.
		return base + "/" + n.jobID + "-" + kind
	}
	return base + "/" + n.jobID + "-" + kind
}

// registryCreds resolves the registry credentials the workspace image's pull needs: the
// Nomad variable named by AF_NOMAD_REGISTRY_VAR first (read fresh, so a rotation reaches the
// next start), else the env pair. Empty means "no auth", which is right for a public registry
// and for a node that already holds the image.
func (n *nomadRuntime) registryCreds() (string, string) {
	if n.cfg.registryVar != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		items, err := n.c.variable(ctx, n.cfg.registryVar)
		if err != nil {
			// Named, not swallowed: an unreadable credential store is exactly the state that
			// turns into "unauthorized" on the node, and the Control Plane's log is where a
			// reader looks first.
			log.Printf("nomad: registry credentials: variable %s: %v", n.cfg.registryVar, err)
		} else {
			user := strings.TrimSpace(items["registry_user"])
			pass := items["registry_pass"]
			if user != "" && pass != "" {
				return user, pass
			}
			log.Printf("nomad: registry credentials: variable %s has no usable registry_user/registry_pass (%d item(s), user set=%t, pass set=%t)",
				n.cfg.registryVar, len(items), user != "", pass != "")
		}
	}
	return n.cfg.registryUser, n.cfg.registryPass
}

// taskConfig is the task driver's own block. For the docker driver it is the image, the
// port label and, in the bind-mount mode, the three persistent areas.
func (n *nomadRuntime) taskConfig(image string) map[string]any {
	cfg := map[string]any{"image": image}
	if n.cfg.network == "host" && n.cfg.driver == "docker" {
		// Keep the container out of a namespace of its own: the Agent binds the chosen
		// port on the node, and there is no port to publish. raw_exec already runs on
		// the host, and network_mode is not one of its config keys.
		cfg["network_mode"] = "host"
	} else if n.cfg.network == "bridge" {
		// The port label the network block reserves. Nomad's container driver maps it to
		// the container's listening port.
		cfg["ports"] = []string{nomadPortLabel}
	}
	regUser, regPass := n.registryCreds()
	if n.cfg.driver == "docker" && regUser != "" {
		// The docker driver's task auth block: the node pulls the image with these
		// credentials instead of failing with "unauthorized" on a private registry.
		auth := map[string]any{
			"username": regUser,
			"password": regPass,
		}
		if n.cfg.registryServer != "" {
			auth["server_address"] = n.cfg.registryServer
		}
		cfg["auth"] = auth
	}
	if n.cfg.driver == "docker" && n.cfg.volumeMode == "bind" {
		cfg["volumes"] = []string{
			n.bindHost(nomadVolumeHome) + ":" + nomadHomePath,
			n.bindHost(nomadVolumeState) + ":" + nomadStatePath,
			n.bindHost(nomadVolumeKeep) + ":" + nomadKeepPath,
		}
	}
	return cfg
}

// layoutTask creates the bind-mount directories and hands them to the image's dev user.
//
// Docker creates a missing bind-mount source as root, and the workspace image ends with
// USER dev, so without this the agent starts and cannot write its own home. The chown needs
// a client running as root; AF_NOMAD_LAYOUT_DRIVER=none turns the task off for a cluster
// whose storage already owns the directory.
func (n *nomadRuntime) layoutTask() *nomadTask {
	dirs := []string{
		n.bindHost(nomadVolumeHome),
		n.bindHost(nomadVolumeState),
		n.bindHost(nomadVolumeKeep),
	}
	quoted := make([]string, len(dirs))
	for i, d := range dirs {
		quoted[i] = shellQuote(d)
	}
	script := strings.Join([]string{
		"set -eu",
		"for d in " + strings.Join(quoted, " ") + "; do",
		`  mkdir -p -- "$d"`,
		fmt.Sprintf(`  chown %d:%d -- "$d" 2>/dev/null || echo "home layout: cannot chown $d to %d; the agent may not be able to write it" >&2`,
			n.cfg.homeUID, n.cfg.homeUID, n.cfg.homeUID),
		`  chmod 0755 -- "$d" 2>/dev/null || true`,
		"done",
	}, "\n")
	return &nomadTask{
		Name:   nomadLayoutTask,
		Driver: n.cfg.layoutDriver,
		Config: map[string]any{"command": "/bin/sh", "args": []string{"-c", script}},
		Lifecycle: &nomadTaskLifecycle{
			// prestart: Nomad runs it to completion before the task beside it starts,
			// which is what an init container does on Kubernetes.
			Hook: "prestart",
		},
		Resources:   &nomadResources{CPU: 50, MemoryMB: 32},
		KillTimeout: 30 * time.Second,
		LogConfig:   &nomadLogConfig{MaxFiles: 1, MaxFileBytes: 1 << 20},
	}
}

// secretEnv is the whole per-start environment: the deployment's template env, this start's
// extras, and the two secrets. It goes in the task's Env, which is readable from the job
// spec by anyone the cluster's ACLs let read jobs — Nomad has no object equivalent to a
// Kubernetes Secret, and the gap is recorded in docs/decisions/0150 decision 6.
func (n *nomadRuntime) secretEnv() map[string]string {
	env := map[string]string{}
	// The opt-in may arrive from either list (docker merges them before asking).
	if !slices.Contains(n.extraEnv, "AF_WS_WORKLOAD_AWS=1") && !slices.Contains(n.cfg.templateEnv, "AF_WS_WORKLOAD_AWS=1") {
		env["AWS_EC2_METADATA_DISABLED"] = "true"
	}
	for _, list := range [][]string{n.cfg.templateEnv, n.extraEnv} {
		for _, kv := range list {
			if key, v, ok := strings.Cut(kv, "="); ok && key != "" {
				env[key] = v
			}
		}
	}
	// The fixed settings stay out of the lists above: an operator's WS_ENV must not be able
	// to move the Claude state or the keep path off the volumes they are mounted on.
	env["CLAUDE_CONFIG_DIR"] = nomadStatePath
	env["AF_WS_KEEP"] = nomadKeepPath
	env["AGENT_STOP_GRACE_SEC"] = strconv.Itoa(agentStopGraceSec())
	if n.cfg.sessionCmd != "" {
		env["AGENT_SESSION_CMD"] = n.cfg.sessionCmd
	}
	if n.memBytes > 0 {
		env[MemoryLimitEnv] = strconv.FormatInt(n.memBytes, 10)
	}
	bypassProxyForCP(env)
	if n.token != "" {
		env["AGENT_TOKEN"] = n.token
	}
	for _, kv := range n.keys.envPairs() {
		env[kv[0]] = kv[1]
	}
	return env
}

// --- Destroy ---

// Destroy removes the job and everything the CP created along with it, and lists what it
// knows it could not remove.
//
// The home outlives the job. In the bind-mount mode it is a directory of a node's disk the
// Control Plane has no way to reach; in the nomad-volume mode it is a volume the cluster's
// provisioner owns. Either way the adapter cannot remove it, and saying so is the point of
// the []string result: an audit log that read as though the data were gone would be worse
// than one that names it (runtimeDestroyer).
func (n *nomadRuntime) Destroy(ctx context.Context) ([]string, error) {
	job, err := n.c.job(ctx, n.jobID)
	if err != nil {
		return nil, fmt.Errorf("nomad destroy %s: %w", n.jobID, err)
	}
	if job == nil {
		return nil, nil
	}
	if err := n.c.deregister(ctx, n.jobID, true); err != nil {
		if isNomadNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("nomad destroy %s: %w", n.jobID, err)
	}
	kept := []string{
		n.bindHost(nomadVolumeHome),
		n.bindHost(nomadVolumeState),
		n.bindHost(nomadVolumeKeep),
	}
	if n.cfg.volumeMode == "nomad" {
		kept = nil
		for _, kind := range []string{nomadVolumeHome, nomadVolumeState, nomadVolumeKeep} {
			kept = append(kept, n.volumeSource(kind))
		}
	}
	return kept, nil
}

// --- boot phase ---

// notePhase records why a workspace is still `starting`, from the evaluations Nomad keeps.
// This is the same fact a Kubernetes pod event carries, and it is the only thing the start
// dialog can show while a workspace has not converged.
func (n *nomadRuntime) notePhase(ctx context.Context, allocs []nomadAllocationListStub) {
	evals, err := n.c.evaluations(ctx, n.jobID)
	if err != nil {
		return
	}
	sort.SliceStable(evals, func(i, j int) bool { return evals[i].CreateIndex > evals[j].CreateIndex })
	for _, e := range evals {
		if p := evalPhase(&e); p != "" {
			n.setPhase(p)
			return
		}
	}
	// No blocked evaluation: the allocation exists and Nomad is working on it. Saying
	// "queued" is honest where an empty phase would leave the dialog blank.
	if len(allocs) == 0 {
		n.setPhase("queued")
	} else {
		n.setPhase("starting")
	}
}

// evalPhase is the first reason Nomad recorded for not placing an allocation, in the order
// the scheduler reports them. ConstraintFiltered is the one that matters on a cluster
// without Consul: a job that asks for service discovery is filtered there and nowhere else.
func evalPhase(e *nomadEvaluation) string {
	if e == nil {
		return ""
	}
	reasons := []string{
		"ConstraintFiltered", "DimensionExhausted", "ClassFiltered", "ClassExhausted",
		"QuotaExhausted", "ResourcesExhausted", "NodePool",
	}
	for _, reason := range reasons {
		for _, tg := range e.FailedTGAllocs {
			v, ok := tg[reason].(map[string]any)
			if !ok || len(v) == 0 {
				continue
			}
			keys := make([]string, 0, len(v))
			for k := range v {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			return reason + ": " + strings.Join(keys, ", ")
		}
	}
	if e.Status == "blocked" && e.Description != "" {
		return e.Description
	}
	return ""
}

func (n *nomadRuntime) setPhase(p string) {
	n.mu.Lock()
	n.phase = p
	n.mu.Unlock()
}

// BootPhase is what the start dialog shows while a workspace is `starting`. It takes no
// context and cannot call the cluster, so it reads what the last State recorded.
func (n *nomadRuntime) BootPhase() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.phase
}
