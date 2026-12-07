// runtime_nomad_types.go — hand-written Nomad API types, only the fields the Nomad
// adapter writes or reads. The same rule as runtime_kubernetes_types.go: a field missing
// here is dropped from what the adapter sends and ignored in what it reads, so every write
// is a whole-job register of an object the adapter owns, and never a read-modify-write of
// a job somebody else may have edited.
//
// The JSON field names are Nomad's own: the HTTP API marshals these structs with Go field
// names, not HCL names, so `ReservedPorts` and `EphemeralDisk` are what PUT /v1/jobs takes
// and what GET /v1/job/<id> returns. Durations are nanoseconds as integers, which is how
// Nomad serialises time.Duration.
package runtime

import (
	"encoding/json"
	"time"
)

// --- Job ---

type nomadJob struct {
	ID          string             `json:"ID"`
	Name        string             `json:"Name,omitempty"`
	Type        string             `json:"Type,omitempty"`
	Namespace   string             `json:"Namespace,omitempty"`
	NodePool    string             `json:"NodePool,omitempty"`
	Datacenters []string           `json:"Datacenters,omitempty"`
	Meta        map[string]string  `json:"Meta,omitempty"`
	Constraints []*nomadConstraint `json:"Constraints,omitempty"`
	Affinities  []*nomadAffinity   `json:"Affinities,omitempty"`
	Spreads     []*nomadSpread     `json:"Spreads,omitempty"`
	// Stop stops every allocation of the job without deregistering it. The adapter scales
	// the task group's Count instead and leaves Stop false, so a stopped workspace is
	// Count 0 and a job the adapter does not own is still readable.
	Stop       bool              `json:"Stop,omitempty"`
	TaskGroups []*nomadTaskGroup `json:"TaskGroups,omitempty"`

	// Read back from GET /v1/job/<id>. Status is Nomad's own ("pending", "running",
	// "dead", ...); the adapter's State does not read it, because a job at Count 0 is
	// "dead" to Nomad and "stopped" to the CP.
	Status            string `json:"Status,omitempty"`
	StatusDescription string `json:"StatusDescription,omitempty"`
	Version           uint64 `json:"Version,omitempty"`

	CreateIndex    uint64 `json:"CreateIndex,omitempty"`
	ModifyIndex    uint64 `json:"ModifyIndex,omitempty"`
	JobModifyIndex uint64 `json:"JobModifyIndex,omitempty"`
}

// nomadJobListStub is one entry of GET /v1/jobs. With ?meta=true it carries Meta, which is
// how the adapter rebuilds the set of ports its own jobs hold in one call rather than one
// GET /v1/job/<id> per workspace.
type nomadJobListStub struct {
	ID          string            `json:"ID"`
	Name        string            `json:"Name,omitempty"`
	Type        string            `json:"Type,omitempty"`
	Namespace   string            `json:"Namespace,omitempty"`
	NodePool    string            `json:"NodePool,omitempty"`
	Datacenters []string          `json:"Datacenters,omitempty"`
	Meta        map[string]string `json:"Meta,omitempty"`
	Status      string            `json:"Status,omitempty"`
	JobSummary  *nomadJobSummary  `json:"JobSummary,omitempty"`
	Version     uint64            `json:"Version,omitempty"`
}

type nomadJobSummary struct {
	Children nomadJobChildren           `json:"Children,omitempty"`
	Summary  map[string]nomadGroupCount `json:"Summary,omitempty"`
}

type nomadJobChildren struct {
	Dead    int `json:"Dead"`
	Pending int `json:"Pending"`
	Running int `json:"Running"`
}

// nomadGroupCount is one task group's allocation counts, as GET /v1/job/<id>/summary
// reports them.
type nomadGroupCount struct {
	Queued   int `json:"Queued"`
	Starting int `json:"Starting"`
	Running  int `json:"Running"`
	Complete int `json:"Complete"`
	Failed   int `json:"Failed"`
	Lost     int `json:"Lost"`
	Unknown  int `json:"Unknown"`
}

// --- Task group ---

type nomadTaskGroup struct {
	Name  string `json:"Name"`
	Count int    `json:"Count"`
	// Services is never set by this adapter. A service block makes Nomad add a Consul
	// constraint to the allocation, and on a cluster without Consul the evaluation comes back
	// blocked on a Consul version filter, so the workspace never places (measured against a
	// Nomad agent: the filter is "${attr.consul.version} semver >= 1.8.0"). The Control Plane
	// reaches the agent by address instead — Runtime.Endpoint.
	Services      []json.RawMessage              `json:"Services,omitempty"`
	EphemeralDisk *nomadEphemeralDisk            `json:"EphemeralDisk,omitempty"`
	Networks      []*nomadNetwork                `json:"Networks,omitempty"`
	Volumes       map[string]*nomadVolumeRequest `json:"Volumes,omitempty"`
	Tasks         []*nomadTask                   `json:"Tasks"`
	Meta          map[string]string              `json:"Meta,omitempty"`
	RestartPolicy *nomadRestartPolicy            `json:"RestartPolicy,omitempty"`
	Update        *nomadUpdateStrategy           `json:"Update,omitempty"`
	Migrate       *nomadMigrateStrategy          `json:"Migrate,omitempty"`
	Reschedule    *nomadReschedulePolicy         `json:"ReschedulePolicy,omitempty"`
	Constraints   []*nomadConstraint             `json:"Constraints,omitempty"`
	Affinities    []*nomadAffinity               `json:"Affinities,omitempty"`
	Spreads       []*nomadSpread                 `json:"Spreads,omitempty"`
	ShutdownDelay *time.Duration                 `json:"ShutdownDelay,omitempty"`
}

type nomadEphemeralDisk struct {
	Sticky  bool `json:"Sticky,omitempty"`
	SizeMB  int  `json:"SizeMB"`
	Migrate bool `json:"Migrate,omitempty"`
}

type nomadNetwork struct {
	Mode          string      `json:"Mode,omitempty"`
	Device        string      `json:"Device,omitempty"`
	CIDR          string      `json:"CIDR,omitempty"`
	IP            string      `json:"IP,omitempty"`
	MBits         int         `json:"MBits,omitempty"`
	ReservedPorts []nomadPort `json:"ReservedPorts,omitempty"`
	DynamicPorts  []nomadPort `json:"DynamicPorts,omitempty"`
	DNS           *nomadDNS   `json:"DNS,omitempty"`
}

type nomadPort struct {
	Label string `json:"Label,omitempty"`
	Value int    `json:"Value,omitempty"`
	To    int    `json:"To,omitempty"`
}

type nomadDNS struct {
	Servers    []string `json:"Servers,omitempty"`
	Ports      []int    `json:"Ports,omitempty"`
	SearchPath []string `json:"SearchPath,omitempty"`
	Attempts   int      `json:"Attempts,omitempty"`
}

type nomadVolumeRequest struct {
	Name       string `json:"Name,omitempty"`
	Type       string `json:"Type"`
	Source     string `json:"Source"`
	ReadOnly   bool   `json:"ReadOnly,omitempty"`
	Sticky     bool   `json:"Sticky,omitempty"`
	PerAlloc   bool   `json:"PerAlloc,omitempty"`
	AccessMode string `json:"AccessMode,omitempty"`
}

type nomadVolumeMount struct {
	Volume      string `json:"Volume"`
	Destination string `json:"Destination"`
	ReadOnly    bool   `json:"ReadOnly,omitempty"`
}

type nomadRestartPolicy struct {
	Attempts int           `json:"Attempts"`
	Delay    time.Duration `json:"Delay,omitempty"`
	Interval time.Duration `json:"Interval,omitempty"`
	Mode     string        `json:"Mode,omitempty"`
}

type nomadUpdateStrategy struct {
	MaxParallel     int           `json:"MaxParallel,omitempty"`
	MinHealthyTime  time.Duration `json:"MinHealthyTime,omitempty"`
	HealthyDeadline time.Duration `json:"HealthyDeadline,omitempty"`
	Canary          int           `json:"Canary,omitempty"`
	AutoRevert      bool          `json:"AutoRevert,omitempty"`
	AutoPromote     bool          `json:"AutoPromote,omitempty"`
}

type nomadMigrateStrategy struct {
	HealthyDeadline time.Duration `json:"HealthyDeadline,omitempty"`
	MaxParallel     int           `json:"MaxParallel,omitempty"`
	MinHealthyTime  time.Duration `json:"MinHealthyTime,omitempty"`
}

type nomadReschedulePolicy struct {
	Attempts  int           `json:"Attempts"`
	Interval  time.Duration `json:"Interval,omitempty"`
	Delay     time.Duration `json:"Delay,omitempty"`
	Unlimited bool          `json:"Unlimited,omitempty"`
}

type nomadConstraint struct {
	LTarget string `json:"LTarget"`
	RTarget string `json:"RTarget,omitempty"`
	Operand string `json:"Operand"`
}

type nomadAffinity struct {
	LTarget    string `json:"LTarget"`
	Operand    string `json:"Operand"`
	RTarget    string `json:"RTarget,omitempty"`
	Weight     int    `json:"Weight,omitempty"`
	Neighbored bool   `json:"Neighbored,omitempty"`
}

type nomadSpread struct {
	Target    int    `json:"Target"`
	Attribute string `json:"Attribute,omitempty"`
	Weight    int    `json:"Weight,omitempty"`
	MaxCount  int    `json:"MaxCount,omitempty"`
}

// --- Task ---

type nomadTask struct {
	Name   string `json:"Name"`
	Driver string `json:"Driver"`
	User   string `json:"User,omitempty"`
	// Config is the task driver's own block. For the docker driver it is image, command,
	// args, volumes, ports and the pull options; Nomad passes it through untouched, so
	// there is no schema here to keep in step.
	Config map[string]any `json:"Config,omitempty"`
	// Services is never set by this adapter, for the reason nomadTaskGroup.Services gives.
	Services      []json.RawMessage   `json:"Services,omitempty"`
	Env           map[string]string   `json:"Env,omitempty"`
	VolumeMounts  []*nomadVolumeMount `json:"VolumeMounts,omitempty"`
	Resources     *nomadResources     `json:"Resources,omitempty"`
	RestartPolicy *nomadRestartPolicy `json:"RestartPolicy,omitempty"`
	// KillTimeout is the two-stage stop of 21 §21.2: Nomad sends KillSignal and waits
	// KillTimeout before it sends SIGKILL.
	KillTimeout time.Duration      `json:"KillTimeout,omitempty"`
	KillSignal  string             `json:"KillSignal,omitempty"`
	LogConfig   *nomadLogConfig    `json:"LogConfig,omitempty"`
	Meta        map[string]string  `json:"Meta,omitempty"`
	Constraints []*nomadConstraint `json:"Constraints,omitempty"`
	Affinities  []*nomadAffinity   `json:"Affinities,omitempty"`
	// Lifecycle turns a task into a sidecar of the one beside it. The adapter uses it for
	// the prestart layout task, which has to finish before the agent starts.
	Lifecycle *nomadTaskLifecycle `json:"Lifecycle,omitempty"`
}

type nomadTaskLifecycle struct {
	Hook string `json:"Hook,omitempty"`
}

type nomadResources struct {
	CPU         int `json:"CPU,omitempty"`
	Cores       int `json:"Cores,omitempty"`
	MemoryMB    int `json:"MemoryMB,omitempty"`
	MemoryMaxMB int `json:"MemoryMaxMB,omitempty"`
	DiskMB      int `json:"DiskMB,omitempty"`
	IOPS        int `json:"IOPS,omitempty"`
}

type nomadLogConfig struct {
	MaxFiles     int `json:"MaxFiles,omitempty"`
	MaxFileBytes int `json:"MaxFileBytes,omitempty"`
	MaxAge       int `json:"MaxAge,omitempty"`
}

// --- Allocations, evaluations, nodes ---

type nomadAllocationListStub struct {
	ID                 string              `json:"ID"`
	Namespace          string              `json:"Namespace,omitempty"`
	NodeID             string              `json:"NodeID,omitempty"`
	NodeName           string              `json:"NodeName,omitempty"`
	JobID              string              `json:"JobID,omitempty"`
	TaskGroup          string              `json:"TaskGroup,omitempty"`
	DesiredStatus      string              `json:"DesiredStatus,omitempty"`
	ClientStatus       string              `json:"ClientStatus,omitempty"`
	ClientDescription  string              `json:"ClientDescription,omitempty"`
	DesiredDescription string              `json:"DesiredDescription,omitempty"`
	Job                *nomadAllocationJob `json:"Job,omitempty"`
	CreateTime         int64               `json:"CreateTime,omitempty"`
	ModifyTime         int64               `json:"ModifyTime,omitempty"`
}

// nomadAllocationJob is the job embedded in an allocation. Only Meta is read: it carries
// the start generation, which is what tells the allocation of this Start from one of an
// earlier Start (the same job podServesThisStart does for Kubernetes).
type nomadAllocationJob struct {
	ID   string            `json:"ID,omitempty"`
	Meta map[string]string `json:"Meta,omitempty"`
}

type nomadAllocation struct {
	ID                string                     `json:"ID,omitempty"`
	NodeID            string                     `json:"NodeID,omitempty"`
	NodeName          string                     `json:"NodeName,omitempty"`
	JobID             string                     `json:"JobID,omitempty"`
	TaskGroup         string                     `json:"TaskGroup,omitempty"`
	DesiredStatus     string                     `json:"DesiredStatus,omitempty"`
	ClientStatus      string                     `json:"ClientStatus,omitempty"`
	ClientDescription string                     `json:"ClientDescription,omitempty"`
	TaskStates        map[string]*nomadTaskState `json:"TaskStates,omitempty"`
	NetworkStatus     *nomadNetworkStatus        `json:"NetworkStatus,omitempty"`
	Job               *nomadAllocationJob        `json:"Job,omitempty"`
	CreateTime        int64                      `json:"CreateTime,omitempty"`
	ModifyTime        int64                      `json:"ModifyTime,omitempty"`
}

type nomadTaskState struct {
	State    string           `json:"State,omitempty"`
	Failed   bool             `json:"Failed,omitempty"`
	Restarts uint64           `json:"Restarts,omitempty"`
	Events   []nomadTaskEvent `json:"Events,omitempty"`
}

type nomadTaskEvent struct {
	Type    string `json:"Type,omitempty"`
	Message string `json:"Message,omitempty"`
}

type nomadNetworkStatus struct {
	InterfaceName string `json:"InterfaceName,omitempty"`
	Address       string `json:"Address,omitempty"`
	AddressIPv6   string `json:"AddressIPv6,omitempty"`
}

// nomadEvaluation is one entry of GET /v1/job/<id>/evaluations. FailedTGAllocs is what
// BootPhase reads: it is where Nomad records why an allocation could not be placed, the
// same place Kubernetes records it as a pod event.
type nomadEvaluation struct {
	ID          string `json:"ID,omitempty"`
	Type        string `json:"Type,omitempty"`
	Status      string `json:"Status,omitempty"`
	Description string `json:"Description,omitempty"`
	JobID       string `json:"JobID,omitempty"`
	// FailedTGAllocs is Nomad's own placement report: per task group, the counts of nodes
	// the scheduler dropped and why. A map of maps of any, because the inner values are a
	// mix of counts and filter names and the adapter only reads the names.
	FailedTGAllocs map[string]map[string]any `json:"FailedTGAllocs,omitempty"`
	CreateIndex    uint64                    `json:"CreateIndex,omitempty"`
	ModifyTime     int64                     `json:"ModifyTime,omitempty"`
}

type nomadNode struct {
	ID         string            `json:"ID,omitempty"`
	Name       string            `json:"Name,omitempty"`
	Datacenter string            `json:"Datacenter,omitempty"`
	NodePool   string            `json:"NodePool,omitempty"`
	HTTPAddr   string            `json:"HTTPAddr,omitempty"`
	Address    string            `json:"Address,omitempty"`
	Status     string            `json:"Status,omitempty"`
	Meta       map[string]string `json:"Meta,omitempty"`
}

// --- write responses ---

type nomadRegisterResponse struct {
	EvalID         string `json:"EvalID,omitempty"`
	Index          uint64 `json:"Index,omitempty"`
	JobModifyIndex uint64 `json:"JobModifyIndex,omitempty"`
	NextToken      string `json:"NextToken,omitempty"`
	Warnings       string `json:"Warnings,omitempty"`
	CreatedIndex   uint64 `json:"CreatedIndex,omitempty"`
}

type nomadDeregisterResponse struct {
	Index          uint64 `json:"Index,omitempty"`
	JobModifyIndex uint64 `json:"JobModifyIndex,omitempty"`
	NextToken      string `json:"NextToken,omitempty"`
	Warnings       string `json:"Warnings,omitempty"`
}
