// runtime_nomad_test.go — the nomad adapter against a stand-in Nomad cluster.
//
// The stand-in is stateful rather than a table of recorded replies, because almost everything
// this adapter gets wrong would be a disagreement between two calls: Start writes a job and
// State has to read the same generation back, Stop scales and the settled-stop check has to
// see the allocations go down. A reply table pins neither.
package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeNomad is a Nomad cluster small enough to reason about: jobs, their allocations, the
// evaluations that say why one did not place, and the nodes they were placed on.
type fakeNomad struct {
	mu     sync.Mutex
	jobs   map[string]*nomadJob
	allocs map[string]*fakeAlloc // allocation id -> record
	// autoRun places every Count>1 group straight to a running allocation, which is what
	// lets a test ask for "running" without driving the placement by hand.
	autoRun bool
	// nodeAddr is what GET /v1/node/<id> advertises.
	nodeAddr string
	// evals are returned by GET /v1/job/<id>/evaluations for every job.
	evals []nomadEvaluation
	// vars are served by GET /v1/var/<path>.
	vars map[string]map[string]string
	// registerErr, when set, fails every PUT /v1/jobs.
	registerErr error
	// scaleBlocked is how many leading PUT /v1/job/<id>/scale calls the fake refuses with
	// "job scaling blocked due to active deployment". The live cluster refuses for about
	// eleven seconds after a job's placement starts, and nothing in the job, its allocations
	// or its evaluations shows it coming, so a client cannot wait for it -- only retry.
	scaleBlocked int

	seq int
}

type fakeAlloc struct {
	id          string
	jobID       string
	group       string
	nodeID      string
	desired     string
	client      string
	createTime  int64
	taskState   string
	job         *nomadJob
	description string
}

func newFakeNomad() *fakeNomad {
	return &fakeNomad{
		jobs:     map[string]*nomadJob{},
		allocs:   map[string]*fakeAlloc{},
		autoRun:  true,
		nodeAddr: "10.1.2.3:4646",
	}
}

func (f *fakeNomad) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/jobs", f.jobsEndpoint)
	mux.HandleFunc("/v1/jobs/", f.jobsSub)
	mux.HandleFunc("/v1/job/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			f.deleteEndpoint(w, r)
			return
		}
		f.jobEndpoint(w, r)
	})
	mux.HandleFunc("/v1/allocation/", f.allocEndpoint)
	mux.HandleFunc("/v1/node/", f.nodeEndpoint)
	mux.HandleFunc("/v1/var/", func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/v1/var/")
		f.mu.Lock()
		items, ok := f.vars[path]
		f.mu.Unlock()
		if !ok {
			http.Error(w, "variable not found", http.StatusNotFound)
			return
		}
		writeJSON(w, map[string]any{"Path": path, "Items": items})
	})
	return mux
}

func (f *fakeNomad) server(t *testing.T) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(f.handler())
	t.Cleanup(s.Close)
	return s
}

func (f *fakeNomad) jobsEndpoint(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPut:
		f.register(w, r)
	case http.MethodGet:
		f.mu.Lock()
		defer f.mu.Unlock()
		prefix := r.URL.Query().Get("prefix")
		wantMeta := r.URL.Query().Get("meta") == "true"
		out := []nomadJobListStub{}
		for id, j := range f.jobs {
			if prefix != "" && !strings.HasPrefix(id, prefix) {
				continue
			}
			stub := nomadJobListStub{
				ID: id, Name: j.Name, Type: j.Type, Namespace: j.Namespace,
				NodePool: j.NodePool, Datacenters: j.Datacenters, Status: j.Status,
			}
			if wantMeta {
				stub.Meta = j.Meta
			}
			out = append(out, stub)
		}
		writeJSON(w, out)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (f *fakeNomad) register(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Job *nomadJob `json:"Job"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Job == nil {
		http.Error(w, "Job must be specified", http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.registerErr != nil {
		http.Error(w, f.registerErr.Error(), http.StatusInternalServerError)
		return
	}
	job := body.Job
	f.jobs[job.ID] = job
	f.syncAllocations(job)
	writeJSON(w, nomadRegisterResponse{EvalID: fmt.Sprintf("eval-%d", f.seq), Index: uint64(f.seq)})
}

// syncAllocations is the part of Nomad's scheduler this adapter depends on: a group at Count
// 0 has nothing running, and a group at Count 1 has one allocation.
func (f *fakeNomad) syncAllocations(job *nomadJob) {
	for _, g := range job.TaskGroups {
		want := g.Count
		have := 0
		for _, a := range f.allocs {
			if a.jobID == job.ID && a.group == g.Name && a.client != "lost" && a.client != "failed" {
				have++
			}
		}
		for i := have; i < want; i++ {
			f.seq++
			id := fmt.Sprintf("alloc-%s-%d", job.ID, f.seq)
			state := "pending"
			if f.autoRun {
				state = "running"
			}
			f.allocs[id] = &fakeAlloc{
				id: id, jobID: job.ID, group: g.Name, nodeID: "node-1",
				desired: "run", client: state, createTime: time.Now().UnixNano(),
				taskState: state, job: job,
			}
		}
		for _, a := range f.allocs {
			if a.jobID != job.ID || a.group != g.Name {
				continue
			}
			if want == 0 && a.client != "lost" && a.client != "failed" {
				a.client = "lost"
				a.desired = "stop"
				a.taskState = "dead"
			}
		}
	}
}

func (f *fakeNomad) jobEndpoint(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/v1/job/")
	parts := strings.Split(rest, "/")
	id := parts[0]
	f.mu.Lock()
	defer f.mu.Unlock()
	job, ok := f.jobs[id]
	if !ok {
		http.Error(w, "Job not found", http.StatusNotFound)
		return
	}
	switch {
	case len(parts) == 1 && r.Method == http.MethodGet:
		writeJSON(w, job)
	case len(parts) == 2 && parts[1] == "allocations" && r.Method == http.MethodGet:
		out := []nomadAllocationListStub{}
		for _, a := range f.allocs {
			if a.jobID != id {
				continue
			}
			out = append(out, a.stub())
		}
		writeJSON(w, out)
	case len(parts) == 2 && parts[1] == "evaluations" && r.Method == http.MethodGet:
		writeJSON(w, f.evals)
	case len(parts) == 2 && parts[1] == "scale" && r.Method == http.MethodPut:
		if f.scaleBlocked > 0 {
			f.scaleBlocked--
			http.Error(w, "job scaling blocked due to active deployment", http.StatusBadRequest)
			return
		}
		var body struct {
			Count  *int              `json:"Count"`
			Target map[string]string `json:"Target"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Count == nil {
			http.Error(w, "Count must be specified", http.StatusBadRequest)
			return
		}
		group := body.Target["Group"]
		for _, g := range job.TaskGroups {
			if g.Name == group {
				g.Count = *body.Count
			}
		}
		f.syncAllocations(job)
		writeJSON(w, nomadRegisterResponse{Index: uint64(f.seq)})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// deleteEndpoint is DELETE /v1/job/<id>: the job goes, and with it every allocation that was
// placed from it. A job that is already gone answers 404, which the client treats as done.
func (f *fakeNomad) deleteEndpoint(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/job/")
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.jobs[id]; !ok {
		http.Error(w, "Job not found", http.StatusNotFound)
		return
	}
	delete(f.jobs, id)
	for aid, a := range f.allocs {
		if a.jobID == id {
			delete(f.allocs, aid)
		}
	}
	writeJSON(w, nomadRegisterResponse{Index: uint64(f.seq)})
}

func (f *fakeNomad) jobsSub(w http.ResponseWriter, r *http.Request) {
	// /v1/jobs/parse is the only sub-route; the adapter registers JSON and never needs it.
	http.Error(w, "not implemented by the stand-in", http.StatusNotImplemented)
}

func (f *fakeNomad) allocEndpoint(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/allocation/")
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.allocs[id]
	if !ok {
		http.Error(w, "Allocation not found", http.StatusNotFound)
		return
	}
	writeJSON(w, a.full())
}

func (f *fakeNomad) nodeEndpoint(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/node/")
	f.mu.Lock()
	defer f.mu.Unlock()
	if id != "node-1" {
		http.Error(w, "Node not found", http.StatusNotFound)
		return
	}
	writeJSON(w, nomadNode{ID: id, Name: "node-1", HTTPAddr: f.nodeAddr, Status: "ready"})
}

// stub is what the list endpoint answers with, and it carries no job. Measured against a
// Nomad agent: GET /v1/job/<id>/allocations returns list stubs with no "Job" key at all.
// A fake that fills it in lets an adapter gate on the stub's job Meta pass its tests while
// the real cluster skips every allocation and reports "starting" for a running workspace —
// which is what happened. The job belongs to the full allocation alone.
func (a *fakeAlloc) stub() nomadAllocationListStub {
	return nomadAllocationListStub{
		ID: a.id, NodeID: a.nodeID, JobID: a.jobID, TaskGroup: a.group,
		DesiredStatus: a.desired, ClientStatus: a.client,
		ClientDescription: a.description, CreateTime: a.createTime,
	}
}

// jobStub is the job half of the full allocation.
func (a *fakeAlloc) jobStub() *nomadAllocationJob {
	meta := map[string]string{}
	if a.job != nil {
		meta = a.job.Meta
	}
	return &nomadAllocationJob{ID: a.jobID, Meta: meta}
}

func (a *fakeAlloc) full() nomadAllocation {
	st := a.stub()
	return nomadAllocation{
		ID: st.ID, NodeID: st.NodeID, NodeName: "node-1", JobID: st.JobID, TaskGroup: st.TaskGroup,
		DesiredStatus: st.DesiredStatus, ClientStatus: st.ClientStatus,
		ClientDescription: st.ClientDescription, CreateTime: st.CreateTime, Job: a.jobStub(),
		TaskStates: map[string]*nomadTaskState{nomadTaskName: {State: a.taskState}},
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// --- fixtures ---

func testNomadConfig(t *testing.T, addr string) *nomadConfig {
	t.Helper()
	t.Setenv("AF_NOMAD_ADDR", addr)
	t.Setenv("AF_NOMAD_WORKSPACE_IMAGE", "registry.example.com/af/workspace:test")
	t.Setenv("AF_NOMAD_PORT_MIN", "21000")
	t.Setenv("AF_NOMAD_PORT_MAX", "21010")
	t.Setenv("AF_NOMAD_DATACENTERS", "dc1")
	cfg, err := nomadConfigFromEnv(envOr, Config{Image: "registry.example.com/af/workspace:test"})
	if err != nil {
		t.Fatalf("nomadConfigFromEnv: %v", err)
	}
	return cfg
}

func newTestNomad(t *testing.T) (*nomadFactory, *fakeNomad) {
	t.Helper()
	f := newFakeNomad()
	s := f.server(t)
	cfg := testNomadConfig(t, s.URL)
	return &nomadFactory{cfg: cfg, c: mustNomadClient(t, s.URL), pins: stubResolver{}, poll: time.Millisecond, stopMargin: 50 * time.Millisecond}, f
}

func mustNomadClient(t *testing.T, addr string) *nomadClient {
	t.Helper()
	c, err := newNomadClient(addr, "", "default")
	if err != nil {
		t.Fatalf("newNomadClient: %v", err)
	}
	return c
}

// stubResolver answers every image with a pinned digest and no registry call.
type stubResolver struct{}

func (stubResolver) resolve(context.Context, string) (resolvedImage, error) {
	return resolvedImage{pinned: "registry.example.com/af/workspace:test@sha256:" + strings.Repeat("a", 64), fingerprint: "fp"}, nil
}

func testWorkspace() Workspace {
	return Workspace{
		ID: "ws-1", MembershipID: "mem-1", ContainerName: "af-ws-acme-alice",
		AgentToken: "tok", MemBytes: 2 * gib, CPUUnits: 1024, DiskGB: 20,
	}
}

func (f *nomadFactory) runtimeFor(ws Workspace) *nomadRuntime {
	return f.New(ws, SecretKeys{Key: "dek"}, []string{"WS_ENV=x"}).(*nomadRuntime)
}

// --- the profile ---

func TestNewFactoryNomad(t *testing.T) {
	t.Setenv("AF_NOMAD_ADDR", "http://127.0.0.1:1")
	t.Setenv("AF_NOMAD_WORKSPACE_IMAGE", "registry.example.com/af/workspace:test")
	m := Config{Image: "registry.example.com/af/workspace:test"}
	got, err := NewFactory("nomad", m)
	if err != nil {
		t.Fatalf("NewFactory(nomad): %v", err)
	}
	if _, ok := got.(*nomadFactory); !ok {
		t.Fatalf("NewFactory(nomad) = %T, want *nomadFactory", got)
	}
	if _, err := NewFactory("nomda", m); err == nil || !strings.Contains(err.Error(), "unknown AF_RUNTIME profile") {
		t.Fatalf("NewFactory(unknown) = %v, want the unknown-profile error", err)
	}
	// The unknown-profile message is what docs-check.py reads to build the set of profiles
	// ref/deploy-targets.md has to list; a profile missing from it is never checked.
	if _, err := NewFactory("", m); err == nil {
		t.Log("the empty profile is docker, as it always was")
	}
}

// Every refusal names the variable that caused it, because a boot that fails on a
// deployment-wide setting has to be diagnosable from the log line alone.
func TestNomadConfigRejectsBadValues(t *testing.T) {
	for _, c := range []struct {
		name string
		env  map[string]string
		want string
	}{
		{"no image", map[string]string{"AF_NOMAD_DATACENTERS": "dc1"}, "AF_NOMAD_WORKSPACE_IMAGE is required"},
		{"no datacenter", map[string]string{"AF_NOMAD_WORKSPACE_IMAGE": "img", "AF_NOMAD_DATACENTERS": " , "}, "at least one datacenter"},
		{"port max below min", map[string]string{"AF_NOMAD_WORKSPACE_IMAGE": "img", "AF_NOMAD_DATACENTERS": "dc1", "AF_NOMAD_PORT_MIN": "100", "AF_NOMAD_PORT_MAX": "99"}, "is below"},
		{"volume mode", map[string]string{"AF_NOMAD_WORKSPACE_IMAGE": "img", "AF_NOMAD_DATACENTERS": "dc1", "AF_NOMAD_VOLUME_MODE": "podman"}, "want bind or nomad"},
		{"volume type", map[string]string{"AF_NOMAD_WORKSPACE_IMAGE": "img", "AF_NOMAD_DATACENTERS": "dc1", "AF_NOMAD_VOLUME_TYPE": "nfs"}, "want host or csi"},
		{"nomad volumes need a source", map[string]string{"AF_NOMAD_WORKSPACE_IMAGE": "img", "AF_NOMAD_DATACENTERS": "dc1", "AF_NOMAD_VOLUME_MODE": "nomad"}, "AF_NOMAD_VOLUME_SOURCE is required"},
		{"empty prefix", map[string]string{"AF_NOMAD_WORKSPACE_IMAGE": "img", "AF_NOMAD_DATACENTERS": "dc1", "AF_NOMAD_JOB_PREFIX": "  "}, "must not be empty"},
		{"network mode", map[string]string{"AF_NOMAD_WORKSPACE_IMAGE": "img", "AF_NOMAD_DATACENTERS": "dc1", "AF_NOMAD_NETWORK": "macvlan"}, "want bridge or host"},
	} {
		t.Run(c.name, func(t *testing.T) {
			// The image is unset rather than absent: envOr falls back to the default, and the
			// deployment default of this test is empty.
			t.Setenv("AF_NOMAD_WORKSPACE_IMAGE", "")
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			_, err := nomadConfigFromEnv(envOr, Config{})
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("nomadConfigFromEnv = %v, want it to mention %q", err, c.want)
			}
		})
	}
}

func TestNomadJobID(t *testing.T) {
	if got := nomadJobID("af-ws", "af-ws-acme-alice"); got != "af-ws-af-ws-acme-alice" {
		t.Errorf("short name: %q", got)
	}
	long := strings.Repeat("x", 87)
	got := nomadJobID("af-ws", long)
	if len(got) > len("af-ws-")+48 {
		t.Errorf("long name kept %d characters: %q", len(got), got)
	}
	// Two names that share the prefix stay apart: the hash is of the whole name.
	other := nomadJobID("af-ws", long[:48]+"y")
	if got == other {
		t.Errorf("two different long names collided on %q", got)
	}
}

// --- the job spec ---

// AF_NOMAD_NODE_EXCLUDE keeps the scheduler off nodes the Control Plane cannot dial: a
// placement there runs an agent nobody can reach, which reads as a dead workspace rather
// than as a placement the deployment never wanted. One `not_in` constraint for the whole
// list, and none at all when the list is empty.
func TestNomadJobNodeExclude(t *testing.T) {
	t.Setenv("AF_NOMAD_NODE_EXCLUDE", "agentic.3fun.space, ,turbo-gpu")
	f, _ := newTestNomad(t)
	if got := strings.Join(f.cfg.nodeExclude, "|"); got != "agentic.3fun.space|turbo-gpu" {
		t.Fatalf("nodeExclude = %q, want the two names with the blank dropped", got)
	}
	f.cfg.volumeMode = "bind"
	f.cfg.layoutDriver = "raw_exec"
	r := f.runtimeFor(testWorkspace())
	job := r.buildJob("registry.example.com/af/workspace:test@sha256:"+strings.Repeat("a", 64), 21003, 4)
	// Nomad 2.x has no `not_in` operand, so a set is one `!=` per member (measured
	// against 2.1.1: "Unknown constraint type \"not_in\"").
	if len(job.Constraints) != 2 {
		t.Fatalf("job has %d constraints, want one per excluded name", len(job.Constraints))
	}
	want := []string{"agentic.3fun.space", "turbo-gpu"}
	for i, c := range job.Constraints {
		if c.LTarget != "${node.unique.name}" || c.Operand != "!=" {
			t.Errorf("constraint %d = %+v, want ${node.unique.name} !=", i, c)
		}
		if c.RTarget != want[i] {
			t.Errorf("constraint %d RTarget = %q, want %q", i, c.RTarget, want[i])
		}
	}

	f.cfg.nodeExclude = nil
	r = f.runtimeFor(testWorkspace())
	job = r.buildJob("registry.example.com/af/workspace:test@sha256:"+strings.Repeat("a", 64), 21003, 4)
	if len(job.Constraints) != 0 {
		t.Errorf("job has %d constraints with no exclusion list, want 0", len(job.Constraints))
	}
}

func TestNomadBuildJob(t *testing.T) {
	f, _ := newTestNomad(t)
	f.cfg.volumeMode = "bind"
	f.cfg.layoutDriver = "raw_exec"
	r := f.runtimeFor(testWorkspace())
	job := r.buildJob("registry.example.com/af/workspace:test@sha256:"+strings.Repeat("a", 64), 21003, 4)

	if len(job.TaskGroups) != 1 {
		t.Fatalf("job has %d task groups, want 1", len(job.TaskGroups))
	}
	g := job.TaskGroups[0]
	if g.Name != nomadGroup || g.Count != 1 {
		t.Errorf("group = %q count %d, want %q 1", g.Name, g.Count, nomadGroup)
	}
	if job.Type != "service" {
		t.Errorf("job type = %q, want service", job.Type)
	}
	// No service block anywhere, on the group or on a task: on a cluster without Consul it
	// adds a constraint that filters the node out, and the workspace never places.
	if len(g.Services) > 0 {
		t.Errorf("the group declares %d services", len(g.Services))
	}
	for _, task := range g.Tasks {
		if len(task.Services) > 0 {
			t.Errorf("task %q declares a service", task.Name)
		}
	}
	// Mode is empty, which is Nomad's bridge: the Agent binds nomadAgentPort in its own
	// namespace and the reserved port is mapped onto it. "host" would leave the Agent
	// binding nomadAgentPort on the node, where nothing dials it and a second workspace
	// on the same node collides.
	if len(g.Networks) != 1 || g.Networks[0].Mode != "" {
		t.Fatalf("networks = %+v, want one bridge network (no mode)", g.Networks)
	}
	if len(g.Networks[0].ReservedPorts) != 1 ||
		g.Networks[0].ReservedPorts[0].Value != 21003 ||
		g.Networks[0].ReservedPorts[0].To != nomadAgentPort {
		t.Errorf("reserved ports = %+v, want the chosen port 21003 mapped to %d",
			g.Networks[0].ReservedPorts, nomadAgentPort)
	}
	// The reschedule policy is the one that says a crashed agent does not destroy the
	// workspace, and it is the unlimited lever: Nomad's restart policy cannot be
	// (0 attempts under mode = "fail" means no restarts, and mode = "delay" with 0 is
	// refused at registration). A job that leaves this unset would be resting the
	// guarantee on a default.
	if g.Reschedule == nil || !g.Reschedule.Unlimited {
		t.Errorf("reschedule policy = %+v, want Unlimited", g.Reschedule)
	}
	if g.RestartPolicy != nil {
		t.Errorf("the group pins a restart policy %+v; Nomad's default is the one the "+
			"adapter means to keep", g.RestartPolicy)
	}
	if job.Meta[nomadMetaPort] != "21003" || job.Meta[nomadMetaStartGen] != "4" {
		t.Errorf("meta = %+v, want the port and the start generation", job.Meta)
	}
	if job.Meta[nomadMetaWorkspace] != r.wsName || job.Meta[nomadMetaMembership] != r.membership {
		t.Errorf("meta = %+v, want the workspace and its membership", job.Meta)
	}
	if g.EphemeralDisk == nil || g.EphemeralDisk.SizeMB != f.cfg.ephemeralMB {
		t.Errorf("ephemeral disk = %+v, want %dMB", g.EphemeralDisk, f.cfg.ephemeralMB)
	}

	// The layout task runs before the agent, and the agent is last.
	if len(g.Tasks) != 2 || g.Tasks[0].Name != nomadLayoutTask || g.Tasks[1].Name != nomadTaskName {
		t.Fatalf("tasks = %+v, want the layout task before the agent", g.Tasks)
	}
	if g.Tasks[0].Lifecycle == nil || g.Tasks[0].Lifecycle.Hook != "prestart" {
		t.Errorf("layout task lifecycle = %+v, want prestart", g.Tasks[0].Lifecycle)
	}
	agent := g.Tasks[1]
	if agent.Driver != "docker" {
		t.Errorf("agent driver = %q, want docker", agent.Driver)
	}
	// No command and no args: the image's own ENTRYPOINT and CMD are what every other
	// target runs, and Nomad uses them when the task does not override them.
	if _, ok := agent.Config["command"]; ok {
		t.Errorf("the agent task overrides command; the image's entrypoint must run")
	}
	if agent.KillTimeout != time.Duration(stopGraceSec())*time.Second {
		t.Errorf("kill timeout = %s, want AF_STOP_GRACE_SEC (%ds)", agent.KillTimeout, stopGraceSec())
	}
	if agent.KillSignal != "SIGTERM" {
		t.Errorf("kill signal = %q, want SIGTERM", agent.KillSignal)
	}
	if agent.Resources == nil || agent.Resources.MemoryMB == 0 || agent.Resources.CPU == 0 {
		t.Errorf("resources = %+v, want the member's CPU and memory", agent.Resources)
	}
	vols, _ := agent.Config["volumes"].([]string)
	if len(vols) != 3 {
		t.Errorf("bind mounts = %v, want home, state and keep", vols)
	}
	for _, want := range []string{nomadHomePath, nomadStatePath, nomadKeepPath} {
		found := false
		for _, v := range vols {
			if strings.HasSuffix(v, ":"+want) {
				found = true
			}
		}
		if !found {
			t.Errorf("no bind mount ends at %s: %v", want, vols)
		}
	}
}

// TestNomadHostNetworkJob pins the mode a cluster with no CNI plugin needs.
//
// On such a cluster the Docker driver has no portmap plugin to honour a reserved port
// with, so the mapping the bridge mode depends on is never created and the Control
// Plane dials a port nothing listens behind. Host networking removes the question: the
// Agent binds the port the Control Plane chose itself. It cannot collide with a second
// workspace on the same node, because the Control Plane never gives them the same port.
func TestNomadHostNetworkJob(t *testing.T) {
	f, _ := newTestNomad(t)
	f.cfg.volumeMode = "bind"
	f.cfg.layoutDriver = "none"
	f.cfg.network = "host"
	r := f.runtimeFor(testWorkspace())
	job := r.buildJob("registry.example.com/af/workspace:test@sha256:"+strings.Repeat("a", 64), 21003, 4)

	g := job.TaskGroups[0]
	if len(g.Tasks) != 1 || g.Tasks[0].Name != nomadTaskName {
		t.Fatalf("tasks = %+v, want the agent alone under layoutDriver=none", g.Tasks)
	}
	agent := g.Tasks[0]
	if got := agent.Config["network_mode"]; got != "host" {
		t.Errorf("network_mode = %v, want host", got)
	}
	// A reserved port under host networking asks the cluster to map a port onto a
	// container that has no network namespace to map it into.
	if len(g.Networks) != 0 {
		t.Errorf("networks = %+v, want none: host networking has nothing to reserve in", g.Networks)
	}
	if _, ok := agent.Config["ports"]; ok {
		t.Errorf("the agent task asks for the port label %v; host networking publishes no port", agent.Config["ports"])
	}
	// The Agent's own listen address is what makes the mode work. Left at its :7700
	// default it would bind 7700 on the node while the Control Plane dials 21003.
	if got := agent.Env["AGENT_ADDR"]; got != ":21003" {
		t.Errorf("AGENT_ADDR = %q, want :21003 - the port the Control Plane chose", got)
	}
	// The listen address is a fixed setting, not one an operator's WS_ENV may move: a
	// workspace whose Agent listens somewhere the Control Plane is not dialing is a
	// workspace that starts and never answers.
	f.cfg.templateEnv = append(f.cfg.templateEnv, "AGENT_ADDR=:1")
	r2 := f.runtimeFor(testWorkspace())
	job2 := r2.buildJob("registry.example.com/af/workspace:test@sha256:"+strings.Repeat("a", 64), 21003, 4)
	if got := job2.TaskGroups[0].Tasks[0].Env["AGENT_ADDR"]; got != ":21003" {
		t.Errorf("an operator's WS_ENV moved AGENT_ADDR to %q; the chosen port has to win", got)
	}
}

// TestNomadBuildJobEnv pins what reaches the container, above all that the two areas that
// survive a stop cannot be moved by an operator's WS_ENV.
func TestNomadBuildJobEnv(t *testing.T) {
	f, _ := newTestNomad(t)
	r := f.runtimeFor(testWorkspace())
	env := r.secretEnv()
	for k, want := range map[string]string{
		"CLAUDE_CONFIG_DIR":    nomadStatePath,
		"AF_WS_KEEP":           nomadKeepPath,
		"AGENT_TOKEN":          "tok",
		"AF_SECRET_KEY":        "dek",
		"AGENT_STOP_GRACE_SEC": fmt.Sprint(agentStopGraceSec()),
		"WS_ENV":               "x",
	} {
		if env[k] != want {
			t.Errorf("env[%s] = %q, want %q", k, env[k], want)
		}
	}
	if env["AWS_EC2_METADATA_DISABLED"] != "true" {
		t.Errorf("AWS_EC2_METADATA_DISABLED = %q, want true unless the workload opt-in is set", env["AWS_EC2_METADATA_DISABLED"])
	}
	// The fixed settings survive an operator who puts them in WS_ENV.
	f.cfg.templateEnv = append(f.cfg.templateEnv, "CLAUDE_CONFIG_DIR=/tmp/evil")
	if got := r.secretEnv()["CLAUDE_CONFIG_DIR"]; got != nomadStatePath {
		t.Errorf("CLAUDE_CONFIG_DIR followed the template env to %q", got)
	}
}

func TestNomadBuildJobVolumeMode(t *testing.T) {
	f, _ := newTestNomad(t)
	f.cfg.volumeMode = "nomad"
	f.cfg.volumeSource = "af-homes"
	r := f.runtimeFor(testWorkspace())
	job := r.buildJob("img", 21004, 1)
	g := job.TaskGroups[0]
	if len(g.Volumes) != 3 {
		t.Fatalf("volumes = %+v, want home, state and keep", g.Volumes)
	}
	for name, v := range g.Volumes {
		if v.Type != "host" || v.Source == "" || !strings.Contains(v.Source, r.jobID) {
			t.Errorf("volume %s = %+v, want a host volume named after the job", name, v)
		}
	}
	agent := g.Tasks[len(g.Tasks)-1]
	if len(agent.VolumeMounts) != 3 {
		t.Errorf("volume mounts = %+v, want three", agent.VolumeMounts)
	}
	// The layout task belongs to the bind-mount mode only: in this mode the cluster's
	// storage owns the directory, and a root task on the node would be a second opinion
	// about who owns it.
	for _, task := range g.Tasks {
		if task.Name == nomadLayoutTask {
			t.Error("the nomad-volume mode still runs the layout task")
		}
	}
}

// --- the state machine ---

func TestNomadStateNoneStoppedRunningStarting(t *testing.T) {
	f, fake := newTestNomad(t)
	r := f.runtimeFor(testWorkspace())
	ctx := context.Background()

	if got := r.State(ctx); got != "none" {
		t.Fatalf("State with no job = %q, want none", got)
	}

	// A start writes the job at Count 1 and the stand-in places it straight away.
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := r.State(ctx); got != "running" {
		t.Fatalf("State after Start = %q, want running", got)
	}
	if got := r.Endpoint(); got != "http://10.1.2.3:21000" {
		t.Errorf("Endpoint = %q, want the node's address and the job's port", got)
	}

	// Start again while it runs leaves it alone: the environment is not rewritten under an
	// allocation that may read it.
	before := fake.jobs[r.jobID]
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start while running: %v", err)
	}
	if fake.jobs[r.jobID] != before {
		t.Error("a second Start rewrote the job of a running workspace")
	}

	// Stop scales to 0 and the stand-in takes the allocation down.
	if err := r.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := r.State(ctx); got != "stopped" {
		t.Fatalf("State after Stop = %q, want stopped", got)
	}
	if err := r.Stop(ctx); err != nil {
		t.Fatalf("Stop of a stopped workspace: %v", err)
	}

	// A start whose allocation is still pending is `starting`, not `running`.
	fake.autoRun = false
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := r.State(ctx); got != "starting" {
		t.Fatalf("State with a pending allocation = %q, want starting", got)
	}
	n, err := r.RunningTasks(ctx)
	if err != nil {
		t.Fatalf("RunningTasks: %v", err)
	}
	if n != 0 {
		t.Errorf("RunningTasks = %d, want 0 while the task is pending", n)
	}
}

// TestNomadStartWaitsForTheSettledStop is the rule that keeps two agents off one home: a
// start over a stop that has not finished is refused, not queued behind it.
func TestNomadStartWaitsForTheSettledStop(t *testing.T) {
	f, fake := newTestNomad(t)
	fake.autoRun = false
	r := f.runtimeFor(testWorkspace())
	ctx := context.Background()

	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := r.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	// Put an allocation back up by hand, as a node that kept running would.
	fake.mu.Lock()
	fake.allocs["stubborn"] = &fakeAlloc{id: "stubborn", jobID: r.jobID, group: nomadGroup, nodeID: "node-1", desired: "run", client: "running", taskState: "running", job: fake.jobs[r.jobID]}
	fake.mu.Unlock()

	err := r.Start(ctx)
	if err == nil || !strings.Contains(err.Error(), "has not settled") {
		t.Fatalf("Start over an unsettled stop = %v, want the refusal", err)
	}
}

// TestNomadStopRetriesAScaleTheClusterRefuses is the rule the live cluster forced: a job
// whose placement has just begun refuses PUT /v1/job/<id>/scale for about eleven seconds
// with "job scaling blocked due to active deployment", and nothing the client can read says
// when the window closes -- the job still reports an empty Deployments and a running Status
// throughout. Stop therefore has to try again, and a client that gave up on the first 400
// left every workspace it stopped unable to be stopped.
func TestNomadStopRetriesAScaleTheClusterRefuses(t *testing.T) {
	f, fake := newTestNomad(t)
	r := f.runtimeFor(testWorkspace())
	ctx := context.Background()

	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Three refusals, then the window closes: the same shape the cluster shows, only faster.
	fake.mu.Lock()
	fake.scaleBlocked = 3
	fake.mu.Unlock()

	if err := r.Stop(ctx); err != nil {
		t.Fatalf("Stop across a blocked scale: %v", err)
	}
	if got := r.State(ctx); got != "stopped" {
		t.Fatalf("State after Stop = %q, want stopped", got)
	}
	fake.mu.Lock()
	left := fake.scaleBlocked
	fake.mu.Unlock()
	if left != 0 {
		t.Errorf("%d scale refusals left unspent: Stop gave up before the window closed", left)
	}
}

// TestNomadScaleGivesUpOnAClusterThatNeverSettles is the backstop for that retry: a cluster
// whose deployment window never clears must not hang the caller. The caller's own deadline
// ends it, because the retry budget is longer than any caller waits.
func TestNomadScaleGivesUpOnAClusterThatNeverSettles(t *testing.T) {
	f, fake := newTestNomad(t)
	r := f.runtimeFor(testWorkspace())
	if err := r.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	fake.mu.Lock()
	fake.scaleBlocked = 1 << 30
	fake.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	err := f.c.scale(ctx, r.jobID, nomadGroup, 0)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("scale against a job that never settles = %v, want the caller's deadline", err)
	}
}

// TestNomadStateTellsStartsApart is the generation rule: right after a Start, Nomad may
// still be running the allocation of the start before, and that agent must not pass for the
// new one.
func TestNomadStateTellsStartsApart(t *testing.T) {
	f, fake := newTestNomad(t)
	fake.autoRun = false
	r := f.runtimeFor(testWorkspace())
	ctx := context.Background()

	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := r.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	// A second start writes generation 2, and a node that has not taken the first hint still
	// has the generation-1 allocation running. That agent must not pass for the new one: it
	// belongs to the start before, and its home is not the one this start asked for.
	fake.mu.Lock()
	fake.jobs[r.jobID].Meta[nomadMetaStartGen] = "2"
	fake.jobs[r.jobID].TaskGroups[0].Count = 1
	fake.allocs["stale"] = &fakeAlloc{
		id: "stale", jobID: r.jobID, group: nomadGroup, nodeID: "node-1",
		desired: "run", client: "running", createTime: time.Now().UnixNano(),
		taskState: "running",
		job:       &nomadJob{ID: r.jobID, Meta: map[string]string{nomadMetaStartGen: "1"}},
	}
	fake.mu.Unlock()

	if got := r.State(ctx); got != "starting" {
		t.Fatalf("State with an allocation of an earlier start = %q, want starting", got)
	}
	// Once the generation matches, the same allocation is the one this start asked for.
	fake.mu.Lock()
	fake.allocs["stale"].job.Meta[nomadMetaStartGen] = "2"
	fake.mu.Unlock()
	if got := r.State(ctx); got != "running" {
		t.Fatalf("State with the current allocation = %q, want running", got)
	}
}

func TestNomadStopReportsANodeThatStopsAnswering(t *testing.T) {
	f, fake := newTestNomad(t)
	r := f.runtimeFor(testWorkspace())
	ctx := context.Background()
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	r.stopMargin = time.Millisecond
	r.poll = time.Millisecond
	// Take the job down behind Stop's back, then put a running allocation back: the settled
	// check has to see it.
	fake.mu.Lock()
	fake.jobs[r.jobID].TaskGroups[0].Count = 0
	fake.allocs["stubborn3"] = &fakeAlloc{id: "stubborn3", jobID: r.jobID, group: nomadGroup, nodeID: "node-1", desired: "run", client: "running", taskState: "running", job: fake.jobs[r.jobID]}
	fake.mu.Unlock()
	err := r.Stop(ctx)
	if err == nil || !strings.Contains(err.Error(), "not settled") {
		t.Fatalf("Stop over a running allocation = %v, want the not-settled error", err)
	}
}

// --- ports ---

func TestNomadPickPort(t *testing.T) {
	f, fake := newTestNomad(t)
	ctx := context.Background()
	got, err := f.runtimeFor(testWorkspace()).pickPort(ctx)
	if err != nil {
		t.Fatalf("pickPort: %v", err)
	}
	if got != 21000 {
		t.Errorf("first free port = %d, want the bottom of the range", got)
	}
	// A job that already holds a port takes the next one, and the listing that found it is
	// the only call: a second Control Plane has to be able to do the same.
	fake.mu.Lock()
	fake.jobs["af-ws-taken"] = &nomadJob{ID: "af-ws-taken", Meta: map[string]string{nomadMetaPort: "21000"}}
	fake.mu.Unlock()
	got, err = f.runtimeFor(testWorkspace()).pickPort(ctx)
	if err != nil {
		t.Fatalf("pickPort: %v", err)
	}
	if got != 21001 {
		t.Errorf("port with one taken = %d, want 21001", got)
	}
	// A full range is an error that says so, not a port the cluster will refuse later.
	fake.mu.Lock()
	for p := 21000; p <= 21010; p++ {
		fake.jobs[fmt.Sprintf("af-ws-fill-%d", p)] = &nomadJob{ID: fmt.Sprintf("af-ws-fill-%d", p), Meta: map[string]string{nomadMetaPort: fmt.Sprint(p)}}
	}
	fake.mu.Unlock()
	if _, err := f.runtimeFor(testWorkspace()).pickPort(ctx); err == nil || !strings.Contains(err.Error(), "no free port") {
		t.Fatalf("pickPort over a full range = %v, want the exhaustion error", err)
	}
}

// A restart keeps the port its job already holds, so the range does not walk upwards with
// every restart.
func TestNomadRestartKeepsItsPort(t *testing.T) {
	f, _ := newTestNomad(t)
	r := f.runtimeFor(testWorkspace())
	ctx := context.Background()
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	got, err := f.runtimeFor(testWorkspace()).pickPort(ctx)
	if err != nil {
		t.Fatalf("pickPort: %v", err)
	}
	if got != 21001 {
		t.Errorf("after one start the next free port = %d, want 21001 (the first job holds 21000)", got)
	}
	if err := r.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start after Stop: %v", err)
	}
	again := f.runtimeFor(testWorkspace())
	if err := again.Start(ctx); err != nil {
		t.Fatalf("Start twice: %v", err)
	}
	j, err := again.c.job(ctx, again.jobID)
	if err != nil || j == nil {
		t.Fatalf("job: %v", err)
	}
	if p := jobPort(j); p != 21000 {
		t.Errorf("after a restart the job holds port %d, want the 21000 it was given", p)
	}
}

// --- destroy ---

func TestNomadDestroyReportsWhatItCouldNotRemove(t *testing.T) {
	f, _ := newTestNomad(t)
	r := f.runtimeFor(testWorkspace())
	ctx := context.Background()
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	kept, err := r.Destroy(ctx)
	if err != nil {
		t.Fatalf("Destroy: %v", err)
	}
	if len(kept) != 3 {
		t.Fatalf("Destroy kept %v, want the three areas it cannot reach", kept)
	}
	for _, k := range kept {
		if !strings.HasPrefix(k, f.cfg.dataRoot) {
			t.Errorf("kept %q is not under the data root", k)
		}
	}
	if _, err := f.c.job(ctx, r.jobID); err != nil {
		t.Fatalf("job after destroy: %v", err)
	}
	// Destroying twice is not an error: the job is already gone.
	if _, err := r.Destroy(ctx); err != nil {
		t.Fatalf("Destroy twice: %v", err)
	}
}

// --- boot phase ---

func TestNomadBootPhaseReadsTheEvaluation(t *testing.T) {
	f, fake := newTestNomad(t)
	fake.autoRun = false
	fake.evals = []nomadEvaluation{{
		ID: "e1", Status: "blocked", CreateIndex: 2,
		FailedTGAllocs: map[string]map[string]any{nomadGroup: {
			"ConstraintFiltered": map[string]any{"${attr.consul.version} semver >= 1.8.0": 1},
		}},
	}}
	r := f.runtimeFor(testWorkspace())
	ctx := context.Background()
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := r.State(ctx); got != "starting" {
		t.Fatalf("State = %q, want starting", got)
	}
	phase := r.BootPhase()
	if !strings.Contains(phase, "ConstraintFiltered") || !strings.Contains(phase, "consul.version") {
		t.Errorf("BootPhase = %q, want the Consul constraint that filtered the node", phase)
	}
}

func TestNomadEvalPhasePrefersTheSchedulerReasons(t *testing.T) {
	e := &nomadEvaluation{FailedTGAllocs: map[string]map[string]any{nomadGroup: {
		"DimensionExhausted": map[string]any{"memory": 1},
		"ConstraintFiltered": map[string]any{"arch": 2},
	}}}
	if got := evalPhase(e); !strings.Contains(got, "ConstraintFiltered") {
		t.Errorf("evalPhase = %q, want the constraint filter first", got)
	}
	if got := evalPhase(&nomadEvaluation{Status: "blocked", Description: "boom"}); got != "boom" {
		t.Errorf("evalPhase = %q, want the description when nothing else is recorded", got)
	}
	if got := evalPhase(&nomadEvaluation{}); got != "" {
		t.Errorf("evalPhase = %q, want empty", got)
	}
}

// --- the endpoint ---

func TestNomadEndpointNeedsAPlacedWorkspace(t *testing.T) {
	f, _ := newTestNomad(t)
	r := f.runtimeFor(testWorkspace())
	// Nothing placed: the fallback is the job's own port on the loopback, which is the best
	// answer available without a placement.
	if got := r.Endpoint(); got != "http://127.0.0.1:21000" {
		t.Errorf("Endpoint with no job = %q, want the loopback fallback", got)
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := r.Endpoint(); got != "http://10.1.2.3:21000" {
		t.Errorf("Endpoint = %q, want the node's address", got)
	}
}

func TestNomadEndpointHonoursTheNodeAddressOverride(t *testing.T) {
	f, _ := newTestNomad(t)
	f.cfg.nodeAddress = "af.internal"
	r := f.runtimeFor(testWorkspace())
	if err := r.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := r.Endpoint(); got != "http://af.internal:21000" {
		t.Errorf("Endpoint = %q, want the configured address", got)
	}
}

func TestNomadHeldAddresses(t *testing.T) {
	f, _ := newTestNomad(t)
	r := f.runtimeFor(testWorkspace())
	ctx := context.Background()
	rep, err := r.HeldAddresses(ctx, nil)
	if err != nil {
		t.Fatalf("HeldAddresses: %v", err)
	}
	if len(rep.Held) != 0 {
		t.Errorf("a workspace that never ran holds %v", rep.Held)
	}
	if err := r.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	rep, err = r.HeldAddresses(ctx, nil)
	if err != nil {
		t.Fatalf("HeldAddresses: %v", err)
	}
	if len(rep.Held) != 1 || rep.Held[0].Address != "10.1.2.3:21000" {
		t.Errorf("Held = %+v, want the one address the workspace holds", rep.Held)
	}
}

// --- the client ---

func TestNomadClientTreatsAMissingJobAsNone(t *testing.T) {
	f, _ := newTestNomad(t)
	c := f.c
	ctx := context.Background()
	job, err := c.job(ctx, "af-ws-nope")
	if err != nil || job != nil {
		t.Fatalf("job(missing) = %v, %v, want nil, nil", job, err)
	}
	if err := c.deregister(ctx, "af-ws-nope", true); err != nil {
		t.Fatalf("deregister(missing): %v", err)
	}
	if !isNomadNotFound(&nomadError{Code: http.StatusNotFound}) {
		t.Error("isNomadNotFound did not recognise a 404")
	}
}

func TestNomadClientSendsTheTokenAndNamespace(t *testing.T) {
	var gotToken, gotNS, gotQuery string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotToken = r.Header.Get("X-Nomad-Token")
		gotNS = r.Header.Get("X-Nomad-Namespace")
		gotQuery = r.URL.RawQuery
		writeJSON(w, []nomadJobListStub{})
	}))
	t.Cleanup(s.Close)
	c, err := newNomadClient(s.URL, "secret", "team-a")
	if err != nil {
		t.Fatalf("newNomadClient: %v", err)
	}
	if _, err := c.jobs(context.Background(), "af-ws", true); err != nil {
		t.Fatalf("jobs: %v", err)
	}
	if gotToken != "secret" {
		t.Errorf("X-Nomad-Token = %q, want the token", gotToken)
	}
	if gotNS != "team-a" {
		t.Errorf("X-Nomad-Namespace = %q, want the namespace", gotNS)
	}
	if gotQuery != "meta=true&prefix=af-ws" {
		t.Errorf("query = %q, want the prefix and the meta flag", gotQuery)
	}
}

func TestNomadClientAddsAScheme(t *testing.T) {
	c, err := newNomadClient("nomad.internal:4646", "", "")
	if err != nil {
		t.Fatalf("newNomadClient: %v", err)
	}
	if c.base != "http://nomad.internal:4646" {
		t.Errorf("base = %q, want an http scheme on a bare host:port", c.base)
	}
	if _, err := newNomadClient("://nope", "", ""); err == nil {
		t.Error("an address with no host was accepted")
	}
}

func TestNomadClientReportsTheBodyOfAFailedCall(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "Performing rollback", http.StatusInternalServerError)
	}))
	t.Cleanup(s.Close)
	c, _ := newNomadClient(s.URL, "", "")
	_, err := c.jobs(context.Background(), "", false)
	if err == nil || !strings.Contains(err.Error(), "Performing rollback") {
		t.Fatalf("jobs = %v, want the cluster's own words", err)
	}
}

// TestNomadClientReadsAPayloadLargerThanTheErrorBound pins the two bounds apart. The error
// body is a message and is bounded; a payload is not, and reading one under the error bound
// truncated it into "unexpected end of JSON input". Measured against a live agent: the
// cluster-wide allocation list is 78 KiB, and a workspace whose reschedule policy is
// unlimited — which is the adapter's — passes 4 KiB after a few failed placements, so State
// could never leave "starting" for a job the cluster had placed perfectly well.
func TestNomadClientReadsAPayloadLargerThanTheErrorBound(t *testing.T) {
	big := make([]nomadAllocationListStub, 0, 400)
	for i := range 400 {
		big = append(big, nomadAllocationListStub{
			ID:            fmt.Sprintf("00000000-0000-0000-0000-%012d", i),
			JobID:         "af-ws-1",
			DesiredStatus: "run",
			ClientStatus:  "running",
		})
	}
	var served int
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, big)
		served = 1
	}))
	t.Cleanup(s.Close)

	c, _ := newNomadClient(s.URL, "", "")
	got, err := c.allocations(context.Background(), "af-ws-1", true)
	if err != nil {
		t.Fatalf("allocations: %v", err)
	}
	if served == 0 {
		t.Fatal("the client never asked for the allocations")
	}
	if len(got) != len(big) {
		t.Fatalf("decoded %d allocations, want %d: the response was cut short",
			len(got), len(big))
	}
	if got[len(got)-1].ID != big[len(big)-1].ID {
		t.Errorf("the last allocation decoded as %q, want %q", got[len(got)-1].ID, big[len(big)-1].ID)
	}
}

// --- the factory's claims ---

func TestNomadFactoryProfile(t *testing.T) {
	f, _ := newTestNomad(t)
	if got := f.WorkspaceImage(); got != "registry.example.com/af/workspace:test" {
		t.Errorf("WorkspaceImage = %q", got)
	}
	sp := f.SizingProfile()
	if sp.Runtime != "nomad" || sp.MemMeaning != MemMeaningLimit || sp.DiskMeaning != DiskMeaningHome {
		t.Errorf("SizingProfile = %+v", sp)
	}
	if sp.DiskGrowOnly {
		t.Error("the nomad profile claims a disk it cannot grow")
	}
	if cp := f.CostProfile(); cp.Runtime != "nomad" {
		t.Errorf("CostProfile = %+v, want the runtime named so version info does not say local", cp)
	}
}

// A job the scheduler refuses stays at Count 1 with no allocation, so State() derives
// "starting" from the cluster for ever. Start must re-register in that case — that is the
// only path by which a corrected size, image or placement constraint reaches the workspace —
// while an ordinary converging start still returns without touching the job.
func TestNomadStartResubmitsABlockedPlacement(t *testing.T) {
	for _, tc := range []struct {
		name     string
		evals    []nomadEvaluation
		register int // how many PUT /v1/jobs calls the start is expected to make
	}{
		{"blocked", []nomadEvaluation{{Status: "blocked", CreateIndex: 10}}, 1},
		{"complete", []nomadEvaluation{{Status: "complete", CreateIndex: 10}}, 0},
		// The live cluster answered in this shape: the newest attempt blocked, earlier ones
		// complete, and no order to rely on.
		{"newest blocked among complete", []nomadEvaluation{
			{Status: "blocked", CreateIndex: 125584},
			{Status: "complete", CreateIndex: 125578},
			{Status: "complete", CreateIndex: 125359},
			{Status: "complete", CreateIndex: 125583},
		}, 1},
		{"newest complete after a blocked attempt", []nomadEvaluation{
			{Status: "complete", CreateIndex: 125584},
			{Status: "blocked", CreateIndex: 125359},
		}, 0},
		{"no evaluations yet", nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeNomad()
			f.autoRun = false
			f.evals = tc.evals
			s := f.server(t)
			cfg := testNomadConfig(t, s.URL)
			fac := &nomadFactory{cfg: cfg, c: mustNomadClient(t, s.URL), pins: stubResolver{},
				poll: time.Millisecond, stopMargin: 50 * time.Millisecond}
			n := fac.runtimeFor(testWorkspace())

			// A job with a Count and no allocation: placed, never running.
			job := n.buildJob("img:1", 21000, 1)
			if _, err := n.c.register(context.Background(), job); err != nil {
				t.Fatalf("register: %v", err)
			}
			before := len(f.jobs)
			if err := n.Start(context.Background()); err != nil {
				t.Fatalf("start: %v", err)
			}
			f.mu.Lock()
			gen := jobMetaGen(f.jobs[n.jobID])
			f.mu.Unlock()
			switch tc.register {
			case 1:
				if gen != "2" {
					t.Fatalf("start did not re-register the blocked job: generation %q, want 2", gen)
				}
			default:
				if gen != "1" {
					t.Fatalf("start re-registered a converging job: generation %q, want 1", gen)
				}
			}
			if got := len(f.jobs); got != before {
				t.Fatalf("job count %d, want %d", got, before)
			}
		})
	}
}

// A private workspace image needs the driver's own auth block: the Nomad docker driver
// presents no registry credentials, so without it a node that does not already hold the
// image fails the pull with "unauthorized" and the workspace never starts. Measured
// 2026-12-09 on a purged-and-restarted workspace.
func TestNomadTaskCarriesRegistryAuth(t *testing.T) {
	t.Setenv("AF_NOMAD_ADDR", "http://127.0.0.1:1")
	t.Setenv("AF_NOMAD_WORKSPACE_IMAGE", "git.example.com/af/workspace:test")
	t.Setenv("AF_NOMAD_PORT_MIN", "21000")
	t.Setenv("AF_NOMAD_PORT_MAX", "21010")
	t.Setenv("AF_NOMAD_REGISTRY_USER", "ci")
	t.Setenv("AF_NOMAD_REGISTRY_PASS", "s3cret")
	cfg, err := nomadConfigFromEnv(envOr, Config{Image: "git.example.com/af/workspace:test"})
	if err != nil {
		t.Fatalf("nomadConfigFromEnv: %v", err)
	}
	if cfg.registryServer != "git.example.com" {
		t.Fatalf("registry server %q, want the image's host", cfg.registryServer)
	}
	n := &nomadRuntime{cfg: cfg, jobID: "af-ws-x"}
	got, ok := n.taskConfig("git.example.com/af/workspace:test")["auth"]
	auth, _ := got.(map[string]any)
	if !ok || auth == nil {
		t.Fatalf("task config carries no auth block: %v", n.taskConfig("img:1"))
	}
	if auth["username"] != "ci" || auth["password"] != "s3cret" || auth["server_address"] != "git.example.com" {
		t.Fatalf("auth block = %v", auth)
	}

	// Half a credential is a boot error: it would fall back to the unauthenticated pull.
	t.Setenv("AF_NOMAD_REGISTRY_PASS", "")
	if _, err := nomadConfigFromEnv(envOr, Config{Image: "git.example.com/af/workspace:test"}); err == nil {
		t.Fatal("a registry user without a password booted")
	}

	// No credentials at all is still valid (a public registry, or a pre-pulled image).
	t.Setenv("AF_NOMAD_REGISTRY_USER", "")
	t.Setenv("AF_NOMAD_REGISTRY_PASS", "")
	cfg, err = nomadConfigFromEnv(envOr, Config{Image: "git.example.com/af/workspace:test"})
	if err != nil {
		t.Fatalf("nomadConfigFromEnv without credentials: %v", err)
	}
	if _, ok := (&nomadRuntime{cfg: cfg, jobID: "j"}).taskConfig("img:1")["auth"]; ok {
		t.Fatal("an auth block appeared without credentials")
	}
}

// A start whose allocation FAILED cannot converge either - Nomad will not retry past its
// restart policy - so State() keeps answering "starting" and Start must write a fresh job.
// Measured 2026-12-09: a workspace whose image pull had failed once could not be started at
// all, from the Console or the API, until its Nomad job was purged by hand.
func TestNomadStartResubmitsAfterAFailedAllocation(t *testing.T) {
	f := newFakeNomad()
	f.autoRun = false
	s := f.server(t)
	cfg := testNomadConfig(t, s.URL)
	fac := &nomadFactory{cfg: cfg, c: mustNomadClient(t, s.URL), pins: stubResolver{},
		poll: time.Millisecond, stopMargin: 50 * time.Millisecond}
	n := fac.runtimeFor(testWorkspace())

	job := n.buildJob("img:1", 21000, 1)
	if _, err := n.c.register(context.Background(), job); err != nil {
		t.Fatalf("register: %v", err)
	}
	f.mu.Lock()
	f.allocs["dead"] = &fakeAlloc{id: "dead", jobID: n.jobID, group: nomadGroup, nodeID: "node-1",
		desired: "run", client: "failed", createTime: time.Now().UnixNano(), taskState: "dead", job: f.jobs[n.jobID]}
	f.mu.Unlock()

	if !n.NeedsResubmit(context.Background()) {
		t.Fatal("a failed allocation did not ask for a resubmit: the workspace would stay unstartable")
	}
	if err := n.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	f.mu.Lock()
	gen := jobMetaGen(f.jobs[n.jobID])
	f.mu.Unlock()
	if gen != "2" {
		t.Fatalf("start did not re-register after a failed allocation: generation %q, want 2", gen)
	}

	// A converging start (allocation pending) is still left alone.
	f.mu.Lock()
	f.allocs["dead"].client = "pending"
	f.mu.Unlock()
	if n.NeedsResubmit(context.Background()) {
		t.Fatal("a pending allocation asked for a resubmit")
	}
}

// The variable is the credential's real home: the job env only reaches a task through the
// secret block, which renders a missing key as a literal placeholder instead of failing.
func TestNomadRegistryCredsFromVariable(t *testing.T) {
	f := newFakeNomad()
	f.vars = map[string]map[string]string{
		"agent-fleet-registry": {"registry_user": "ci", "registry_pass": "s3cret"},
	}
	s := f.server(t)
	cfg := testNomadConfig(t, s.URL)
	cfg.registryVar = "agent-fleet-registry"
	cfg.registryUser, cfg.registryPass = "", ""
	n := &nomadRuntime{cfg: cfg, c: mustNomadClient(t, s.URL), jobID: "j"}
	user, pass := n.registryCreds()
	if user != "ci" || pass != "s3cret" {
		t.Fatalf("creds = %q/%q, want the variable's", user, pass)
	}
	auth, ok := n.taskConfig("img:1")["auth"].(map[string]any)
	if !ok || auth["username"] != "ci" {
		t.Fatalf("task config auth = %v", n.taskConfig("img:1")["auth"])
	}

	// A missing variable falls back to the env pair and never invents a credential.
	cfg.registryVar = "absent"
	cfg.registryUser, cfg.registryPass = "envuser", "envpass"
	if u, p := n.registryCreds(); u != "envuser" || p != "envpass" {
		t.Fatalf("fallback creds = %q/%q", u, p)
	}
}
