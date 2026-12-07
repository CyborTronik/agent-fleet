// The nomad adapter against a real cluster: the live harness of ADR 0150.
//
// The unit suite (runtime_nomad_test.go) drives a fake cluster that models the scheduler,
// so it proves the adapter's reads, its state machine and the shape of the job it writes.
// It cannot prove what a fake cannot: that the cluster accepts the job, that the workspace
// places, that the reserved port is mapped onto the Agent's listener, and that a stop
// settles. This one has a real client, a real driver and a real image, so it proves those.
//
// Opt-in, because it places work on a cluster the operator owns:
//
//	AF_NOMAD_LIVE=1 go test -run 'TestNomadLive' -v -timeout 30m ./internal/runtime/
//
// with AF_NOMAD_* set as in deploy/nomad/README.md. AF_NOMAD_WORKSPACE_IMAGE must name an
// image the *node* can pull: Nomad's container driver asks the daemon to pull before it
// starts anything, so an image that exists only on the node's disk is refused.
//
// AF_NOMAD_LIVE_STUB=1 drops that requirement. The harness then rewrites the agent task of
// each job it starts to a raw_exec stub, so the lifecycle — register, evaluate, place,
// port, State, Scale, restart — runs against a real cluster with no container runtime and
// no image pull. It is for a host whose runtime cannot place a Docker task at all; see
// nomadLiveStubAgent for what it gives up.
//
// Every job the harness creates is named live-<random> under the job prefix and removed by
// Destroy when its test ends.
package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// liveNomadEnv is the environment the harness reads. Every one of them is the operator's
// own deployment setting, so nothing here invents a value: an unset AF_NOMAD_* is the
// harness's business, not the adapter's.
func liveNomadEnv(t *testing.T) {
	t.Helper()
	if os.Getenv("AF_NOMAD_LIVE") != "1" {
		t.Skip("AF_NOMAD_LIVE is not 1; the nomad live harness is opt-in")
	}
	// The harness names its own jobs so a run cannot collide with a real workspace's.
	t.Setenv("AF_NOMAD_JOB_PREFIX", "af-live-")
	// The CP's own registry credentials are not the node's; pinning is best effort there
	// and the node pulls with its own. Leaving it on would only add a log line.
	t.Setenv("AF_NOMAD_PIN_IMAGE", "false")
	// The layout task chowns bind-mount sources, which needs a client running as root.
	// A harness that has not arranged that should not depend on it.
	t.Setenv("AF_NOMAD_LAYOUT_DRIVER", nomadLayoutDriverNone)
	if liveNomadStub() {
		// The stub task is raw_exec, so nothing pulls an image. The adapter still
		// validates one at boot; this is the placeholder it validates.
		if strings.TrimSpace(os.Getenv("AF_NOMAD_WORKSPACE_IMAGE")) == "" {
			t.Setenv("AF_NOMAD_WORKSPACE_IMAGE", "alpine:latest")
		}
		return
	}
	if strings.TrimSpace(os.Getenv("AF_NOMAD_WORKSPACE_IMAGE")) == "" {
		t.Skip("AF_NOMAD_WORKSPACE_IMAGE is not set; the harness needs an image the node can pull")
	}
}

// liveNomadStub reports whether the harness swaps the agent task for a raw_exec stub,
// which is how the lifecycle runs on a host whose container runtime cannot place.
func liveNomadStub() bool { return os.Getenv("AF_NOMAD_LIVE_STUB") == "1" }

func liveNomadFactory(t *testing.T) RuntimeFactory {
	t.Helper()
	liveNomadEnv(t)
	f, err := NewFactory("nomad", Config{Image: os.Getenv("AF_NOMAD_WORKSPACE_IMAGE")})
	if err != nil {
		t.Fatalf("NewFactory(nomad): %v", err)
	}
	return f
}

// nomadLiveRuntime drives one workspace through the adapter and hands the runtime back.
func nomadLiveRuntime(t *testing.T, f RuntimeFactory) Runtime {
	t.Helper()
	ws := testWorkspace()
	// A name of the harness's own, so a run leaves a job nobody else's prefix covers.
	// The prefix belongs to the job ID alone: nomadJobID prepends it, and a name that
	// already carries it would register as "af-live--af-live-…".
	ws.ContainerName = "live-" + strings.ToLower(t.Name()[len("TestNomadLive"):])
	ws.ID = ws.ContainerName
	rt := f.New(ws, SecretKeys{Key: "live-dek"}, []string{"WS_ENV=AF_LIVE=1"})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if _, err := DestroyRuntime(ctx, rt); err != nil {
			t.Errorf("DestroyRuntime: %v", err)
		}
	})
	return rt
}

// TestNomadLiveLifecycle is the acceptance run of deploy/nomad/README.md, as a test: a
// workspace starts, is reached, stops, starts again on the same port, and is destroyed.
//
// It reads the state the way the Control Plane does — State, Endpoint, RunningTasks — and
// never the cluster's own objects, so a green run means the adapter's view held up.
func TestNomadLiveLifecycle(t *testing.T) {
	f := liveNomadFactory(t)
	rt := nomadLiveRuntime(t, f)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	if got := rt.State(ctx); got != "none" {
		t.Fatalf("State before Start = %q, want %q", got, "none")
	}

	nomadLiveStart(t, ctx, rt, "Start")
	t.Logf("Endpoint after Start: %s", rt.Endpoint())

	// Placement is the slow part and the only part a fake cannot model: the client has to
	// pull the image, start the container, and the Agent has to answer. The bound is
	// generous on purpose — a cold pull of a workspace image is minutes.
	deadline := time.Now().Add(8 * time.Minute)
	var last string
	for time.Now().Before(deadline) {
		last = rt.State(ctx)
		if last == "running" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("State stayed %q until the deadline: %v", last, ctx.Err())
		case <-time.After(3 * time.Second):
		}
	}
	if last != "running" {
		t.Fatalf("State = %q, want running; the workspace never placed", last)
	}

	if ep := rt.Endpoint(); !strings.HasPrefix(ep, "http://") {
		t.Errorf("Endpoint = %q, want an http base URL", ep)
	}
	if tc, ok := rt.(TaskCounter); ok {
		n, err := tc.RunningTasks(ctx)
		if err != nil {
			t.Errorf("RunningTasks: %v", err)
		} else if n != 1 {
			t.Errorf("RunningTasks = %d, want 1", n)
		}
	}

	// A stop settles before a start is allowed: that is the rule the adapter holds, and
	// the reason Stop reports an error instead of queueing behind one.
	if err := rt.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := rt.State(ctx); got != "stopped" {
		t.Errorf("State after Stop = %q, want stopped", got)
	}

	// The restart keeps the port, so the range does not walk upwards with every start.
	before := rt.Endpoint()
	nomadLiveStart(t, ctx, rt, "Start after Stop")
	deadline = time.Now().Add(5 * time.Minute)
	for time.Now().Before(deadline) {
		if rt.State(ctx) == "running" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the workspace did not come back: %v", ctx.Err())
		case <-time.After(3 * time.Second):
		}
	}
	if after := rt.Endpoint(); after != before {
		t.Errorf("Endpoint after the restart = %q, want the port it held (%q)", after, before)
	}
}

// TestNomadLiveJobShape registers the job the adapter builds and reads back what the
// cluster made of it. This is the check that does not need a container to start: the
// reserved port has to come back mapped onto the Agent's listener, which is the whole
// reason the group's network is a bridge and not the host's.
func TestNomadLiveJobShape(t *testing.T) {
	f := liveNomadFactory(t)
	rt := nomadLiveRuntime(t, f)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	if err := rt.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	addr := os.Getenv("AF_NOMAD_ADDR")
	if addr == "" {
		addr = nomadDefaultAddr
	}
	rt2, ok := rt.(*nomadRuntime)
	if !ok {
		t.Fatalf("the nomad factory built a %T, want *nomadRuntime", rt)
	}
	job := liveNomadJob(t, ctx, addr, rt2.jobID)
	if job == nil {
		t.Fatalf("the cluster has no job %q", rt2.jobID)
	}
	if job.Meta[nomadMetaWorkspace] == "" || job.Meta[nomadMetaPort] == "" ||
		job.Meta[nomadMetaStartGen] == "" {
		t.Errorf("job Meta = %+v, want the workspace, the port and the start generation", job.Meta)
	}
	if len(job.TaskGroups) != 1 {
		t.Fatalf("job has %d task groups, want 1", len(job.TaskGroups))
	}
	g := job.TaskGroups[0]
	if len(g.Networks) != 1 {
		t.Fatalf("group has %d networks, want 1", len(g.Networks))
	}
	if g.Networks[0].Mode != "" {
		t.Errorf("network mode = %q, want the bridge (empty)", g.Networks[0].Mode)
	}
	if len(g.Networks[0].ReservedPorts) != 1 {
		t.Fatalf("reserved ports = %+v, want one", g.Networks[0].ReservedPorts)
	}
	rp := g.Networks[0].ReservedPorts[0]
	if rp.Label != nomadPortLabel {
		t.Errorf("reserved port label = %q, want %q", rp.Label, nomadPortLabel)
	}
	if rp.Value <= 0 {
		t.Errorf("reserved port = %+v, want the port the Control Plane chose", rp)
	}
	if rp.To != nomadAgentPort {
		t.Errorf("reserved port maps to %d, want %d: the Agent listens on %d and nothing else",
			rp.To, nomadAgentPort, nomadAgentPort)
	}
	// No service block: on a cluster without Consul it adds a constraint that filters the
	// node out, and the workspace never places.
	if len(g.Services) > 0 {
		t.Errorf("the group declares %d services", len(g.Services))
	}
	for _, task := range g.Tasks {
		if len(task.Services) > 0 {
			t.Errorf("task %q declares a service", task.Name)
		}
	}
}

// liveNomadJob reads a job back with the same client the adapter uses, so the harness sees
// exactly what a second Control Plane would.
func liveNomadJob(t *testing.T, ctx context.Context, addr, jobID string) *nomadJob {
	t.Helper()
	c, err := newNomadClient(addr, os.Getenv("AF_NOMAD_TOKEN"), os.Getenv("AF_NOMAD_NAMESPACE"))
	if err != nil {
		t.Fatalf("newNomadClient: %v", err)
	}
	j, err := c.job(ctx, jobID)
	if err != nil {
		t.Fatalf("read job %q: %v", jobID, err)
	}
	return j
}

// liveNomadAddr is where the harness points, falling back to the adapter's default.
func liveNomadAddr() string {
	if addr := strings.TrimSpace(os.Getenv("AF_NOMAD_ADDR")); addr != "" {
		return addr
	}
	return nomadDefaultAddr
}

// nomadLiveStart starts the workspace and, in stub mode, swaps the agent task for the
// raw_exec stub before the cluster has placed anything.
func nomadLiveStart(t *testing.T, ctx context.Context, rt Runtime, what string) {
	t.Helper()
	if err := rt.Start(ctx); err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if !liveNomadStub() {
		return
	}
	rt2, ok := rt.(*nomadRuntime)
	if !ok {
		t.Fatalf("the nomad factory built a %T, want *nomadRuntime", rt)
	}
	nomadLiveStubAgent(t, ctx, rt2)
}

// nomadLiveStubAgent replaces the agent task of a registered job with a raw_exec stub.
//
// The lifecycle test's only Docker-dependent step is the container reaching "running",
// and that step is Nomad's driver doing its job, not the adapter's. A host whose
// container runtime refuses the cpuset the driver computes cannot place a Docker task
// at all, and then the adapter's whole control loop goes unverified for want of a
// scheduler it does not own. Measured on such a host: a runtime that withholds cores
// refuses every cpuset touching one, while a raw_exec task carrying the same job, the
// same reserved port and the same Meta places and runs.
//
// The stub keeps every step that is the adapter's: the job it built, the port it chose,
// the start generation in its Meta, the State the Control Plane reads and the Scale that
// stops it. What it gives up is the container driver, which TestNomadLiveJobShape still
// checks against a real cluster.
func nomadLiveStubAgent(t *testing.T, ctx context.Context, rt *nomadRuntime) {
	t.Helper()
	c, err := newNomadClient(liveNomadAddr(), os.Getenv("AF_NOMAD_TOKEN"), os.Getenv("AF_NOMAD_NAMESPACE"))
	if err != nil {
		t.Fatalf("newNomadClient: %v", err)
	}
	job, err := c.job(ctx, rt.jobID)
	if err != nil || job == nil {
		t.Fatalf("read job %q: %v", rt.jobID, err)
	}
	if len(job.TaskGroups) != 1 {
		t.Fatalf("job has %d task groups, want 1", len(job.TaskGroups))
	}
	stubbed := 0
	for _, task := range job.TaskGroups[0].Tasks {
		if task.Name != nomadTaskName {
			continue
		}
		task.Driver = "raw_exec"
		task.Config = map[string]any{
			"command": "/bin/sh",
			"args":    []string{"-c", "sleep 3600"},
		}
		stubbed++
	}
	if stubbed != 1 {
		t.Fatalf("job %q has %d tasks named %q, want 1", rt.jobID, stubbed, nomadTaskName)
	}
	if _, err := c.register(ctx, job); err != nil {
		t.Fatalf("register the stub agent task: %v", err)
	}
}

// TestNomadLiveClusterReachable is the cheapest possible check that the harness is pointed
// at a cluster at all: one node, ready, with the driver the adapter is configured for.
func TestNomadLiveClusterReachable(t *testing.T) {
	liveNomadEnv(t)
	addr := os.Getenv("AF_NOMAD_ADDR")
	if addr == "" {
		addr = nomadDefaultAddr
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	nodes, err := liveNomadNodes(ctx, addr)
	if err != nil {
		t.Fatalf("GET %s/v1/nodes: %v", addr, err)
	}
	ready := 0
	for _, n := range nodes {
		if n["Status"] == "ready" {
			ready++
		}
	}
	if ready == 0 {
		t.Fatalf("the cluster has %d nodes and none is ready", len(nodes))
	}
	t.Logf("%d node(s), %d ready", len(nodes), ready)

	driver := os.Getenv("AF_NOMAD_DRIVER")
	if driver == "" {
		driver = nomadDefaultDriver
	}
	var found bool
	for _, n := range nodes {
		id, _ := n["ID"].(string)
		node, err := liveNomadNode(ctx, addr, id)
		if err != nil {
			t.Logf("node %s: %v", id, err)
			continue
		}
		attrs, _ := node["Attributes"].(map[string]any)
		if _, ok := attrs["driver."+driver]; ok {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("no ready node reports driver.%s", driver)
	}
}

func liveNomadNodes(ctx context.Context, addr string) ([]map[string]any, error) {
	var out []map[string]any
	if err := liveNomadGet(ctx, addr+"/v1/nodes", &out); err != nil {
		return nil, err
	}
	return out, nil
}

func liveNomadNode(ctx context.Context, addr, id string) (map[string]any, error) {
	var out map[string]any
	if err := liveNomadGet(ctx, addr+"/v1/node/"+id, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func liveNomadGet(ctx context.Context, url string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	if tok := os.Getenv("AF_NOMAD_TOKEN"); tok != "" {
		req.Header.Set("X-Nomad-Token", tok)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
