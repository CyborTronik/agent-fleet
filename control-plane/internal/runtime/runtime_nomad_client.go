// runtime_nomad_client.go — the Nomad adapter's API client: the standard library's HTTP
// client against the cluster's Nomad endpoint, with no HashiCorp SDK (the same rule as
// runtime_kubernetes_client.go, ADR 0106 decision 10 carried over). It knows how to
// authenticate, namespace and turn a non-2xx reply into an error; the kinds and the fields
// the adapter uses are in runtime_nomad_types.go.
//
// Every call goes to the same address the `nomad` CLI would use, NOMAD_ADDR, so a Control
// Plane running as a Nomad job and one running beside the cluster are configured the same
// way. The token is sent as X-Nomad-Token and never logged.
package runtime

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// nomadDefaultAddr is what the Nomad CLI falls back to. A deployment that runs its Control
// Plane away from the cluster sets AF_NOMAD_ADDR.
const nomadDefaultAddr = "http://127.0.0.1:4646"

// nomadMaxErrBody bounds what is read back from a failed call. Nomad's error bodies are
// short, but a proxy in front of the API can answer with a page.
const nomadMaxErrBody = 4 << 10

// nomadMaxBody bounds a successful payload. The bound is here so a broken or hostile API
// cannot make the Control Plane read forever; it is set far above anything Nomad answers
// with (measured: the cluster-wide allocation list is 78 KiB, and a node list grows with
// the cluster).
//
// It must stay far above the error bound, and the two must not be confused. Bounding a
// payload at nomadMaxErrBody truncated it, and a truncated JSON document reads back as
// "unexpected end of JSON input": a workspace whose allocations list passed 4 KiB — which
// the unlimited reschedule policy reaches after a few failed placements — became
// permanently unreadable, and State could never leave "starting".
const nomadMaxBody = 8 << 20

type nomadClient struct {
	base   string // scheme://host:port, no trailing slash
	token  string
	ns     string
	hc     *http.Client
	cancel func()
}

// newNomadClient builds the client from addr and token. addr keeps whatever scheme and
// port the operator wrote; an address with no scheme gets http://, because the Nomad CLI
// treats a bare host:port that way and an operator copying `nomad agent -dev` output would
// otherwise get a client that dials nothing.
func newNomadClient(addr, token, namespace string) (*nomadClient, error) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		addr = nomadDefaultAddr
	}
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	u, err := url.Parse(addr)
	if err != nil {
		return nil, fmt.Errorf("nomad runtime: AF_NOMAD_ADDR %q: %w", addr, err)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("nomad runtime: AF_NOMAD_ADDR %q has no host", addr)
	}
	tr := &http.Transport{
		// The API server is the cluster's own; an egress proxy must not see the token.
		Proxy:               nil,
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     90 * time.Second,
	}
	return &nomadClient{
		base:  strings.TrimRight(u.String(), "/"),
		token: token,
		ns:    namespace,
		hc:    &http.Client{Transport: tr, Timeout: 30 * time.Second},
	}, nil
}

// nomadError is a non-2xx reply. Nomad answers with a plain-text body and no Status object
// the way the Kubernetes API does, so the body is the whole diagnosis and is kept in it.
type nomadError struct {
	Code int
	Body string
}

func (e *nomadError) Error() string {
	body := strings.TrimSpace(e.Body)
	if body == "" {
		return fmt.Sprintf("nomad: HTTP %d", e.Code)
	}
	return fmt.Sprintf("nomad: HTTP %d: %s", e.Code, body)
}

// isNomadNotFound reports whether err is the API's "no such job / allocation / node".
// Deregistering a job that is already gone and reading a job that was never registered are
// both ordinary, and both have to be told apart from a cluster that is not answering.
func isNomadNotFound(err error) bool {
	var ne *nomadError
	return errors.As(err, &ne) && ne.Code == http.StatusNotFound
}

func isNomadConflict(err error) bool {
	var ne *nomadError
	return errors.As(err, &ne) && ne.Code == http.StatusConflict
}

// isNomadScaleBlocked reports whether err is the API's refusal to scale a job whose
// deployment has not settled yet. It arrives as a 400 with this body, and it is the only
// scale error a retry can clear: measured on 2.1.1 the refusal lasts about eleven seconds
// after a job starts placing allocations, while GET /v1/job/<id> still reports
// "Deployments": [] and a running Status, and the job's allocations and evaluations never
// change through it. There is no field to wait on, so a client can only try again.
func isNomadScaleBlocked(err error) bool {
	var ne *nomadError
	return errors.As(err, &ne) && ne.Code == http.StatusBadRequest &&
		strings.Contains(ne.Body, "blocked due to active deployment")
}

// nomadScaleRetryBudget is how long scale keeps asking while the cluster holds the job.
// It has to outlast the measured refusal window; the caller's own budget is the backstop,
// because a cluster whose deployment never settles would otherwise block Stop forever.
const nomadScaleRetryBudget = 60 * time.Second

// nomadScaleRetryInterval spaces the attempts out. The refusal is a settling window, not a
// queue position, so a tight loop buys nothing.
const nomadScaleRetryInterval = 250 * time.Millisecond

// do performs one call. out receives the decoded body and may be nil.
func (c *nomadClient) do(ctx context.Context, method, path string, query url.Values, body, out any) error {
	var rdr io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("nomad: encode request: %w", err)
		}
		rdr = bytes.NewReader(buf)
	}
	u := c.base + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rdr)
	if err != nil {
		return fmt.Errorf("nomad: build request: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("X-Nomad-Token", c.token)
	}
	if c.ns != "" {
		req.Header.Set("X-Nomad-Namespace", c.ns)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return fmt.Errorf("nomad: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	// Only the error body is bounded to the short limit: it is a message, and a proxy can
	// answer with a page. A payload is not a message, and reading it under the error bound
	// is what produced the truncated JSON above.
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		raw, err := io.ReadAll(io.LimitReader(resp.Body, nomadMaxErrBody))
		if err != nil {
			return fmt.Errorf("nomad: read %s %s: %w", method, path, err)
		}
		return &nomadError{Code: resp.StatusCode, Body: string(raw)}
	}
	// One byte past the bound is what tells "exactly at the limit" from "over it"; the
	// read itself stops there rather than pulling an unbounded stream.
	raw, err := io.ReadAll(io.LimitReader(resp.Body, nomadMaxBody+1))
	if err != nil {
		return fmt.Errorf("nomad: read %s %s: %w", method, path, err)
	}
	if len(raw) > nomadMaxBody {
		return fmt.Errorf("nomad: %s %s: response exceeded %d bytes", method, path, nomadMaxBody)
	}
	if out == nil || len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("nomad: decode %s %s: %w", method, path, err)
	}
	return nil
}

// job reads one job. A job the cluster does not have is a nil job and a nil error, which is
// the adapter's "none" state and not a failure.
func (c *nomadClient) job(ctx context.Context, id string) (*nomadJob, error) {
	var out nomadJob
	if err := c.do(ctx, http.MethodGet, "/v1/job/"+url.PathEscape(id), nil, nil, &out); err != nil {
		if isNomadNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return &out, nil
}

// jobs lists the jobs under prefix. With meta the stubs carry Meta, which is what lets the
// adapter rebuild the ports its own jobs hold in one call.
func (c *nomadClient) jobs(ctx context.Context, prefix string, meta bool) ([]nomadJobListStub, error) {
	q := url.Values{}
	if prefix != "" {
		q.Set("prefix", prefix)
	}
	if meta {
		q.Set("meta", "true")
	}
	var out []nomadJobListStub
	if err := c.do(ctx, http.MethodGet, "/v1/jobs", q, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// register writes the whole job. Nomad takes {"Job": ...} on PUT /v1/jobs; a bare job is
// refused with "Job must be specified".
func (c *nomadClient) register(ctx context.Context, job *nomadJob) (*nomadRegisterResponse, error) {
	var out nomadRegisterResponse
	if err := c.do(ctx, http.MethodPut, "/v1/jobs", nil, map[string]any{"Job": job}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// deregister removes the job. purge also forgets its allocations, so a workspace that comes
// back does not inherit an allocation record the node has already cleaned up.
// deregister removes a job. A job that is already gone is not an error: Destroy runs by hand
// and again from the workspace's own deletion, and the second has nothing left to do.
func (c *nomadClient) deregister(ctx context.Context, id string, purge bool) error {
	q := url.Values{}
	q.Set("purge", strconv.FormatBool(purge))
	if err := c.do(ctx, http.MethodDelete, "/v1/job/"+url.PathEscape(id), q, nil, nil); err != nil {
		if isNomadNotFound(err) {
			return nil
		}
		return err
	}
	return nil
}

// scale changes one task group's Count without rewriting the job. Stop uses it instead of
// a register: the spec a Start wrote belongs to that Start, and a Stop that rewrote it would
// race another Control Plane's Start over the environment.
func (c *nomadClient) scale(ctx context.Context, jobID, group string, count int) error {
	body := map[string]any{
		"Count":  count,
		"Target": map[string]string{"Job": jobID, "Group": group},
	}
	path := "/v1/job/" + url.PathEscape(jobID) + "/scale"
	rctx, cancel := context.WithTimeout(ctx, nomadScaleRetryBudget)
	defer cancel()
	var lastErr error
	for {
		err := c.do(rctx, http.MethodPut, path, nil, body, nil)
		if err == nil {
			return nil
		}
		if !isNomadScaleBlocked(err) {
			return err
		}
		lastErr = err
		if rctx.Err() != nil {
			// The budget ran out with the job still settling. Report the refusal, which
			// names what Stop is waiting on, rather than a deadline error that does not.
			return lastErr
		}
		timer := time.NewTimer(nomadScaleRetryInterval)
		select {
		case <-rctx.Done():
			timer.Stop()
			return lastErr
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// allocations lists a job's allocations. all keeps the ones that are already gone, which is
// how Stop tells "nothing is running" from "the listing missed one".
func (c *nomadClient) allocations(ctx context.Context, jobID string, all bool) ([]nomadAllocationListStub, error) {
	q := url.Values{}
	if all {
		q.Set("all", "true")
	}
	var out []nomadAllocationListStub
	if err := c.do(ctx, http.MethodGet, "/v1/job/"+url.PathEscape(jobID)+"/allocations", q, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nomadClient) allocation(ctx context.Context, id string) (*nomadAllocation, error) {
	var out nomadAllocation
	if err := c.do(ctx, http.MethodGet, "/v1/allocation/"+url.PathEscape(id), nil, nil, &out); err != nil {
		if isNomadNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return &out, nil
}

// evaluations lists a job's evaluations, newest first. This is where Nomad records why an
// allocation could not be placed, the role pod events play on Kubernetes.
func (c *nomadClient) evaluations(ctx context.Context, jobID string) ([]nomadEvaluation, error) {
	var out []nomadEvaluation
	if err := c.do(ctx, http.MethodGet, "/v1/job/"+url.PathEscape(jobID)+"/evaluations", nil, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// variable reads a Nomad variable's items. The Control Plane's workload identity is granted
// read on the paths it uses (ci/scripts/agent-fleet-token.sh applies the policy), so a
// credential can live in the cluster instead of in the job spec's env — where it would also
// have to survive a second render path (the secret block) to reach a task.
func (c *nomadClient) variable(ctx context.Context, path string) (map[string]string, error) {
	var out struct {
		Items map[string]string `json:"Items"`
	}
	if err := c.do(ctx, http.MethodGet, "/v1/var/"+url.PathEscape(path), nil, nil, &out); err != nil {
		return nil, err
	}
	return out.Items, nil
}

// node reads one node, for the address Endpoint is built from.
func (c *nomadClient) node(ctx context.Context, id string) (*nomadNode, error) {
	var out nomadNode
	if err := c.do(ctx, http.MethodGet, "/v1/node/"+url.PathEscape(id), nil, nil, &out); err != nil {
		if isNomadNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return &out, nil
}

// nodeHost is the address the CP dials a workspace on. A node advertises its own agent
// address in HTTPAddr, which is the address other clients reach it on; the port belongs to
// the Nomad agent and is dropped. A node that publishes no address cannot be dialled, and
// the adapter reports that rather than guessing a loopback the CP may not share.
func nodeHost(n *nomadNode) string {
	if n == nil {
		return ""
	}
	for _, v := range []string{n.HTTPAddr, n.Address} {
		if v == "" {
			continue
		}
		if h, _, err := net.SplitHostPort(v); err == nil {
			return h
		}
		// No port: it is already a bare host.
		return v
	}
	return ""
}
