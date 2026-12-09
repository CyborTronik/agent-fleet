package harness

// The pre-send count is a llama-server endpoint (`POST /v1/chat/completions/input_tokens`).
// A deployment's engine need not be one: LiteLLM answers 404 there. Treating that as fatal
// ended every lcpp turn before Send ever ran, so a member typing in the chat got no reply at
// all — measured 2026-12-09 on this cluster (five 404s in the Control Plane's log, two
// sessions holding only the user's turn). The turn must go out instead, with no compaction
// judgement, because there is no exact number to judge on (decision 8 forbids estimating one).

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestInputTokensReportsAnUnsupportedCount(t *testing.T) {
	for _, code := range []int{http.StatusNotFound, http.StatusMethodNotAllowed} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(code)
		}))
		n, err := newTestClient(srv).InputTokens(context.Background(), []Message{{Role: RoleUser, Content: "hi"}}, nil)
		srv.Close()
		if !errors.Is(err, ErrCountUnsupported) {
			t.Fatalf("status %d: err = %v, want ErrCountUnsupported", code, err)
		}
		if n != 0 {
			t.Fatalf("status %d: tokens = %d, want 0", code, n)
		}
	}

	// Any other refusal is still a refusal: a 400 from a llama-server means something is
	// wrong with the request, and pretending it counted is not the same as tolerating a
	// missing endpoint.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"message":"bad request"}}`))
	}))
	_, err := newTestClient(srv).InputTokens(context.Background(), []Message{{Role: RoleUser, Content: "hi"}}, nil)
	srv.Close()
	if err == nil || errors.Is(err, ErrCountUnsupported) {
		t.Fatalf("err = %v, want a refusal that is not ErrCountUnsupported", err)
	}
}

// noCountClient answers every pre-send count with ErrCountUnsupported, the way an engine that
// is not a llama-server does.
type noCountClient struct {
	sent int
}

func (c *noCountClient) InputTokens(context.Context, []Message, []ToolDef) (int, error) {
	return 0, ErrCountUnsupported
}

func (c *noCountClient) Send(_ context.Context, messages []Message, _ []ToolDef) (Turn, error) {
	c.sent++
	return Turn{Content: "answered"}, nil
}

// PrepareTurn is the chatx entry point: it must hand back a sendable slice instead of the
// error, or the pane stays empty.
func TestPrepareTurnSendsWhenTheEngineHasNoCount(t *testing.T) {
	c := &noCountClient{}
	full := []Message{{Role: RoleUser, Content: "how many jobs are deployed?"}}
	newFull, send, err := PrepareTurn(context.Background(), c, nil, "you are helpful", full, 4096, 262144)
	if err != nil {
		t.Fatalf("PrepareTurn returned %v; the turn would never be sent", err)
	}
	if len(send) == 0 || len(newFull) == 0 {
		t.Fatalf("empty slice: send=%d newFull=%d", len(send), len(newFull))
	}
}

// maybeCompact sits in the Run loop's path; it must also go ahead.
func TestMaybeCompactSendsWhenTheEngineHasNoCount(t *testing.T) {
	c := &noCountClient{}
	full := []Message{{Role: RoleUser, Content: "hello"}}
	rt := &Runtime{Window: 262144, SystemPrompt: "sys"}
	send, kept, compacted, err := maybeCompact(context.Background(), c, rt, nil, full)
	if err != nil {
		t.Fatalf("maybeCompact returned %v; the turn would never be sent", err)
	}
	if len(send) == 0 || len(kept) == 0 || compacted {
		t.Fatalf("send=%d kept=%d compacted=%v, want a sendable slice and no compaction", len(send), len(kept), compacted)
	}
}
