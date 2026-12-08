package main

// The self-hosted Git host allowlist comes from the deployment environment (AF_GIT_EXTRA_HOSTS),
// not from a release: a private Gitea instance is the operator's, so these tests pin the parsing
// and the endpoints that read it. A member's credential for such a host lands in the encrypted
// store like every other provider's, and the credential helper answers for it like any other.

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestGitHostDefaultExtras(t *testing.T) {
	t.Setenv(gitExtraHostsEnv, "git.example, git.example,github.com,gitea.internal:9443,")
	extras := gitExtraHosts()
	if len(extras) != 2 || extras[0] != "git.example" || extras[1] != "gitea.internal:9443" {
		t.Fatalf("extras = %v, want [git.example gitea.internal:9443]", extras)
	}
	// An extra host has no default username: guessing one could store a credential that does not
	// name the member's account.
	if u, ok := gitHostDefault("git.example"); !ok || u != "" {
		t.Fatalf("git.example: (%q,%v), want empty default and ok", u, ok)
	}
	if u, ok := gitHostDefault("github.com"); !ok || u != "x-access-token" {
		t.Fatalf("github.com: (%q,%v), want the built-in default", u, ok)
	}
	if _, ok := gitHostDefault("github.net"); ok {
		t.Fatal("github.net is not a supported host")
	}
}

func TestPutGitConnExtraHost(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("AF_SECRET_KEY", "")
	t.Setenv(gitExtraHostsEnv, "git.example")

	mux := http.NewServeMux()
	mux.HandleFunc("PUT /connections/git/{host}", handlePutGitConn)
	mux.HandleFunc("DELETE /connections/git/{host}", handleDeleteGitConn)
	mux.HandleFunc("GET /connections", handleConnectionsGet)

	do := func(method, path, body string) (int, map[string]any) {
		var r *http.Request
		if body == "" {
			r = httptest.NewRequest(method, path, nil)
		} else {
			r = httptest.NewRequest(method, path, strings.NewReader(body))
			r.Header.Set("Content-Type", "application/json")
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		var m map[string]any
		_ = json.Unmarshal(w.Body.Bytes(), &m)
		return w.Code, m
	}
	errCode := func(m map[string]any) string {
		e, _ := m["error"].(map[string]any)
		code, _ := e["code"].(string)
		return code
	}

	if code, m := do("PUT", "/connections/git/git.example", `{"token":"t"}`); code != http.StatusBadRequest || errCode(m) != "bad_username" {
		t.Fatalf("missing username on an extra host: %d %v", code, m)
	}
	if code, m := do("PUT", "/connections/git/github.net", `{"username":"me","token":"t"}`); code != http.StatusBadRequest || errCode(m) != "bad_host" {
		t.Fatalf("host outside the allowlist must be refused: %d %v", code, m)
	}
	if code, m := do("PUT", "/connections/git/git.example", `{"username":"me","token":"t"}`); code != http.StatusOK {
		t.Fatalf("connect an extra host: %d %v", code, m)
	}
	// The allowlist rides in GET /connections so the Console's card never has to guess the env,
	// and the stored credential shows as connected.
	code, m := do("GET", "/connections", "")
	gm, _ := m["git_hosts"].(map[string]any)
	if code != http.StatusOK || gm == nil {
		t.Fatalf("GET /connections: %d %v", code, m)
	}
	st, _ := gm["git.example"].(map[string]any)
	if connected, _ := st["connected"].(bool); !connected {
		t.Fatalf("git_hosts[git.example] not connected: %v", st)
	}
	if code, _ := do("DELETE", "/connections/git/git.example", ""); code != http.StatusOK {
		t.Fatalf("delete an extra host connection: %d", code)
	}
}
