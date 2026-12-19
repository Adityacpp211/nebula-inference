package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/adityasatwar321/nebula/cmd/nebula/internal/client"
	"github.com/adityasatwar321/nebula/cmd/nebula/internal/output"
)

func TestExitCodes(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"nil", nil, client.ExitOK},
		{"bad request", &client.APIError{Status: 400, Code: "invalid"}, client.ExitUser},
		{"unprocessable", &client.APIError{Status: 422, Code: "capacity"}, client.ExitUser},
		{"unauthorized", &client.APIError{Status: 401, Code: "auth"}, client.ExitAuth},
		{"forbidden", &client.APIError{Status: 403, Code: "scope"}, client.ExitAuth},
		{"not found", &client.APIError{Status: 404, Code: "missing"}, client.ExitNotFound},
		{"conflict", &client.APIError{Status: 409, Code: "exists"}, client.ExitConflict},
		{"server error", &client.APIError{Status: 500, Code: "boom"}, client.ExitServerErr},
		{"user error", &client.UserError{Message: "bad flag"}, client.ExitUser},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := client.ExitCode(tc.err); got != tc.want {
				t.Fatalf("got %d, want %d", got, tc.want)
			}
		})
	}
}

func TestSparkline(t *testing.T) {
	if got := output.Sparkline(nil); got != "(no data)" {
		t.Fatalf("unexpected empty sparkline: %q", got)
	}
	got := output.Sparkline([]float64{0, 50, 100})
	if len([]rune(got)) != 3 || !strings.HasPrefix(got, "▁") || !strings.HasSuffix(got, "█") {
		t.Fatalf("unexpected sparkline: %q", got)
	}
}

func TestCLIEndToEndWithMockServer(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	t.Setenv("NEBULA_CONFIG", cfgPath)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/me", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Nebula-Contract", "v99") // trigger skew warning
		_ = json.NewEncoder(w).Encode(map[string]any{
			"org_id":      "00000000-0000-0000-0000-000000000001",
			"org_slug":    "dev",
			"actor_type":  "api_key",
			"actor_label": "ci",
			"role":        "owner",
			"priority":    "NORMAL",
			"scopes":      []string{"admin", "models:read"},
		})
	})
	mux.HandleFunc("GET /v1/models/registry", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{
				{"id": "11111111-1111-1111-1111-111111111111", "name": "qwen2.5", "task": "chat", "created_at": "2026-01-01T00:00:00Z"},
			},
		})
	})
	mux.HandleFunc("GET /v1/costs", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"total":       map[string]any{"micros": 1231, "currency": "USD"},
			"basis":       "estimate",
			"assumptions": []string{"Whole GPU allocation"},
		})
	})
	mux.HandleFunc("GET /v1/deployments/00000000-0000-0000-0000-000000000099", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{"code": "not_found", "message": "deployment not found"},
		})
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"--api-url", srv.URL, "--api-key", "nbk_test", "login"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("login failed (exit %d): %s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "API contract mismatch") {
		t.Fatalf("expected contract skew warning, got stderr: %q", stderr.String())
	}

	// Verify saved config is used by whoami --output json.
	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"--output", "json", "whoami"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("whoami failed (exit %d): %s", code, stderr.String())
	}
	var who map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &who); err != nil {
		t.Fatalf("whoami did not return valid JSON: %v (%s)", err, stdout.String())
	}
	if who["org_slug"] != "dev" {
		t.Fatalf("unexpected org_slug: %v", who["org_slug"])
	}

	// Verify models table output.
	stdout.Reset()
	code = run(context.Background(), []string{"models"}, &stdout, &stderr)
	if code != 0 || !strings.Contains(stdout.String(), "qwen2.5") {
		t.Fatalf("models failed (exit %d): %s %s", code, stdout.String(), stderr.String())
	}

	// Verify costs prints assumptions inline.
	stdout.Reset()
	code = run(context.Background(), []string{"costs"}, &stdout, &stderr)
	if code != 0 || !strings.Contains(stdout.String(), "Whole GPU allocation") {
		t.Fatalf("costs failed (exit %d): %s %s", code, stdout.String(), stderr.String())
	}

	// Verify exit code 4 on 404.
	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"deployment", "get", "00000000-0000-0000-0000-000000000099"}, &stdout, &stderr)
	if code != client.ExitNotFound {
		t.Fatalf("expected exit %d on 404, got %d (%s)", client.ExitNotFound, code, stderr.String())
	}
}
