package memory

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestConfigValidation(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("disabled default config rejected: %v", err)
	}
	cfg.Enabled = true
	if err := cfg.Validate(); err == nil {
		t.Fatal("enabled config without base_url accepted")
	}
	cfg.BaseURL = "http://127.0.0.1:8888"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
}

func TestUserLookupFallback(t *testing.T) {
	if got := UserID(context.Background(), "guest"); got != "guest" {
		t.Fatalf("fallback=%q, want guest", got)
	}
	person := ""
	ctx := WithUserLookup(context.Background(), func() string { return person })
	if got := UserID(ctx, ""); got != "household" {
		t.Fatalf("empty lookup=%q, want household", got)
	}
	person = "PersId-9f410c41#OriginDeviceId-LG123"
	if got := UserID(ctx, "household"); got != person {
		t.Fatalf("resolved=%q, want %q", got, person)
	}
	if got := TagUserMessage(person, "Привет"); got != "[speaker: "+person+"] Привет" {
		t.Fatalf("tagged=%q", got)
	}
}

func TestClientSearchAddDelete(t *testing.T) {
	var gotKey, gotMethod, gotPath string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("X-API-KEY")
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotBody = nil
		if r.Body != nil {
			_ = json.UnmarshalRead(r.Body, &gotBody)
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/search":
			_, _ = w.Write([]byte(`{"results":[{"id":"m1","memory":"Любит эспрессо","score":0.91}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/memories":
			_, _ = w.Write([]byte(`{"results":[]}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/memories/m1":
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfg := DefaultConfig()
	cfg.Enabled = true
	cfg.BaseURL = srv.URL
	client := New(cfg, "secret-key")

	items, err := client.Search(context.Background(), "PersId-1", "кофе", 3)
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if gotKey != "secret-key" || gotMethod != http.MethodPost || gotPath != "/search" {
		t.Fatalf("unexpected request: key=%q method=%q path=%q", gotKey, gotMethod, gotPath)
	}
	if len(items) != 1 || items[0].ID != "m1" || items[0].Memory != "Любит эспрессо" {
		t.Fatalf("unexpected items: %+v", items)
	}
	prompt := FormatForPrompt("PersId-1", items)
	if !strings.Contains(prompt, "PersId-1") || !strings.Contains(prompt, "[id=m1] Любит эспрессо") {
		t.Fatalf("unexpected formatted prompt: %q", prompt)
	}

	if err := client.Add(context.Background(), "PersId-1", []Message{{Role: "user", Content: "Я люблю эспрессо"}}); err != nil {
		t.Fatalf("add failed: %v", err)
	}
	if gotBody["user_id"] != "PersId-1" {
		t.Fatalf("user_id=%v", gotBody["user_id"])
	}

	if err := client.Delete(context.Background(), "m1"); err != nil {
		t.Fatalf("delete failed: %v", err)
	}
	if gotMethod != http.MethodDelete || gotPath != "/memories/m1" {
		t.Fatalf("unexpected delete: %s %s", gotMethod, gotPath)
	}
}
