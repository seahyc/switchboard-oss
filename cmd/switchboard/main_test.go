package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadAcceptsTrailingFlagsAtHTTPBoundary(t *testing.T) {
	t.Setenv("SWITCHBOARD_TOKEN", "synthetic-test-token-with-more-than-32-characters")
	got := make(chan url.Values, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.URL.Query()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("[]"))
	}))
	defer srv.Close()
	if err := cmdRead(context.Background(), []string{"chat-123", "--limit", "1", "--addr", srv.Listener.Addr().String()}); err != nil {
		t.Fatal(err)
	}
	q := <-got
	if q.Get("chat_id") != "chat-123" || q.Get("limit") != "1" {
		t.Fatalf("GET /read query = %v, want chat_id=chat-123 and limit=1", q)
	}
}

func TestSearchAcceptsTrailingFlagsAtHTTPBoundary(t *testing.T) {
	t.Setenv("SWITCHBOARD_TOKEN", "synthetic-test-token-with-more-than-32-characters")
	got := make(chan url.Values, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.URL.Query()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("[]"))
	}))
	defer srv.Close()
	if err := cmdSearch(context.Background(), []string{"needle", "--platform", "slack", "--limit", "1", "--addr", srv.Listener.Addr().String()}); err != nil {
		t.Fatal(err)
	}
	q := <-got
	if q.Get("q") != "needle" || q.Get("platform") != "slack" || q.Get("limit") != "1" {
		t.Fatalf("GET /search query = %v, want q=needle, platform=slack, limit=1", q)
	}
}

func TestAuthStatusRequiresPlatformLocally(t *testing.T) {
	err := cmdAuthStatus(context.Background(), nil)
	if err == nil || err.Error() != "platform required" {
		t.Fatalf("cmdAuthStatus() error = %v, want platform required", err)
	}
}

// tokenHome gives a temporary home both daemon credentials.
func tokenHome(t *testing.T) (read, admin string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, name := range []string{"SWITCHBOARD_TOKEN", "SWITCHBOARD_TOKEN_FILE", "SWITCHBOARD_ADMIN", "SWITCHBOARD_ADMIN_TOKEN_FILE"} {
		t.Setenv(name, "")
	}
	dir := filepath.Join(home, ".switchboard")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	read, admin = strings.Repeat("r", 40), strings.Repeat("a", 40)
	for name, token := range map[string]string{"read.token": read, "api.token": admin} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(token+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return read, admin
}

func TestCLIUsesReadTokenUnlessAdminIsRequested(t *testing.T) {
	read, admin := tokenHome(t)
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("[]"))
	}))
	defer srv.Close()
	addr := srv.Listener.Addr().String()

	if err := cmdListChats(context.Background(), []string{"--addr", addr}); err != nil {
		t.Fatal(err)
	}
	if token := <-got; token != read {
		t.Fatal("list-chats did not present the read token by default")
	}
	if err := cmdListChats(context.Background(), []string{"--addr", addr, "--admin"}); err != nil {
		t.Fatal(err)
	}
	if token := <-got; token != admin {
		t.Fatal("--admin did not present the administrator token")
	}
}

func TestAuthValueSources(t *testing.T) {
	file := filepath.Join(t.TempDir(), "code")
	if err := os.WriteFile(file, []byte("12345\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := authValue("", file, strings.NewReader("")); err != nil || got != "12345" {
		t.Fatalf("file: %q %v", got, err)
	}
	if got, err := authValue("-", "", strings.NewReader("67890\nignored\n")); err != nil || got != "67890" {
		t.Fatalf("stdin: %q %v", got, err)
	}
	if got, err := authValue("-", "", strings.NewReader("no-newline")); err != nil || got != "no-newline" {
		t.Fatalf("stdin without newline: %q %v", got, err)
	}
	if _, err := authValue("-", "", strings.NewReader("")); err == nil {
		t.Fatal("empty standard input must be an error")
	}
	t.Setenv("SWITCHBOARD_AUTH_VALUE", "from-env")
	if got, _ := authValue("", "", strings.NewReader("")); got != "from-env" {
		t.Fatalf("env: %q", got)
	}
	if got, _ := authValue("literal", "", strings.NewReader("")); got != "literal" {
		t.Fatalf("flag: %q", got)
	}
	if err := os.Chmod(file, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := authValue("", file, strings.NewReader("")); err == nil {
		t.Fatal("a world-readable value file was accepted")
	}
}
