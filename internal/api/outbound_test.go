package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func mustGuard(t *testing.T, cfg OutboundConfig) *OutboundGuard {
	t.Helper()
	g, err := NewOutboundGuard(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestOutboundAllowList(t *testing.T) {
	g := mustGuard(t, OutboundConfig{Recipients: []string{"whatsapp:15555550101@s.whatsapp.net", "telegram:*", "  ", "lark:oc_team"}})
	if !g.Restricted() {
		t.Fatal("a guard with recipients must be restricted")
	}
	for recipient, want := range map[string]bool{
		"whatsapp:15555550101@s.whatsapp.net": true,
		"whatsapp:15555550102@s.whatsapp.net": false,
		"telegram:user:100000001":             true,
		"telegram:+15555550123":               true, // start_chat on an allowed platform
		"lark:oc_team":                        true,
		"lark:oc_other":                       false,
		"slack:C1":                            false,
		"":                                    false, // unknown recipient is never vouched for
	} {
		if got := g.Allowed(recipient); got != want {
			t.Errorf("Allowed(%q) = %v, want %v", recipient, got, want)
		}
	}
}

func TestOutboundGuardWithoutListAllowsEveryRecipient(t *testing.T) {
	g := mustGuard(t, OutboundConfig{})
	if g.Restricted() || !g.Allowed("whatsapp:anyone") || !g.Allowed("") {
		t.Fatal("no allow list means every recipient is allowed")
	}
	var none *OutboundGuard
	if none.Restricted() || !none.Allowed("x:y") {
		t.Fatal("a nil guard applies no limits")
	}
	if _, ok := none.Take(); !ok {
		t.Fatal("a nil guard applies no rate cap")
	}
}

func TestOutboundAllowListRejectsMalformedEntries(t *testing.T) {
	for _, entry := range []string{"whatsapp", ":x", "whatsapp:", "*"} {
		if _, err := NewOutboundGuard(OutboundConfig{Recipients: []string{entry}}); err == nil {
			t.Errorf("entry %q accepted", entry)
		}
	}
	if _, err := NewOutboundGuard(OutboundConfig{PerMinute: -1}); err == nil {
		t.Error("negative cap accepted")
	}
}

func TestOutboundRateCaps(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	g := mustGuard(t, OutboundConfig{PerMinute: 2, PerDay: 3})
	g.now = func() time.Time { return now }

	for i := 0; i < 2; i++ {
		if _, ok := g.Take(); !ok {
			t.Fatalf("action %d refused below the per-minute cap", i+1)
		}
	}
	wait, ok := g.Take()
	if ok || wait <= 0 || wait > time.Minute {
		t.Fatalf("third action in a minute: ok=%v wait=%v", ok, wait)
	}
	// A refused action is not counted: one minute later exactly one more fits
	// before the daily cap of three is reached.
	now = now.Add(61 * time.Second)
	if _, ok := g.Take(); !ok {
		t.Fatal("action refused after the minute window passed")
	}
	wait, ok = g.Take()
	if ok || wait < 23*time.Hour {
		t.Fatalf("fourth action in a day: ok=%v wait=%v", ok, wait)
	}
	now = now.Add(24*time.Hour + time.Second)
	if _, ok := g.Take(); !ok {
		t.Fatal("action refused after the day window passed")
	}
}

func TestOutboundZeroCapsMeanNoCap(t *testing.T) {
	g := mustGuard(t, OutboundConfig{})
	for i := 0; i < 1000; i++ {
		if _, ok := g.Take(); !ok {
			t.Fatalf("action %d refused with caps disabled", i)
		}
	}
}

func TestLoadOutboundRecipients(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "allow")
	if err := os.WriteFile(path, []byte("# family\nwhatsapp:15555550101@s.whatsapp.net\n\n  telegram:*  \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := LoadOutboundRecipients(path)
	if err != nil || len(got) != 2 || got[1] != "telegram:*" {
		t.Fatalf("got %v, %v", got, err)
	}
	empty := filepath.Join(dir, "empty")
	if err := os.WriteFile(empty, []byte("# nothing\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadOutboundRecipients(empty); err == nil {
		t.Fatal("an allow list with no entries must be an error, not allow-all or deny-all by accident")
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadOutboundRecipients(path); err == nil {
		t.Fatal("a world-readable allow list was accepted")
	}
}

func outboundRequest(h http.Handler, method, target, token, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, "http://127.0.0.1:8717"+target, strings.NewReader(body))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestSecureHandlerEnforcesAllowListAndKeepsBody(t *testing.T) {
	var seen string
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		seen = string(b)
		w.WriteHeader(204)
	})
	guard := mustGuard(t, OutboundConfig{Recipients: []string{"whatsapp:friend", "telegram:*"}})
	h := SecureHandler(next, Policy{AdminToken: "admin", ReadToken: "reader", AllowOutbound: true, Outbound: guard})

	body := `{"chat_id":"whatsapp:friend","text":"hello"}`
	if w := outboundRequest(h, "POST", "/send", "admin", body); w.Code != 204 || seen != body {
		t.Fatalf("allowed send: status=%d body=%q", w.Code, seen)
	}
	seen = ""
	if w := outboundRequest(h, "POST", "/send", "admin", `{"chat_id":"whatsapp:stranger","text":"hello"}`); w.Code != 403 || seen != "" {
		t.Fatalf("send to an unlisted chat: status=%d reached handler=%v", w.Code, seen != "")
	}
	if w := outboundRequest(h, "POST", "/react", "admin", `{"chat_id":"whatsapp:stranger","message_id":"m","emoji":"+"}`); w.Code != 403 {
		t.Fatalf("react in an unlisted chat: status=%d", w.Code)
	}
	if w := outboundRequest(h, "POST", "/start_chat", "admin", `{"platform":"telegram","identifier":"@someone"}`); w.Code != 204 {
		t.Fatalf("start_chat on an allowed platform: status=%d", w.Code)
	}
	if w := outboundRequest(h, "POST", "/start_chat", "admin", `{"platform":"whatsapp","identifier":"+15555550123"}`); w.Code != 403 {
		t.Fatalf("start_chat with an unlisted recipient: status=%d", w.Code)
	}
	if w := outboundRequest(h, "POST", "/send", "admin", `not json`); w.Code != 400 {
		t.Fatalf("malformed body: status=%d", w.Code)
	}
	if w := outboundRequest(h, "GET", "/group-invite?chat_id=whatsapp:stranger&reset=true", "admin", ""); w.Code != 403 {
		t.Fatalf("invite rotation for an unlisted chat: status=%d", w.Code)
	}
	// Reading is untouched by the allow list.
	if w := outboundRequest(h, "GET", "/read?chat_id=whatsapp:stranger", "reader", ""); w.Code != 204 {
		t.Fatalf("read: status=%d", w.Code)
	}
}

func TestSecureHandlerEnforcesRateCap(t *testing.T) {
	calls := 0
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; w.WriteHeader(204) })
	h := SecureHandler(next, Policy{AdminToken: "admin", AllowOutbound: true, Outbound: mustGuard(t, OutboundConfig{PerMinute: 2})})
	body := `{"chat_id":"whatsapp:friend","text":"hello"}`
	for i := 0; i < 2; i++ {
		if w := outboundRequest(h, "POST", "/send", "admin", body); w.Code != 204 {
			t.Fatalf("send %d: status=%d", i+1, w.Code)
		}
	}
	w := outboundRequest(h, "POST", "/send", "admin", body)
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") == "" || calls != 2 {
		t.Fatalf("over the cap: status=%d retry-after=%q calls=%d", w.Code, w.Header().Get("Retry-After"), calls)
	}
	// A refused recipient does not use up the budget of allowed ones.
	h = SecureHandler(next, Policy{AdminToken: "admin", AllowOutbound: true,
		Outbound: mustGuard(t, OutboundConfig{Recipients: []string{"whatsapp:friend"}, PerMinute: 1})})
	outboundRequest(h, "POST", "/send", "admin", `{"chat_id":"whatsapp:stranger","text":"x"}`)
	if w := outboundRequest(h, "POST", "/send", "admin", body); w.Code != 204 {
		t.Fatalf("allowed send after a refused one: status=%d", w.Code)
	}
}

func TestCapabilitiesEndpoint(t *testing.T) {
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("capabilities must not reach the backend") })
	for _, tc := range []struct {
		name, token string
		allow       bool
		status      int
		want        Capabilities
	}{
		{"reader", "reader", true, 200, Capabilities{Role: RoleRead}},
		{"admin, outbound off", "admin", false, 200, Capabilities{Role: RoleAdmin}},
		{"admin, outbound on", "admin", true, 200, Capabilities{Role: RoleAdmin, Outbound: true}},
		{"no credential", "", true, 401, Capabilities{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := SecureHandler(next, Policy{AdminToken: "admin", ReadToken: "reader", AllowOutbound: tc.allow})
			w := outboundRequest(h, "GET", "/capabilities", tc.token, "")
			if w.Code != tc.status {
				t.Fatalf("status=%d", w.Code)
			}
			if tc.status != 200 {
				return
			}
			var got Capabilities
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %+v (%v), want %+v", got, err, tc.want)
			}
		})
	}
}

// writeTokens gives a temporary home both daemon credentials and returns them.
func writeTokens(t *testing.T) (read, admin string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, name := range []string{"SWITCHBOARD_TOKEN", "SWITCHBOARD_TOKEN_FILE", "SWITCHBOARD_ADMIN", "SWITCHBOARD_ADMIN_TOKEN_FILE"} {
		t.Setenv(name, "")
	}
	if err := os.MkdirAll(filepath.Join(home, ".switchboard"), 0o700); err != nil {
		t.Fatal(err)
	}
	read = strings.Repeat("r", 40)
	admin = strings.Repeat("a", 40)
	for path, token := range map[string]string{DefaultReadTokenFile(): read, DefaultAdminTokenFile(): admin} {
		if err := os.WriteFile(path, []byte(token+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return read, admin
}

func presented(t *testing.T, build func(addr string) *Client) string {
	t.Helper()
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"role":"read","outbound":false}`))
	}))
	defer srv.Close()
	if _, err := build(strings.TrimPrefix(srv.URL, "http://")).Capabilities(context.Background()); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestClientPresentsReadTokenByDefault(t *testing.T) {
	read, admin := writeTokens(t)
	if got := presented(t, NewClient); got != read {
		t.Fatal("default client did not present the read token")
	}
	if got := presented(t, func(addr string) *Client { return NewClientWithOptions(addr, ClientOptions{Admin: true}) }); got != admin {
		t.Fatal("admin client did not present the administrator token")
	}
	t.Setenv("SWITCHBOARD_ADMIN", "1")
	if got := presented(t, NewClient); got != admin {
		t.Fatal("SWITCHBOARD_ADMIN=1 did not select the administrator token")
	}
}

func TestExplicitTokenFileStillWins(t *testing.T) {
	_, admin := writeTokens(t)
	t.Setenv("SWITCHBOARD_TOKEN_FILE", DefaultAdminTokenFile())
	if got := presented(t, NewClient); got != admin {
		t.Fatal("an explicit SWITCHBOARD_TOKEN_FILE must be honoured")
	}
}

func TestClientRecoversWhenReadTokenAppears(t *testing.T) {
	read, _ := writeTokens(t)
	if err := os.Remove(DefaultReadTokenFile()); err != nil {
		t.Fatal(err)
	}
	var presented []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		presented = append(presented, r.Header.Get("Authorization"))
		if r.Header.Get("Authorization") != "Bearer "+read {
			http.Error(w, "API credential required", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"role":"read","outbound":false}`))
	}))
	defer srv.Close()
	c := NewClient(strings.TrimPrefix(srv.URL, "http://"))
	// No read token yet: the client says so and never falls back to the
	// administrator token that sits next to it.
	if _, err := c.Capabilities(context.Background()); err == nil || !strings.Contains(err.Error(), "no read token found") {
		t.Fatalf("want a missing-read-token error, got %v", err)
	}
	if len(presented) != 1 || presented[0] != "" {
		t.Fatalf("with no read token the request must carry no credential, got %q", presented)
	}
	if err := os.WriteFile(DefaultReadTokenFile(), []byte(read+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Capabilities(context.Background()); err != nil {
		t.Fatalf("client did not pick up the new read token: %v", err)
	}
}

func TestLoadBotAllow(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	got, err := LoadBotAllow(write("ok", "# me\nlark:ou_abc\n\n"))
	if err != nil || len(got) != 1 || got[0] != "lark:ou_abc" {
		t.Fatalf("got=%v err=%v", got, err)
	}
	for _, bad := range []string{"lark:*\n", "ou_abc\n", "lark:\n"} {
		if _, err := LoadBotAllow(write("bad", bad)); err == nil {
			t.Fatalf("%q must be refused", bad)
		}
	}
}
