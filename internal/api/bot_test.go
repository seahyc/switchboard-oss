package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/store"
)

func TestSecureHandlerBotCredential(t *testing.T) {
	cases := []struct {
		name, method, path, token string
		want                      int
	}{
		{"bot reads its inbox", "GET", "/bot/inbox?platform=lark", "bot", 204},
		{"bot learns its identity", "GET", "/bot/identity?platform=lark", "bot", 204},
		{"bot sends as the bot", "POST", "/bot/send", "bot", 204},
		{"bot reacts as the bot", "POST", "/bot/react", "bot", 204},
		{"bot edits its card", "POST", "/bot/edit", "bot", 204},
		{"reader cannot edit as the bot", "POST", "/bot/edit", "reader", 403},
		{"bot cannot read the archive", "GET", "/read", "bot", 403},
		{"bot cannot search", "GET", "/search?q=x", "bot", 403},
		{"bot cannot stream events", "GET", "/events", "bot", 403},
		{"bot cannot send as the user", "POST", "/send", "bot", 403},
		{"bot cannot administer", "POST", "/backfill", "bot", 403},
		{"reader reads the bot inbox", "GET", "/bot/inbox?platform=lark", "reader", 204},
		{"reader cannot send as the bot", "POST", "/bot/send", "reader", 403},
		{"reader cannot react as the bot", "POST", "/bot/react", "reader", 403},
		{"admin sends as the bot without allow-outbound", "POST", "/bot/send", "admin", 204},
		{"unknown credential", "GET", "/bot/inbox", "nobody", 401},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := SecureHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }),
				Policy{AdminToken: "admin", ReadToken: "reader", BotToken: "bot"})
			r := httptest.NewRequest(tc.method, "http://127.0.0.1:8717"+tc.path, strings.NewReader("{}"))
			r.Header.Set("Authorization", "Bearer "+tc.token)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Fatalf("status=%d want %d (%s)", w.Code, tc.want, w.Body.String())
			}
		})
	}
}

func TestSecureHandlerBotCapabilitiesAndRateCap(t *testing.T) {
	guard, err := NewOutboundGuard(OutboundConfig{PerMinute: 1})
	if err != nil {
		t.Fatal(err)
	}
	h := SecureHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }),
		Policy{AdminToken: "admin", ReadToken: "reader", BotToken: "bot", BotOutbound: guard})
	do := func(method, path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "http://127.0.0.1:8717"+path, strings.NewReader("{}"))
		r.Header.Set("Authorization", "Bearer bot")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	var caps Capabilities
	if err := json.Unmarshal(do("GET", "/capabilities").Body.Bytes(), &caps); err != nil || caps.Role != RoleBot || caps.Outbound {
		t.Fatalf("caps=%+v err=%v", caps, err)
	}
	if w := do("POST", "/bot/send"); w.Code != 204 {
		t.Fatalf("first send: %d", w.Code)
	}
	if w := do("POST", "/bot/send"); w.Code != 429 || w.Header().Get("Retry-After") == "" {
		t.Fatalf("second send in the minute: %d", w.Code)
	}
	if w := do("GET", "/bot/inbox?platform=lark"); w.Code != 204 {
		t.Fatalf("reads are not capped: %d", w.Code)
	}
}

type fakeBot struct {
	fakeBackend
	sent   connectors.BotSendRequest
	edited string
	after  int64
	err    error
}

func (f *fakeBot) BotInbox(_ context.Context, platform string, after int64, limit int) (BotInboxResult, error) {
	f.after = after
	if f.err != nil {
		return BotInboxResult{}, f.err
	}
	return BotInboxResult{Items: []store.BotInboxEntry{{Seq: 7, Item: json.RawMessage(`{"id":"lark:om_1"}`)}}, LastSeq: 7}, nil
}
func (f *fakeBot) BotSend(_ context.Context, req connectors.BotSendRequest) (connectors.BotSent, error) {
	f.sent = req
	return connectors.BotSent{SentID: "lark:om_sent", Format: "markdown"}, f.err
}
func (f *fakeBot) BotReact(_ context.Context, _, _ string) error { return f.err }
func (f *fakeBot) BotEdit(_ context.Context, msgID, text string) error {
	f.edited = msgID + "=" + text
	return f.err
}
func (f *fakeBot) BotIdentity(_ context.Context, _ string) (connectors.BotIdentity, error) {
	return connectors.BotIdentity{ID: "ou_bot", Name: "Assistant"}, f.err
}

func TestBotEndpoints(t *testing.T) {
	be := &fakeBot{}
	srv := NewServer(be, NewHub()).Handler()
	call := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		return w
	}
	w := call("GET", "/bot/inbox?platform=lark&after=5", "")
	var inbox BotInboxResult
	if err := json.Unmarshal(w.Body.Bytes(), &inbox); err != nil || w.Code != 200 || inbox.LastSeq != 7 || be.after != 5 {
		t.Fatalf("inbox: %d %s", w.Code, w.Body.String())
	}
	if w := call("GET", "/bot/inbox", ""); w.Code != 400 {
		t.Fatalf("inbox without platform: %d", w.Code)
	}
	if w := call("GET", "/bot/inbox?platform=lark&after=x", ""); w.Code != 400 {
		t.Fatalf("bad cursor: %d", w.Code)
	}
	w = call("POST", "/bot/send", `{"chat_id":"lark:oc_1","text":"hi","reply_to":"lark:om_1","in_thread":true,"key":"k"}`)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "lark:om_sent") || be.sent.ReplyTo != "lark:om_1" || !be.sent.InThread || be.sent.Key != "k" {
		t.Fatalf("send: %d %s %+v", w.Code, w.Body.String(), be.sent)
	}
	for _, bad := range []string{`{"text":"hi"}`, `{"chat_id":"lark:oc_1"}`, `{"chat_id":"lark:oc_1","text":"hi","in_thread":true}`, `nope`} {
		if w := call("POST", "/bot/send", bad); w.Code != 400 {
			t.Fatalf("%s: %d", bad, w.Code)
		}
	}
	if w := call("POST", "/bot/send", `{"chat_id":"lark:oc_1","text":"- [ ] step","card":true}`); w.Code != 200 || !be.sent.Card {
		t.Fatalf("card send: %d", w.Code)
	}
	if w := call("POST", "/bot/edit", `{"message_id":"lark:om_sent","text":"- [x] step"}`); w.Code != 200 || be.edited != "lark:om_sent=- [x] step" {
		t.Fatalf("edit: %d %q", w.Code, be.edited)
	}
	if w := call("POST", "/bot/edit", `{"message_id":"lark:om_sent"}`); w.Code != 400 {
		t.Fatalf("edit without text: %d", w.Code)
	}
	if w := call("POST", "/bot/react", `{"message_id":"lark:om_1","emoji":"Get"}`); w.Code != 200 {
		t.Fatalf("react: %d", w.Code)
	}
	if w := call("GET", "/bot/identity?platform=lark", ""); w.Code != 200 || !strings.Contains(w.Body.String(), "ou_bot") {
		t.Fatalf("identity: %d", w.Code)
	}
	be.err = connectors.ErrNoConnector
	if w := call("GET", "/bot/inbox?platform=nope", ""); w.Code != 400 {
		t.Fatalf("unknown platform: %d", w.Code)
	}
	be.err = errors.New("lark down")
	if w := call("POST", "/bot/send", `{"chat_id":"lark:oc_1","text":"hi"}`); w.Code != 502 {
		t.Fatalf("platform failure: %d", w.Code)
	}
}

func TestBotEndpointsWithoutBotBackend(t *testing.T) {
	w := httptest.NewRecorder()
	NewServer(&fakeBackend{}, NewHub()).Handler().ServeHTTP(w, httptest.NewRequest("GET", "/bot/inbox?platform=lark", nil))
	if w.Code != 501 {
		t.Fatalf("status=%d", w.Code)
	}
}
