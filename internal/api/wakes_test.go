package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/store"
)

type accountBotBackend struct {
	*sendAsBackend
}

func (b *accountBotBackend) InboxAs(context.Context, string, int64, int) (BotInboxResult, error) {
	return BotInboxResult{Items: []store.BotInboxEntry{{Seq: 1, Item: json.RawMessage(`{"text":"Your OTP is 482913"}`)}}}, nil
}
func (b *accountBotBackend) IdentityAs(context.Context, string) (connectors.BotIdentity, error) {
	return connectors.BotIdentity{ID: "ou_bot"}, nil
}
func (b *accountBotBackend) DecideAs(context.Context, string, string, string, BotDecisionProof) (time.Time, error) {
	return time.Now().Add(time.Hour), nil
}
func (b *accountBotBackend) TaskAs(context.Context, string, connectors.BotTaskRequest) (connectors.BotTaskResult, error) {
	return connectors.BotTaskResult{}, nil
}

func wakeServer(t *testing.T, more ...string) *httptest.Server {
	t.Helper()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	be := &accountBotBackend{&sendAsBackend{fakeBackend: &fakeBackend{st: st}}}
	subs, err := ParseSubscribers([]byte(`{"subscribers":[
		{"name":"chris-runtime","token_sha256":"` + hashOf("rt") + `","scope":{"accounts":[]},"send_as":["lark:ou_bot"],"wake_target":"chris","wake_to":["mamba"]},
		{"name":"taskctl","token_sha256":"` + hashOf("tc") + `","scope":{"accounts":[]},"wake_to":["chris"],"send_as":["lark:ou_bot"]},
		{"name":"e2e","token_sha256":"` + hashOf("e2e") + `","scope":{"accounts":[]},"wake_to":["chris","mamba"]},
		{"name":"lane","token_sha256":"` + hashOf("lane") + `","scope":{"accounts":["*"]}}` +
		strings.Join(append([]string{""}, more...), ",") + `
	]}`))
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(SecureHandler(NewServer(be, NewHub()).Handler(), Policy{AdminToken: "admin", ReadToken: "reader", Subscribers: subs}))
	t.Cleanup(srv.Close)
	return srv
}

func call(t *testing.T, srv *httptest.Server, method, path, token, body string) (int, map[string]any) {
	t.Helper()
	req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
	req.Host = "127.0.0.1"
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	return resp.StatusCode, out
}

// Producers post only to the targets their wake_to lists; a runtime reads,
// acknowledges and answers only its own target's wakes, and sees who posted.
func TestWakesThroughTheirCredentials(t *testing.T) {
	srv := wakeServer(t)
	ev := `{"id":"task-1","userId":1,"chatId":1,"text":"look at task 1","origin":{"channel":"telegram","chatId":"1","seal":"v2.1.x"}}`
	for _, c := range []struct {
		token, target string
		want          int
	}{
		{"tc", "chris", 200},
		{"tc", "mamba", 403}, // not in its wake_to
		{"lane", "chris", 403},
		{"reader", "chris", 403},
		{"e2e", "mamba", 200},
		{"admin", "chris", 200},
	} {
		if got, body := call(t, srv, "POST", "/wakes/"+c.target, c.token, ev); got != c.want {
			t.Errorf("%s waking %s: %d %v, want %d", c.token, c.target, got, body, c.want)
		}
	}
	if got, _ := call(t, srv, "POST", "/wakes/chris", "tc", `{"id":"bad id!"}`); got != 400 {
		t.Errorf("bad id: %d", got)
	}
	if got, _ := call(t, srv, "POST", "/wakes/chris", "tc", `[1]`); got != 400 {
		t.Errorf("not an object: %d", got)
	}
	// The runtime reads its own target, unredacted, with each producer named.
	code, page := call(t, srv, "GET", "/wakes?cursor=main", "rt", "")
	wakes, _ := page["wakes"].([]any)
	if code != 200 || len(wakes) != 2 {
		t.Fatalf("runtime read = %d %v", code, page)
	}
	first := wakes[0].(map[string]any)
	if first["producer"] != "taskctl" || wakes[1].(map[string]any)["producer"] != "admin" {
		t.Fatalf("producers = %v", wakes)
	}
	if ev := first["event"].(map[string]any); ev["text"] != "look at task 1" {
		t.Fatalf("event = %v", ev)
	}
	for _, token := range []string{"tc", "e2e", "lane", "reader"} {
		if got, _ := call(t, srv, "GET", "/wakes?cursor=main", token, ""); got != 403 {
			t.Errorf("%s read a runtime's wakes: %d", token, got)
		}
	}
	seq := first["seq"].(float64)
	if got, body := call(t, srv, "POST", "/wakes/ack", "rt", `{"seq":`+jsonNum(seq)+`}`); got != 200 {
		t.Fatalf("ack = %d %v", got, body)
	}
	if got, _ := call(t, srv, "POST", "/wakes/ack", "tc", `{"seq":1}`); got != 403 {
		t.Errorf("producer acked: %d", got)
	}
	_, page = call(t, srv, "GET", "/wakes?cursor=main", "rt", "")
	if wakes, _ := page["wakes"].([]any); len(wakes) != 1 {
		t.Fatalf("after ack = %v", page)
	}
	// Results round trip to the producer that posted the id, and only to it.
	if got, body := call(t, srv, "POST", "/wakes/result", "rt", `{"seq":`+jsonNum(seq)+`,"result":{"ok":true,"message_id":"9"}}`); got != 200 {
		t.Fatalf("result = %d %v", got, body)
	}
	code, res := call(t, srv, "GET", "/wakes/result?target=chris&id=task-1", "tc", "")
	if code != 200 || res["state"] != "done" || res["result"].(map[string]any)["message_id"] != "9" {
		t.Fatalf("read back = %d %v", code, res)
	}
	if got, _ := call(t, srv, "GET", "/wakes/result?target=chris&id=task-1", "e2e", ""); got != 404 {
		t.Errorf("another producer read the result: %d", got)
	}
	// Status for the administrator and readers, not for a producer.
	if got, body := call(t, srv, "GET", "/wakes/status", "reader", ""); got != 200 || len(body["targets"].([]any)) != 2 {
		t.Errorf("status = %d %v", got, body)
	}
	if got, _ := call(t, srv, "GET", "/wakes/status", "tc", ""); got != 403 {
		t.Errorf("producer read status: %d", got)
	}
}

// An acting credential reads nothing; a bot account's inbox reaches the
// account's own runtime unredacted.
func TestActingCredentialsReadNothing(t *testing.T) {
	srv := wakeServer(t)
	for _, path := range []string{"/read?chat_id=x", "/feed?after=0", "/search?q=a", "/accounts"} {
		if got, _ := call(t, srv, "GET", path, "e2e", ""); got != 403 {
			t.Errorf("e2e read %s: %d", path, got)
		}
	}
	code, body := call(t, srv, "GET", "/accounts/lark:ou_bot/inbox?after=-1", "rt", "")
	if code != 200 || !strings.Contains(wakeJSON(body), "482913") {
		t.Fatalf("inbox = %d %v", code, body)
	}
	if got, _ := call(t, srv, "GET", "/accounts/lark:ou_bot/inbox?after=-1", "e2e", ""); got != 403 {
		t.Errorf("e2e read the bot's inbox: %d", got)
	}
	if got, _ := call(t, srv, "GET", "/accounts/lark:ou_bot/inbox?after=-1", "reader", ""); got != 403 {
		t.Errorf("reader read the bot's inbox: %d", got)
	}
	for _, c := range []struct{ method, path, body string }{
		{"GET", "/accounts/lark:ou_bot/identity", ""},
		{"POST", "/accounts/lark:ou_bot/request", `{"message_id":"lark:om_1","decision":"approve"}`},
		{"POST", "/accounts/lark:ou_bot/task", `{"task_guid":"g","op":"comment","text":"x"}`},
	} {
		if got, body := call(t, srv, c.method, c.path, "rt", c.body); got != 200 {
			t.Errorf("%s %s = %d %v", c.method, c.path, got, body)
		}
		if got, _ := call(t, srv, c.method, c.path, "lane", c.body); got != 403 {
			t.Errorf("lane %s %s = %d", c.method, c.path, got)
		}
	}
	code, caps := call(t, srv, "GET", "/capabilities", "rt", "")
	if code != 200 || caps["wake_target"] != "chris" || caps["send_as"].([]any)[0] != "lark:ou_bot" {
		t.Fatalf("capabilities = %v", caps)
	}
}

func jsonNum(f float64) string { b, _ := json.Marshal(int64(f)); return string(b) }
func wakeJSON(v any) string    { b, _ := json.Marshal(v); return string(b) }

// A runtime's long poll returns as soon as a wake for it is posted, and not for
// another target's.
func TestWakeLongPoll(t *testing.T) {
	srv := wakeServer(t)
	done := make(chan map[string]any, 1)
	go func() {
		_, page := call(t, srv, "GET", "/wakes?cursor=main&wait=10", "rt", "")
		done <- page
	}()
	time.Sleep(200 * time.Millisecond)
	call(t, srv, "POST", "/wakes/mamba", "e2e", `{"id":"other"}`)
	select {
	case page := <-done:
		t.Fatalf("returned for another target's wake: %v", page)
	case <-time.After(300 * time.Millisecond):
	}
	start := time.Now()
	call(t, srv, "POST", "/wakes/chris", "e2e", `{"id":"mine"}`)
	select {
	case page := <-done:
		if wakes, _ := page["wakes"].([]any); len(wakes) != 1 || time.Since(start) > 2*time.Second {
			t.Fatalf("page = %v", page)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("long poll did not return")
	}
}
