package api

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/store"
)

func (b *accountBotBackend) ConversationPost(ctx context.Context, p store.ConversationPost) error {
	return b.st.RecordPost(ctx, p, time.Now())
}
func (b *accountBotBackend) ConversationHold(ctx context.Context, h store.ConversationHold, take string, until time.Time) (ConversationHeld, error) {
	got, err := b.st.OpenHold(ctx, h, take, time.Now(), until)
	return ConversationHeld{Hold: got}, err
}
func (b *accountBotBackend) ConversationRelease(ctx context.Context, id int64, note string) error {
	return b.st.ReleaseHold(ctx, id, note, time.Now())
}
func (b *accountBotBackend) ConversationTurn(ctx context.Context, account, id, state string) (bool, error) {
	return b.st.SetTurn(ctx, account, id, state)
}
func (b *accountBotBackend) ConversationRoute(context.Context, string, string) (ConversationRoute, error) {
	return ConversationRoute{}, nil
}

// The promise finder of these tests waits on lark:om_stuck.
func (b *accountBotBackend) PromiseFindAccount() string { return "lark:ou_bot" }
func (b *accountBotBackend) SkipUnreadPromise(_ context.Context, message string) (string, string, error) {
	if message != "oldest" && message != "lark:om_stuck" {
		return "", "", ErrNotOldestUnread
	}
	return "lark:om_stuck", "lark:om_after", nil
}

func (b *accountBotBackend) MessageLinkAs(_ context.Context, _, id string) (string, error) {
	return "https://chat.example/open?id=" + id, nil
}

// The link is looked up only when asked for: it costs a call to the platform.
func TestConversationRouteLink(t *testing.T) {
	srv := wakeServer(t)
	at := "/conversations/route?account=lark:ou_bot&message_id=lark:om_1"
	if got, body := call(t, srv, "GET", at, "rt", ""); got != 200 || body["link"] != nil {
		t.Errorf("unasked: %d %v", got, body)
	}
	if got, body := call(t, srv, "GET", at+"&link=1", "rt", ""); got != 200 || body["link"] != "https://chat.example/open?id=lark:om_1" {
		t.Errorf("asked: %d %v", got, body)
	}
}

// Only a credential that acts as the account may post, hold or release in its
// conversations; holding needs a target and an approval.
func TestConversationsThroughTheirCredentials(t *testing.T) {
	srv := wakeServer(t)
	hold := `{"account":"lark:ou_bot","chat_id":"lark:oc_1","session":"s1","topic":"the report","approval":{"text":"yes, keep the thread"}}`
	for _, c := range []struct {
		name, method, path, token, body string
		want                            int
	}{
		{"a runtime holds", "POST", "/conversations/holds", "rt", hold, 200},
		{"no target", "POST", "/conversations/holds", "tc", hold, 403},
		{"not the account's", "POST", "/conversations/holds", "e2e", hold, 403},
		{"another account", "POST", "/conversations/holds", "rt", `{"account":"lark:ou_me","chat_id":"lark:oc_1","session":"s","topic":"t","approval":{"text":"y"}}`, 403},
		{"no approval", "POST", "/conversations/holds", "rt", `{"account":"lark:ou_bot","chat_id":"lark:oc_1","session":"s","topic":"t"}`, 400},
		{"a reader cannot hold", "POST", "/conversations/holds", "reader", hold, 403},
		{"post", "POST", "/conversations/posts", "tc", `{"account":"lark:ou_bot","chat_id":"lark:oc_1","message_id":"lark:om_1","session":"s1"}`, 200},
		{"a scoped reader sees none", "GET", "/conversations", "lane", "", 403},
		{"turn needs a state", "POST", "/conversations/turn", "rt", `{"account":"lark:ou_bot","message_id":"lark:om_1","state":"waiting"}`, 400},
	} {
		got, body := call(t, srv, c.method, c.path, c.token, c.body)
		if got != c.want {
			t.Errorf("%s: %d %v, want %d", c.name, got, body, c.want)
		}
		if c.want == 200 && strings.HasPrefix(c.name, "skip") && (body["skipped"] != "lark:om_stuck" || body["next"] != "lark:om_after") {
			t.Errorf("%s: %v", c.name, body)
		}
		if p, _ := body["promise"].(map[string]any); c.name == "move" && p["next_wake"] != "2026-12-30T10:30:00Z" {
			t.Errorf("the owner's move waits a grace: %v", p) // a move to now wakes at once
		}
	}
	for _, token := range []string{"reader", "rt", "admin"} {
		_, body := call(t, srv, "GET", "/conversations", token, "")
		holds, _ := body["holds"].([]any)
		posts, _ := body["posts"].([]any)
		if len(holds) != 1 || len(posts) != 1 {
			t.Errorf("%s sees %v", token, body)
			continue
		}
		if h := holds[0].(map[string]any); h["target"] != "chris" {
			t.Errorf("hold = %v", h)
		}
	}
	if got, _ := call(t, srv, "POST", "/conversations/release", "rt", `{"id":1,"note":"done"}`); got != 200 {
		t.Errorf("release: %d", got)
	}
	if got, _ := call(t, srv, "POST", "/conversations/release", "rt", `{"id":1}`); got != 404 {
		t.Errorf("released twice: %d", got)
	}
}

// A promise is recorded, listed, moved and ended only through a credential
// that acts as the account; it needs a target where its owner is woken.
func TestPromisesThroughTheirCredentials(t *testing.T) {
	srv := wakeServer(t)
	add := `{"account":"lark:ou_bot","chat_id":"lark:oc_1","message_id":"lark:om_1","session":"s1","what":"post the numbers","due":"2026-12-29T10:30:00Z"}`
	for _, c := range []struct {
		name, method, path, token, body string
		want                            int
	}{
		{"a runtime adds", "POST", "/conversations/promises", "rt", add, 200},
		{"no target", "POST", "/conversations/promises", "tc", add, 403},
		{"not the account's", "POST", "/conversations/promises", "e2e", add, 403},
		{"a reader cannot add", "POST", "/conversations/promises", "reader", add, 403},
		{"no due time", "POST", "/conversations/promises", "rt", `{"account":"lark:ou_bot","chat_id":"lark:oc_1","message_id":"lark:om_1","session":"s1","what":"x","due":"tomorrow"}`, 400},
		{"move without a reason", "POST", "/conversations/promises/update", "rt", `{"id":1,"due":"2026-12-30T10:30:00Z"}`, 400},
		{"another credential cannot end it", "POST", "/conversations/promises/update", "e2e", `{"id":1,"state":"done","reason":"x"}`, 403},
		{"move", "POST", "/conversations/promises/update", "rt", `{"id":1,"due":"2026-12-30T10:30:00Z","reason":"asked for Wednesday"}`, 200},
		{"neither", "POST", "/conversations/promises/update", "rt", `{"id":1,"state":"open","reason":"x"}`, 400},
		{"done", "POST", "/conversations/promises/update", "tc", `{"id":1,"state":"done","reason":"posted"}`, 200},
		{"done twice", "POST", "/conversations/promises/update", "rt", `{"id":1,"state":"dropped","reason":"x"}`, 409},
		{"skip, not the oldest", "POST", "/conversations/promises/skip", "rt", `{"message":"lark:om_1"}`, 409},
		{"skip, not the account's", "POST", "/conversations/promises/skip", "e2e", `{"message":"lark:om_stuck"}`, 403},
		{"skip, no message", "POST", "/conversations/promises/skip", "rt", `{}`, 400},
		{"skip", "POST", "/conversations/promises/skip", "rt", `{"message":"lark:om_stuck"}`, 200},
		{"skip the oldest", "POST", "/conversations/promises/skip", "rt", `{"message":"oldest"}`, 200},
	} {
		got, body := call(t, srv, c.method, c.path, c.token, c.body)
		if got != c.want {
			t.Errorf("%s: %d %v, want %d", c.name, got, body, c.want)
		}
		if p, _ := body["promise"].(map[string]any); c.name == "move" && p["next_wake"] != "2026-12-30T10:30:00Z" {
			t.Errorf("the owner's move waits a grace: %v", p) // a move to now wakes at once
		}
	}
	for _, token := range []string{"reader", "rt", "admin"} {
		_, body := call(t, srv, "GET", "/conversations/promises?all=1", token, "")
		ps, _ := body["promises"].([]any)
		if len(ps) != 1 || ps[0].(map[string]any)["state"] != "done" || ps[0].(map[string]any)["target"] != "chris" {
			t.Errorf("%s sees %v", token, body)
		}
	}
}

// A promise made with no message is recorded with its source; one with neither,
// or with half a message, is refused.
func TestPromiseWithoutAMessage(t *testing.T) {
	srv := wakeServer(t)
	add := func(fields string) string {
		return `{"account":"lark:ou_bot","session":"s1","what":"send the draft","due":"2026-12-29T10:30:00Z"` + fields + `}`
	}
	for _, c := range []struct {
		name, fields string
		want         int
	}{
		{"neither message nor source", ``, 400},
		{"blank source", `,"source":" "`, 400},
		{"message without chat", `,"message_id":"lark:om_1","source":"a call"`, 400},
		{"chat without message", `,"chat_id":"lark:oc_1","source":"a call"`, 400},
		{"source too long", `,"source":"` + strings.Repeat("x", 501) + `"`, 400},
		{"with a source", `,"source":"a call","by":"a colleague","to":"the team"`, 200},
	} {
		if got, body := call(t, srv, "POST", "/conversations/promises", "rt", add(c.fields)); got != c.want {
			t.Errorf("%s: %d %v, want %d", c.name, got, body, c.want)
		}
	}
	_, body := call(t, srv, "GET", "/conversations/promises", "rt", "")
	ps, _ := body["promises"].([]any)
	if len(ps) != 1 {
		t.Fatalf("promises: %v", body)
	}
	if p := ps[0].(map[string]any); p["source"] != "a call" || p["by"] != "a colleague" || p["to"] != "the team" ||
		p["chat_id"] != "" || p["message_id"] != "" {
		t.Errorf("promise: %v", p)
	}
}
