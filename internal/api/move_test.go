package api

import (
	"context"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/store"
)

func (b *accountBotBackend) ConversationMove(ctx context.Context, m store.ConversationMove, title string, dryRun bool) (store.ConversationMove, error) {
	return b.st.MoveConversations(ctx, m, title, dryRun, time.Now())
}

// A move needs a credential that acts as the account and has a target; the
// new target's runtime must act as the account too.
func TestConversationMoveThroughItsCredentials(t *testing.T) {
	srv := wakeServer(t,
		`{"name":"desk","token_sha256":"`+hashOf("desk")+`","scope":{"accounts":[]},"send_as":["lark:ou_bot"],"wake_target":"desk"}`,
		`{"name":"stranger","token_sha256":"`+hashOf("stranger")+`","scope":{"accounts":[]},"send_as":["lark:ou_me"],"wake_target":"stranger"}`)
	body := func(account, from, to, target string) string {
		return `{"account":"` + account + `","from":"` + from + `","to":"` + to + `","to_target":"` + target + `","dry_run":true}`
	}
	for _, c := range []struct {
		name, token, body string
		want              int
	}{
		{"own target", "rt", body("lark:ou_bot", "a", "b", ""), 200},
		{"a runtime that acts as the account", "rt", body("lark:ou_bot", "a", "b", "desk"), 200},
		{"a runtime that does not", "rt", body("lark:ou_bot", "a", "b", "stranger"), 403},
		{"no such target", "rt", body("lark:ou_bot", "a", "b", "nowhere"), 403},
		{"another account", "rt", body("lark:ou_me", "a", "b", ""), 403},
		{"no send_as for it", "e2e", body("lark:ou_bot", "a", "b", ""), 403},
		{"no wake_target", "tc", body("lark:ou_bot", "a", "b", ""), 403},
		{"a reader", "reader", body("lark:ou_bot", "a", "b", ""), 403},
		{"same session", "rt", body("lark:ou_bot", "a", "a", ""), 400},
		{"no from", "rt", body("lark:ou_bot", "", "b", ""), 400},
	} {
		got, out := call(t, srv, "POST", "/conversations/move", c.token, c.body)
		if got != c.want {
			t.Errorf("%s: %d %v, want %d", c.name, got, out, c.want)
		}
		if c.want == 200 {
			holds, _ := out["holds"].([]any)
			promises, _ := out["promises"].([]any)
			if out["dry_run"] != true || holds == nil || promises == nil || out["move"] != float64(0) {
				t.Errorf("%s: %v", c.name, out)
			}
		}
	}
}
