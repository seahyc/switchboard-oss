package lark

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
)

// A live message that addresses the bot still has its linked files followed,
// now that it is no longer filed in a bot inbox table; with no one to follow
// them, nothing is looked up.
func TestAddressedMessagesFollowTheirDocLinks(t *testing.T) {
	text := func(s string) string { b, _ := json.Marshal(map[string]string{"text": s}); return string(b) }
	c := &Connector{now: time.Now, bot: connectors.BotIdentity{ID: testBot, Name: "Assistant"}, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx := context.Background()
	// No follower: the bot is not looked up (this connector has no client to look it up with).
	unknown := &Connector{now: time.Now, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	unknown.followAddressedDocLinks(ctx, received("p2p", "user", text("https://example.larksuite.com/docx/abc")), "")

	var got []string
	c.SetDocEvents(nil, func(string, []byte) {}, func(text, sender string) { got = append(got, sender+"|"+text) })
	c.followAddressedDocLinks(ctx, received("p2p", "user", text("see https://example.larksuite.com/docx/abc")), "")
	c.followAddressedDocLinks(ctx, received("group", "user", text("@_user_1 this https://example.larksuite.com/base/xyz"), mention("@_user_1", testBot, "Assistant")), "")
	c.followAddressedDocLinks(ctx, received("p2p", "app", text("https://example.larksuite.com/docx/other")), "") // another app: not addressed
	want := []string{"ou_person|see https://example.larksuite.com/docx/abc", "ou_person|this https://example.larksuite.com/base/xyz"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("followed %q, want %q", got, want)
	}
}
