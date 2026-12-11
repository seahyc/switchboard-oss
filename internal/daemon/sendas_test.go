package daemon

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// secondApp is a further Lark app instance with a bot of its own.
type secondApp struct {
	viewBotConnector
	botID string
}

func (s *secondApp) AccountIDs() []string    { return []string{"lark:ou_me2", "lark:" + s.botID} }
func (s *secondApp) BotAccountIDs() []string { return []string{"lark:" + s.botID} }

func TestSendAsAnAccount(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_ann"}})
	if err != nil {
		t.Fatal(err)
	}
	first := &viewBotConnector{fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}}
	second := &secondApp{viewBotConnector{fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}}, "ou_bot2"}
	d.Register(first)
	d.RegisterAs("lark:app2", second)
	d.SetBotSendPolicy(second, SendAsPolicy{Allow: []string{"ou_bob"}, PerMinute: 2, PerDay: 10})
	ctx := context.Background()

	// The user's own account is never sent as.
	if _, err := d.SendAs(ctx, "lark:ou_me", connectors.BotSendRequest{ChatID: "lark:oc_dm", Text: "x"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("user account: %v", err)
	}
	// The second app's bot writes only where someone it serves (its own allow
	// list, not -bot-allow-file) wrote to it, and through its own instance.
	ingestLark(t, d, "om_ann", "lark:ou_bot2", event.ChatDM, "ou_ann", "hi")
	if _, err := d.SendAs(ctx, "lark:ou_bot2", connectors.BotSendRequest{ChatID: "lark:oc_dm", Text: "x"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("ann is not on the second bot's list: %v", err)
	}
	ingestLark(t, d, "om_bob", "lark:ou_bot2", event.ChatDM, "ou_bob", "hi")
	if _, err := d.SendAs(ctx, "lark:ou_bot2", connectors.BotSendRequest{ChatID: "lark:oc_dm", Text: "answer"}); err != nil {
		t.Fatal(err)
	}
	if len(second.sent) != 1 || len(first.sent) != 0 {
		t.Fatalf("sent through the wrong app: first %d, second %d", len(first.sent), len(second.sent))
	}
	m, ok, _ := d.store.MessageByID(ctx, "lark:om_bot1")
	if !ok || m.AccountID != "lark:ou_bot2" {
		t.Fatalf("the send is filed under %q", m.AccountID)
	}
	// Its own cap.
	if err := d.ReactAs(ctx, "lark:ou_bot2", "", "lark:om_bob", "OK"); err != nil {
		t.Fatal(err)
	}
	if err := d.ReactAs(ctx, "lark:ou_bot2", "", "lark:om_bob", "OK"); !errors.Is(err, connectors.ErrBotRateLimited) {
		t.Fatalf("third action in a minute: %v", err)
	}
	// The first app's bot falls back to -bot-allow-file (ann) and its own cap.
	ingestLark(t, d, "om_ann1", "lark:ou_bot", event.ChatDM, "ou_ann", "hi")
	if _, err := d.SendAs(ctx, "lark:ou_bot", connectors.BotSendRequest{ChatID: "lark:oc_dm", Text: "a"}); err != nil {
		t.Fatal(err)
	}
	// Not a Lark chat.
	if _, err := d.SendAs(ctx, "lark:ou_bot", connectors.BotSendRequest{ChatID: "telegram:user:1", Text: "a"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("other platform: %v", err)
	}
}

// An account that is not the user's (a bot's mailbox) sends only in its own
// chats on its allow list; without one, nothing.
func TestSendAsANotOwnedAccount(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	me := &ownedConnector{&fakeConnector{name: "gmail"}, "me@example.com"}
	bot := &ownedConnector{&fakeConnector{name: "gmail"}, "bot@example.com"}
	d.Register(me)
	d.RegisterAs("gmail:bot@example.com", bot)
	d.SetNotOwnerAccounts([]string{"gmail:bot@example.com"})
	ctx := context.Background()
	req := connectors.BotSendRequest{ChatID: "gmail:bot@example.com:t1", Text: "x"}
	if _, err := d.SendAs(ctx, "gmail:bot@example.com", req); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("no allow list: %v", err)
	}
	d.SetAccountSendPolicy("gmail:bot@example.com", SendAsPolicy{Allow: []string{"gmail:bot@example.com:t1", "gmail:me@example.com:t1"}})
	if _, err := d.SendAs(ctx, "gmail:bot@example.com", req); err != nil {
		t.Fatal(err)
	}
	if len(bot.sent) != 1 || len(me.sent) != 0 {
		t.Fatal("sent through the wrong account")
	}
	// Listed, but the user's thread: refused.
	if _, err := d.SendAs(ctx, "gmail:bot@example.com", connectors.BotSendRequest{ChatID: "gmail:me@example.com:t1", Text: "x"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("user's chat: %v", err)
	}
	if _, err := d.SendAs(ctx, "gmail:me@example.com", req); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("the user's own mailbox: %v", err)
	}
	_ = time.Now
}
