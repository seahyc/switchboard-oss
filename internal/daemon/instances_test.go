package daemon

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// ownedConnector is a fakeConnector that owns the chats of one mailbox.
type ownedConnector struct {
	*fakeConnector
	account string
}

func (o *ownedConnector) AccountIDs() []string { return []string{"gmail:" + o.account} }
func (o *ownedConnector) OwnsChat(chatID string) bool {
	return strings.HasPrefix(chatID, "gmail:"+o.account+":")
}

func TestInstancesRouteByOwner(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	me := &ownedConnector{&fakeConnector{name: "gmail"}, "me@example.com"}
	bot := &ownedConnector{&fakeConnector{name: "gmail"}, "bot@example.com"}
	d.Register(me)
	d.RegisterAs("gmail:bot@example.com", bot)
	d.RegisterAs("gmail:bot@example.com", &fakeConnector{name: "gmail"}) // duplicate: ignored

	if c, _ := d.connectorFor("gmail:bot@example.com:t1"); c != bot {
		t.Fatalf("bot thread routed to %v", c)
	}
	if c, _ := d.connectorFor("gmail:me@example.com:t1"); c != me {
		t.Fatalf("own thread routed to %v", c)
	}
	if c, _ := d.connectorFor("gmail:other@example.com:t1"); c != me {
		t.Fatalf("unowned thread must go to the primary, got %v", c)
	}
	inst := d.Instances()
	if len(inst) != 2 || inst[0].Name != "gmail" || !inst[0].Primary || inst[1].Name != "gmail:bot@example.com" || inst[1].Primary ||
		inst[1].Accounts[0] != "gmail:bot@example.com" {
		t.Fatalf("instances = %+v", inst)
	}
	h, err := d.ConnectorHealth(context.Background(), "gmail:bot@example.com")
	if err != nil || !h.Connected || h.Accounts[0] != "gmail:bot@example.com" {
		t.Fatalf("health = %+v %v", h, err)
	}
}

// An account that is not the user's never teaches self ids, and is_self on its
// events means the user sent it.
func TestNotOwnerAccounts(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", SelfIDs: []string{"me@example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	d.SetNotOwnerAccounts([]string{"gmail:bot@example.com"})
	d.pipe.SetNotOwner(d.isNotOwner)
	ctx := context.Background()
	ingest := func(id, account, sender string, isSelf bool, mentions ...string) {
		m := event.Message{Platform: "gmail", AccountID: account, ChatID: account + ":t", ChatType: event.ChatEmail,
			Sender: event.Sender{PlatformUserID: sender, IsSelf: isSelf}, Mentions: mentions,
			TS: time.Now(), Kind: event.KindText, Text: id, Source: event.SourceLive}
		m.SetID(id)
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	ingest("from-bot", "gmail:bot@example.com", "bot@example.com", true)
	ingest("from-me-to-bot", "gmail:bot@example.com", "me@example.com", false)
	ingest("to-bot", "gmail:me@example.com", "x@example.com", false, "bot@example.com")
	if d.pipe.SelfIDs()["bot@example.com"] {
		t.Fatal("the bot's address became a self id")
	}
	for id, want := range map[string]bool{"from-bot": false, "from-me-to-bot": true} {
		m, ok, _ := d.store.MessageByID(ctx, "gmail:"+id)
		if !ok || m.Sender.IsSelf != want {
			t.Errorf("%s is_self = %v, want %v", id, m.Sender.IsSelf, want)
		}
	}
	if ms, _ := d.store.Mentions(ctx, time.Time{}, 10); len(ms) != 0 {
		t.Fatalf("a mention of the bot counted as the user's: %d", len(ms))
	}
}
