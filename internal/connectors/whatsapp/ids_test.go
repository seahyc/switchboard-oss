package whatsapp

import (
	"errors"
	"testing"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

const (
	secondAccount = "wa:15550009999"
	secondUser    = "15550009999"
	thirdUser     = "15557770000"
)

func text(s string) *waE2E.Message { return &waE2E.Message{Conversation: proto.String(s)} }

// Two accounts in one group see a message under its one id: one event, a
// sighting per account. Each account's direct chat with the same person is
// that account's own conversation, so its chat id differs; the message ids
// stay the sender's, which differ for different messages.
func TestTwoAccountsIDs(t *testing.T) {
	grp := groupJID("120363000000000001")
	sender := dmJID(thirdUser)
	a := mapMessageQ(baseEvent(grp, sender, true, false, "3EB0AAAA", "", text("hi")), testAccount, "", event.SourceLive, fixedTS)
	b := mapMessageQ(baseEvent(grp, sender, true, false, "3EB0AAAA", "", text("hi")), secondAccount, secondUser, event.SourceLive, fixedTS)
	if a.ID != b.ID || a.ChatID != b.ChatID || a.AccountID == b.AccountID {
		t.Fatalf("shared group message: %q in %q (%s) vs %q in %q (%s), want one event seen by two accounts", a.ID, a.ChatID, a.AccountID, b.ID, b.ChatID, b.AccountID)
	}

	peer := dmJID(thirdUser)
	da := mapMessageQ(baseEvent(peer, peer, false, false, "3EB0BBBB", "", text("to legacy")), testAccount, "", event.SourceLive, fixedTS)
	db := mapMessageQ(baseEvent(peer, peer, false, false, "3EB0CCCC", "", text("to second")), secondAccount, secondUser, event.SourceLive, fixedTS)
	if da.ID == db.ID {
		t.Fatalf("different messages share id %q", da.ID)
	}
	if da.ChatID == db.ChatID {
		t.Fatalf("two accounts' direct chats share chat id %q", da.ChatID)
	}
	if da.ChatID != "whatsapp:"+thirdUser+"@s.whatsapp.net" {
		t.Fatalf("legacy chat id changed: %q", da.ChatID)
	}
	if want := "whatsapp:" + secondUser + "/" + thirdUser + "@s.whatsapp.net"; db.ChatID != want {
		t.Fatalf("further account's chat id %q, want %q", db.ChatID, want)
	}
	lid := types.NewJID("777", types.HiddenUserServer)
	if got := qualifiedChatID(lid, secondUser); got != "whatsapp:"+secondUser+"/777@lid" {
		t.Fatalf("lid chat %q", got)
	}
	if got := qualifiedChatID(types.NewJID("1", types.NewsletterServer), secondUser); got != "whatsapp:1@newsletter" {
		t.Fatalf("channel chat %q", got)
	}
}

func TestSplitQualified(t *testing.T) {
	for in, want := range map[string][2]string{
		"whatsapp:15550009999/15555550100@s.whatsapp.net": {"15550009999", "whatsapp:15555550100@s.whatsapp.net"},
		"whatsapp:15555550100@s.whatsapp.net":             {"", "whatsapp:15555550100@s.whatsapp.net"},
		"whatsapp:120363000000000001@g.us":                {"", "whatsapp:120363000000000001@g.us"},
	} {
		q, l := splitQualified(in)
		if q != want[0] || l != want[1] {
			t.Errorf("%s: %q %q", in, q, l)
		}
	}
}

func TestChatJIDChecksTheAccountWhenUnpaired(t *testing.T) {
	// A further account's instance that is not paired yet has no number: it
	// owns no qualified chat and refuses bare direct chats.
	c := &Connector{qualify: true}
	if _, err := c.chatJID("whatsapp:15550009999/15555550100@s.whatsapp.net"); !errors.Is(err, connectors.ErrNoConnector) {
		t.Fatalf("want refusal, got %v", err)
	}
	if _, err := c.chatJID("whatsapp:15555550100@s.whatsapp.net"); !errors.Is(err, connectors.ErrNoConnector) {
		t.Fatalf("bare direct chat: want refusal, got %v", err)
	}
	if jid, err := c.chatJID("whatsapp:120363000000000001@g.us"); err != nil || jid.Server != types.GroupServer {
		t.Fatalf("group: %v %v", jid, err)
	}
	legacy := &Connector{}
	if _, err := legacy.chatJID("whatsapp:15555550100@s.whatsapp.net"); err != nil {
		t.Fatalf("legacy: %v", err)
	}
	if legacy.OwnsChat("whatsapp:15555550100@s.whatsapp.net") {
		t.Fatal("the legacy instance claims no chat: it is the primary")
	}
}
