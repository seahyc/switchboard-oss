package telegram

import (
	"errors"
	"testing"
	"time"

	"github.com/gotd/td/tg"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// Two accounts: the legacy one (bare ids) and a further one (qualified ids).
const otherSelf = int64(3000)

func accountIndex(self int64, qual string) entityIndex {
	ix := testIndex()
	ix.selfID = self
	ix.qual = qual
	return ix
}

func tgMsg(id int, peer tg.PeerClass) *tg.Message {
	return &tg.Message{ID: id, PeerID: peer, Date: int(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Unix()), Message: "x"}
}

// The same message number in each account's direct chat with the same person,
// and in a basic group both are in, is a different message per account:
// their ids must differ. A message in a channel or supergroup is the same
// message for both: one id.
func TestTwoAccountsNeverShareAnIDForDifferentMessages(t *testing.T) {
	legacy := accountIndex(selfID, "")
	other := accountIndex(otherSelf, "3000")
	perAccount := []tg.PeerClass{&tg.PeerUser{UserID: aliceID}, &tg.PeerChat{ChatID: 55}}
	for _, peer := range perAccount {
		a := mapMessage(tgMsg(7, peer), legacy, event.SourceLive, ingestT)
		b := mapMessage(tgMsg(7, peer), other, event.SourceLive, ingestT)
		if a.ID == b.ID {
			t.Fatalf("peer %T: both accounts produced id %q for different messages", peer, a.ID)
		}
		if _, ok := peer.(*tg.PeerUser); ok && a.ChatID == b.ChatID {
			t.Fatalf("direct chat id %q is shared by two accounts' conversations", a.ChatID)
		}
	}
	// The legacy instance keeps the ids already stored.
	if got := mapMessage(tgMsg(7, &tg.PeerUser{UserID: aliceID}), legacy, event.SourceLive, ingestT); got.ID != "telegram:user:2001:7" || got.ChatID != "telegram:user:2001" {
		t.Fatalf("legacy ids changed: %q in %q", got.ID, got.ChatID)
	}
	dm := mapMessage(tgMsg(7, &tg.PeerUser{UserID: aliceID}), other, event.SourceLive, ingestT)
	if dm.ID != "telegram:3000/user:2001:7" || dm.ChatID != "telegram:3000/user:2001" || dm.AccountID != "telegram:3000" {
		t.Fatalf("further account's direct message = %q in %q as %q", dm.ID, dm.ChatID, dm.AccountID)
	}
	grp := mapMessage(tgMsg(7, &tg.PeerChat{ChatID: 55}), other, event.SourceLive, ingestT)
	if grp.ID != "telegram:3000/chat:55:7" || grp.ChatID != "telegram:chat:55" {
		t.Fatalf("further account's basic group message = %q in %q", grp.ID, grp.ChatID)
	}
	// A reply points at the replied-to message as this account numbers it.
	r := tgMsg(8, &tg.PeerUser{UserID: aliceID})
	r.ReplyTo = &tg.MessageReplyHeader{ReplyToMsgID: 7}
	if got := mapMessage(r, other, event.SourceLive, ingestT); got.ReplyTo != dm.ID {
		t.Fatalf("reply_to = %q, want %q", got.ReplyTo, dm.ID)
	}
	if del := mapDeleteQ(&tg.PeerUser{UserID: aliceID}, []int{7}, otherSelf, "3000", ingestT); del[0].ID != dm.ID {
		t.Fatalf("delete id %q, want %q", del[0].ID, dm.ID)
	}
}

func TestSharedChannelMessageIsOneEvent(t *testing.T) {
	legacy := accountIndex(selfID, "")
	other := accountIndex(otherSelf, "3000")
	for _, peer := range []tg.PeerClass{&tg.PeerChannel{ChannelID: 77}, &tg.PeerChannel{ChannelID: 88}} {
		a := mapMessage(tgMsg(42, peer), legacy, event.SourceLive, ingestT)
		b := mapMessage(tgMsg(42, peer), other, event.SourceLive, ingestT)
		if a.ID != b.ID || a.ChatID != b.ChatID {
			t.Fatalf("channel message: %q in %q vs %q in %q, want one id", a.ID, a.ChatID, b.ID, b.ChatID)
		}
		if a.AccountID == b.AccountID {
			t.Fatalf("both sightings name account %q", a.AccountID)
		}
	}
}

func TestLocalChatChecksTheAccount(t *testing.T) {
	c := New(Config{QualifyIDs: true})
	c.self = &tg.User{ID: otherSelf, Self: true}
	if got, err := c.localChat("telegram:3000/user:2001"); err != nil || got != "telegram:user:2001" {
		t.Fatalf("own chat: %q, %v", got, err)
	}
	if got, err := c.localChat("telegram:channel:77"); err != nil || got != "telegram:channel:77" {
		t.Fatalf("global chat: %q, %v", got, err)
	}
	for _, bad := range []string{"telegram:1000/user:2001", "telegram:user:2001"} {
		if _, err := c.localChat(bad); !errors.Is(err, connectors.ErrNoConnector) {
			t.Fatalf("%s: want refusal, got %v", bad, err)
		}
	}
	if !c.OwnsChat("telegram:3000/user:2001") || c.OwnsChat("telegram:user:2001") || c.OwnsChat("telegram:channel:77") {
		t.Fatal("OwnsChat: only this account's qualified chats")
	}
	if got := c.qualifyMsg("telegram:chat:55:9"); got != "telegram:3000/chat:55:9" {
		t.Fatalf("qualifyMsg = %q", got)
	}
	if ids := c.AccountIDs(); len(ids) != 1 || ids[0] != "telegram:3000" {
		t.Fatalf("AccountIDs = %v", ids)
	}

	legacy := New(Config{})
	legacy.self = &tg.User{ID: selfID, Self: true}
	if got, err := legacy.localChat("telegram:user:2001"); err != nil || got != "telegram:user:2001" {
		t.Fatalf("legacy chat: %q, %v", got, err)
	}
	if legacy.OwnsChat("telegram:user:2001") {
		t.Fatal("the legacy instance claims no chat: it is the primary")
	}
}
