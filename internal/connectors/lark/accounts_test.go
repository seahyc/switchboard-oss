package lark

import (
	"context"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

func TestSightAsBot(t *testing.T) {
	c := &Connector{now: time.Now, bot: connectors.BotIdentity{ID: "ou_bot"}}
	m := event.Message{AccountID: "lark:ou_user"}
	c.sightAsBot(context.Background(), &m)
	if m.AccountID != "lark:ou_user" {
		t.Fatalf("bot account off, got %s", m.AccountID)
	}
	if ids := c.BotAccountIDs(); len(ids) != 1 || ids[0] != "lark:ou_bot" {
		t.Fatalf("bot ids = %v", ids)
	}
	c.EnableBotAccount()
	c.sightAsBot(context.Background(), &m)
	if m.AccountID != "lark:ou_bot" {
		t.Fatalf("bot account on, got %s", m.AccountID)
	}
	// Identity unknown and lookup recently failed: the event stays the user's.
	c2 := &Connector{now: time.Now, botAccount: true, botFailedAt: time.Now()}
	m2 := event.Message{AccountID: "lark:ou_user"}
	c2.sightAsBot(context.Background(), &m2)
	if m2.AccountID != "lark:ou_user" {
		t.Fatalf("unknown bot, got %s", m2.AccountID)
	}
}
