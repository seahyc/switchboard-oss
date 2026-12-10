package pipeline

import (
	"context"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

func mentionsSelf(t *testing.T, p *Pipeline, id string) int {
	t.Helper()
	var v int
	if err := p.store.DB().QueryRow(`SELECT mentions_self FROM messages WHERE id = ?`, id).Scan(&v); err != nil {
		t.Fatalf("read %s: %v", id, err)
	}
	return v
}

func TestMentionOfReceivingAccountIsSelf(t *testing.T) {
	p := New(newTestStore(t))
	m := msg("L1", "lark:c1", "hi @_user_1", time.Now(), event.SourceLive)
	m.Platform, m.AccountID, m.ChatType = event.PlatformLark, "lark:ou_me", event.ChatGroup
	m.Mentions = []string{"ou_me"}
	if _, err := p.Ingest(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	if mentionsSelf(t, p, m.ID) != 1 {
		t.Fatal("a mention of the receiving account should set mentions_self")
	}
}

func TestSelfSenderIDIsLearned(t *testing.T) {
	ctx := context.Background()
	p := New(newTestStore(t))
	ts := time.Now()

	// WhatsApp: the account is the phone number but the user posts as a lid.
	mine := msg("W1", "whatsapp:g1", "hello", ts, event.SourceLive)
	mine.AccountID, mine.ChatType = "wa:6500000000", event.ChatGroup
	mine.Sender = event.Sender{PlatformUserID: "999@lid", IsSelf: true}
	other := msg("W2", "whatsapp:g1", "@me look", ts.Add(time.Second), event.SourceLive)
	other.AccountID, other.ChatType = "wa:6500000000", event.ChatGroup
	other.Mentions = []string{"999@lid"}
	for _, m := range []event.Message{mine, other} {
		if _, err := p.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	if mentionsSelf(t, p, other.ID) != 1 {
		t.Fatal("a mention of an id the user sent from should set mentions_self")
	}
}

func TestSeedSelfRepairsStoredRows(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	old := New(s) // a run that knew no self ids yet
	ts := time.Now()
	tagged := msg("T1", "telegram:g1", "@me ping", ts, event.SourceBackfill)
	tagged.Platform, tagged.ChatType, tagged.Mentions = event.PlatformTelegram, event.ChatGroup, []string{"42"}
	untagged := msg("T2", "telegram:g1", "no tag", ts, event.SourceBackfill)
	untagged.Platform, untagged.ChatType, untagged.Mentions = event.PlatformTelegram, event.ChatGroup, []string{"7"}
	mine := msg("T3", "telegram:g1", "mine", ts, event.SourceBackfill)
	mine.Platform, mine.Sender = event.PlatformTelegram, event.Sender{PlatformUserID: "42", IsSelf: true}
	for _, m := range []event.Message{tagged, untagged, mine} {
		if _, err := old.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	// Ingest learned 42 only after T1 was stored, so T1 is still unmarked.
	if mentionsSelf(t, old, tagged.ID) != 0 {
		t.Fatal("precondition: T1 should be stored before 42 was known")
	}

	p := New(s)
	if err := p.SeedSelf(ctx); err != nil {
		t.Fatal(err)
	}
	if !p.SelfIDs()["42"] {
		t.Fatal("SeedSelf should learn sender ids from the user's stored messages")
	}
	if mentionsSelf(t, p, tagged.ID) != 1 || mentionsSelf(t, p, untagged.ID) != 0 {
		t.Fatal("SeedSelf should mark exactly the rows that mention the user")
	}
}
