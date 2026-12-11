package store

import (
	"context"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

func TestContentReplacesEmptySystemPlaceholder(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	ts := time.Date(2026, 11, 26, 21, 0, 0, 0, time.UTC)
	ph := mkMsg(event.PlatformWhatsApp, "K1", "whatsapp:g1", "", ts)
	ph.Kind = event.KindSystem
	if r, err := s.Append(ctx, ph, nil); err != nil || !r.Inserted {
		t.Fatalf("placeholder: %v %v", r, err)
	}
	real := mkMsg(event.PlatformWhatsApp, "K1", "whatsapp:g1", "the actual words", ts)
	r, err := s.Append(ctx, real, nil)
	if err != nil || !r.Inserted {
		t.Fatalf("real: inserted=%v err=%v", r.Inserted, err)
	}
	var kind, text string
	if err := s.db.QueryRow(`SELECT kind, text FROM messages WHERE id=?`, real.ID).Scan(&kind, &text); err != nil {
		t.Fatal(err)
	}
	if kind != event.KindText || text != "the actual words" {
		t.Fatalf("got %q %q", kind, text)
	}
	var n int
	s.db.QueryRow(`SELECT COUNT(*) FROM messages_fts WHERE messages_fts MATCH 'actual'`).Scan(&n)
	if n != 1 {
		t.Fatalf("fts rows = %d", n)
	}
	var logBody string
	s.db.QueryRow(`SELECT sb_body(body, body_z) FROM event_log WHERE id=?`, real.ID).Scan(&logBody)
	if want := "the actual words"; !contains(logBody, want) {
		t.Fatalf("event_log not upgraded")
	}
	// A second copy is still a no-op.
	if r, _ := s.Append(ctx, real, nil); r.Inserted {
		t.Fatal("duplicate re-inserted")
	}
}

func TestRealMessageIsNotReplaced(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	ts := time.Date(2026, 11, 26, 21, 0, 0, 0, time.UTC)
	first := mkMsg(event.PlatformWhatsApp, "K2", "whatsapp:g1", "first", ts)
	s.Append(ctx, first, nil)
	second := mkMsg(event.PlatformWhatsApp, "K2", "whatsapp:g1", "second", ts)
	if r, _ := s.Append(ctx, second, nil); r.Inserted {
		t.Fatal("real message replaced")
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
