package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

func TestMediaTextSaveSearchGrep(t *testing.T) {
	s := openMediaTextStore(t)
	ctx := context.Background()
	ts := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	m := event.Message{ID: "telegram:1:5", Platform: "telegram", ChatID: "telegram:1", TS: ts, Kind: event.KindMedia,
		Sender: event.Sender{PlatformUserID: "42"}, Attachments: []event.Attachment{{Type: "document", Name: "invoice.pdf"}}}
	if _, err := s.Append(ctx, m, nil); err != nil {
		t.Fatal(err)
	}
	rec := MediaText{ID: m.ID + "#0", Source: SourceAttachment, EventID: m.ID, ChatID: m.ChatID, Platform: "telegram",
		Name: "invoice.pdf", MsgTS: ts, Hash: "h1", Status: TextDone, Extractor: "pdftotext",
		Text: "Quarterly maintenance invoice for the Riverside apartment"}
	for i := 0; i < 2; i++ { // saving twice is harmless
		if err := s.SaveMediaText(ctx, rec); err != nil {
			t.Fatal(err)
		}
	}
	hits, err := s.SearchMediaText(ctx, "riverside apartment", "", nil, time.Time{}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].EventID != m.ID || hits[0].ID != m.ID+"#0" || hits[0].Name != "invoice.pdf" {
		t.Fatalf("hits = %+v", hits)
	}
	if mt := hits[0].Match(); mt.In != SourceAttachment || mt.MediaID != m.ID+"#0" || mt.Snippet == "" {
		t.Fatalf("match = %+v", mt)
	}
	// Filters: another platform, a later since, another sender.
	if h, _ := s.SearchMediaText(ctx, "riverside", "whatsapp", nil, time.Time{}, 10); len(h) != 0 {
		t.Fatalf("platform filter: %+v", h)
	}
	if h, _ := s.SearchMediaText(ctx, "riverside", "", nil, ts.Add(time.Hour), 10); len(h) != 0 {
		t.Fatalf("since filter: %+v", h)
	}
	if h, _ := s.SearchMediaText(ctx, "riverside", "", []SenderRef{{"telegram", "7"}}, time.Time{}, 10); len(h) != 0 {
		t.Fatalf("sender filter: %+v", h)
	}
	if h, _ := s.SearchMediaText(ctx, "riverside", "", []SenderRef{{"telegram", "42"}}, time.Time{}, 10); len(h) != 1 {
		t.Fatalf("sender match: %+v", h)
	}
	g, trunc, err := s.GrepMediaText(ctx, `(?i)maint\w+ invoice`, "", nil, time.Time{}, 10)
	if err != nil || trunc || len(g) != 1 || g[0].Snippet == "" {
		t.Fatalf("grep = %+v %v %v", g, trunc, err)
	}
	// Replacing the text replaces the index entry.
	rec.Text = "Something else entirely"
	if err := s.SaveMediaText(ctx, rec); err != nil {
		t.Fatal(err)
	}
	if h, _ := s.SearchMediaText(ctx, "riverside", "", nil, time.Time{}, 10); len(h) != 0 {
		t.Fatalf("stale index entry: %+v", h)
	}
	if h, _ := s.SearchMediaText(ctx, "entirely", "", nil, time.Time{}, 10); len(h) != 1 {
		t.Fatalf("new text not indexed: %+v", h)
	}
	// Same bytes elsewhere reuse the result.
	if st, ex, text, ok, err := s.MediaTextByHash(ctx, "h1"); err != nil || !ok || st != TextDone || ex != "pdftotext" || text == "" {
		t.Fatalf("by hash: %v %v %v %v %v", st, ex, text, ok, err)
	}
	// Purging the chat removes the text and its index entry.
	if _, err := s.PurgeChat(ctx, m.ChatID); err != nil {
		t.Fatal(err)
	}
	if h, _ := s.SearchMediaText(ctx, "entirely", "", nil, time.Time{}, 10); len(h) != 0 {
		t.Fatalf("purge left text: %+v", h)
	}
	if _, ok, _ := s.MediaTextByID(ctx, rec.ID); ok {
		t.Fatal("purge left the row")
	}
}

func TestMediaTextCandidatesAndRetries(t *testing.T) {
	s := openMediaTextStore(t)
	ctx := context.Background()
	old := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	items := []MediaItem{
		{ID: "a#0", EventID: "a", ChatID: "c", Platform: "telegram", Type: "image", MsgTS: old},
		{ID: "b#0", EventID: "b", ChatID: "c", Platform: "telegram", Type: "document", MsgTS: old.Add(time.Hour)},
	}
	if _, err := s.EnqueueMedia(ctx, items); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`UPDATE media SET status='stored', stored=1, hash=id`); err != nil {
		t.Fatal(err)
	}
	got, err := s.MediaTextCandidates(ctx, false, nil, time.Hour, 10)
	if err != nil || len(got) != 2 || got[0].ID != "b#0" {
		t.Fatalf("newest first: %+v %v", got, err)
	}
	// A failure waits for RetryAfter and stops after MaxExtractAttempts.
	fail := MediaText{ID: "b#0", Source: SourceAttachment, EventID: "b", ChatID: "c", Platform: "telegram", MsgTS: old, Status: TextFailed, Err: "boom"}
	if err := s.SaveMediaText(ctx, fail); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.MediaTextCandidates(ctx, false, nil, time.Hour, 10); len(got) != 1 || got[0].ID != "a#0" {
		t.Fatalf("failed item retried too soon: %+v", got)
	}
	if got, _ := s.MediaTextCandidates(ctx, false, nil, -time.Second, 10); len(got) != 2 {
		t.Fatalf("failed item not retried: %+v", got)
	}
	for i := 1; i < MaxExtractAttempts; i++ {
		if err := s.SaveMediaText(ctx, fail); err != nil {
			t.Fatal(err)
		}
	}
	if got, _ := s.MediaTextCandidates(ctx, false, nil, -time.Second, 10); len(got) != 1 {
		t.Fatalf("gave up item still listed: %+v", got)
	}
	// Evicted: only important chats.
	if _, err := s.db.Exec(`UPDATE media SET status='evicted', stored=0 WHERE id='a#0'`); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.MediaTextCandidates(ctx, true, []string{"image"}, time.Hour, 10); len(got) != 0 {
		t.Fatalf("evicted from an unranked chat: %+v", got)
	}
	if _, err := s.db.Exec(`INSERT INTO chats(chat_id, platform, chat_type, last_ts, importance) VALUES ('c','telegram','group','2026-11-01T00:00:00Z','important')`); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.MediaTextCandidates(ctx, true, []string{"image"}, time.Hour, 10); len(got) != 1 {
		t.Fatalf("evicted from an important chat: %+v", got)
	}
}

func TestSnippetAround(t *testing.T) {
	s := snippetAround("héllo wörld and more text here", 7, 12, 4)
	if s == "" || s[0:3] != "…" {
		t.Fatalf("snippet = %q", s)
	}
}

func openMediaTextStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}
