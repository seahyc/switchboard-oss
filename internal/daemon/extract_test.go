package daemon

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// A phrase only in an attachment's extracted text finds the message, marked
// with where it matched; a message whose own text matches is listed once.
func TestSearchAndGrepMatchAttachmentText(t *testing.T) {
	d, err := New(Config{DBPath: filepath.Join(t.TempDir(), "s.db")})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	t0 := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	withPDF := event.Message{ID: "whatsapp:A", Platform: "whatsapp", ChatID: "whatsapp:c", TS: t0, Kind: event.KindMedia, Text: "see attached",
		Attachments: []event.Attachment{{Type: "document", Name: "lease.pdf"}}}
	plain := event.Message{ID: "whatsapp:B", Platform: "whatsapp", ChatID: "whatsapp:c", TS: t0.Add(time.Hour), Kind: event.KindText, Text: "the tenancy clause is fine"}
	for _, m := range []event.Message{withPDF, plain} {
		if _, err := d.store.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.store.SaveMediaText(ctx, store.MediaText{ID: "whatsapp:A#0", Source: store.SourceAttachment, EventID: "whatsapp:A",
		ChatID: "whatsapp:c", Platform: "whatsapp", Name: "lease.pdf", MsgTS: t0, Status: store.TextDone, Extractor: "pdftotext",
		Text: "The tenancy clause allows early termination with two months notice"}); err != nil {
		t.Fatal(err)
	}
	got, err := d.Search(ctx, "tenancy clause", "", "", time.Time{}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].ID != "whatsapp:B" || got[0].MatchedIn != nil || got[1].ID != "whatsapp:A" {
		t.Fatalf("search = %+v", got)
	}
	if mi := got[1].MatchedIn; mi == nil || mi.In != "attachment" || mi.MediaID != "whatsapp:A#0" || mi.Name != "lease.pdf" || mi.Snippet == "" {
		t.Fatalf("matched_in = %+v", got[1].MatchedIn)
	}
	g, err := d.Grep(ctx, `early termination`, "", "", time.Time{}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(g.Matches) != 1 || g.Matches[0].ID != "whatsapp:A" || g.Matches[0].MatchedIn == nil {
		t.Fatalf("grep = %+v", g)
	}
	// The stored event never carries the annotation.
	m, _, _ := d.store.MessageByID(ctx, "whatsapp:A")
	if m.MatchedIn != nil {
		t.Fatal("matched_in stored")
	}
}
