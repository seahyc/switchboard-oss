package extract

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

type fakeSource struct{ paths map[string]string }

func (f fakeSource) LocalPath(_ context.Context, id string) (store.MediaRow, string, error) {
	return store.MediaRow{ID: id}, f.paths[id], nil
}

// The worker reads stored attachments newest first, records each once, and the
// text is then searchable. Runs where bubblewrap works.
func TestWorkerExtractsStoredAttachments(t *testing.T) {
	sb := sandboxOrSkip(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	st, err := store.Open(filepath.Join(t.TempDir(), "s.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	dir := t.TempDir()
	note := filepath.Join(dir, "note")
	os.WriteFile(note, []byte("Pick up the hydrangeas from the florist on Saturday"), 0o600)
	clip := filepath.Join(dir, "clip")
	os.WriteFile(clip, []byte("\x00\x00\x00\x20ftypisom video bytes"), 0o600)
	ts := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for _, m := range []event.Message{
		{ID: "telegram:n", Platform: "telegram", ChatID: "telegram:c", TS: ts, Kind: event.KindMedia, Attachments: []event.Attachment{{Type: "document", MIME: "text/plain", Name: "note.txt"}}},
		{ID: "telegram:v", Platform: "telegram", ChatID: "telegram:c", TS: ts.Add(time.Minute), Kind: event.KindMedia, Attachments: []event.Attachment{{Type: "video", MIME: "video/mp4"}}},
	} {
		if _, err := st.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
		a := m.Attachments[0]
		if _, err := st.EnqueueMedia(ctx, []store.MediaItem{{ID: m.ID + "#0", EventID: m.ID, ChatID: m.ChatID, Platform: m.Platform, Type: a.Type, MIME: a.MIME, Name: a.Name, MsgTS: m.TS}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.DB().Exec(`UPDATE media SET status='stored', stored=1, hash=id`); err != nil {
		t.Fatal(err)
	}
	w := NewWorker(st, fakeSource{paths: map[string]string{"telegram:n#0": note, "telegram:v#0": clip}}, nil,
		WorkerConfig{Extract: Config{Sandbox: sb}, RatePerMin: 600, MaxLoadPerCPU: 1000}, slog.Default())
	go w.Run(ctx)
	for ctx.Err() == nil {
		if s := w.Status(); s.Done >= 2 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	hits, err := st.SearchMediaText(context.Background(), "hydrangeas florist", "", nil, time.Time{}, 10)
	if err != nil || len(hits) != 1 || hits[0].EventID != "telegram:n" || hits[0].Extractor != "text" {
		t.Fatalf("hits = %+v %v", hits, err)
	}
	if r, ok, _ := st.MediaTextByID(context.Background(), "telegram:v#0"); !ok || r.Status != store.TextUnsupported {
		t.Fatalf("video = %+v %v", r, ok)
	}
	// Read one again at once, ahead of the queue.
	r, err := w.ExtractNow(context.Background(), "telegram:n#0")
	if err != nil || r.Status != store.TextDone || r.Chars == 0 {
		t.Fatalf("extract now = %+v %v", r, err)
	}
	if _, err := w.ExtractNow(context.Background(), "nope#0"); err == nil {
		t.Fatal("unknown media extracted")
	}
}
