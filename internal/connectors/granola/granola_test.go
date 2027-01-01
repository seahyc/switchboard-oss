package granola

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// fakeGranola serves /v1/notes, /v1/notes/{id} and /v1/notes/{id}/transcript from
// a mutable set of notes.
type fakeGranola struct {
	mu        sync.Mutex
	notes     map[string]Note
	tooLarge  map[string]bool
	key       string
	afterSeen []string
	fetches   map[string]int
}

func (f *fakeGranola) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Header.Get("Authorization") != "Bearer "+f.key {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/v1/notes")
	switch {
	case path == "":
		after, _ := time.Parse(time.RFC3339, r.URL.Query().Get("updated_after"))
		f.afterSeen = append(f.afterSeen, r.URL.Query().Get("updated_after"))
		var out []NoteSummary
		for _, n := range f.notes {
			if u, _ := time.Parse(time.RFC3339, n.UpdatedAt); u.After(after) {
				out = append(out, n.NoteSummary)
			}
		}
		// two pages: the first holds one note
		if r.URL.Query().Get("cursor") == "" && len(out) > 1 {
			sortByUpdated(out)
			next := "p2"
			_ = json.NewEncoder(w).Encode(listPage{Notes: out[:1], HasMore: true, Cursor: &next})
			return
		}
		if r.URL.Query().Get("cursor") == "p2" {
			sortByUpdated(out)
			out = out[1:]
		}
		_ = json.NewEncoder(w).Encode(listPage{Notes: out})
	case strings.HasSuffix(path, "/transcript"):
		id := strings.TrimSuffix(strings.TrimPrefix(path, "/"), "/transcript")
		items := f.notes[id].Transcript
		if r.URL.Query().Get("cursor") == "" {
			next := "t2"
			_ = json.NewEncoder(w).Encode(transcriptPage{Transcript: items[:1], HasMore: true, Cursor: &next})
			return
		}
		_ = json.NewEncoder(w).Encode(transcriptPage{Transcript: items[1:]})
	default:
		id := strings.TrimPrefix(path, "/")
		n, ok := f.notes[id]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		f.fetches[id]++
		if r.URL.Query().Get("include") == "transcript" && f.tooLarge[id] {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		if r.URL.Query().Get("include") != "transcript" {
			n.Transcript = nil
		}
		_ = json.NewEncoder(w).Encode(n)
	}
}

func sp(s string) *string { return &s }

func note(id, updated string) Note {
	n := Note{
		NoteSummary: NoteSummary{ID: id, Title: sp("Weekly sync " + id), Owner: User{Name: sp("Owner"), Email: "owner@example.com"},
			CreatedAt: "2026-12-01T09:00:00Z", UpdatedAt: updated},
		WebURL:          "https://notes.example/" + id,
		CalendarEvent:   &CalendarEvent{ScheduledStart: sp("2026-12-01T09:00:00Z"), ScheduledEnd: sp("2026-12-01T09:30:00Z")},
		Attendees:       []User{{Name: sp("Ann"), Email: "ann@example.com"}},
		SummaryMarkdown: sp("### Decisions\n- Ship it"),
		PrivateNotes:    sp("ask about budget"),
		Transcript: []TranscriptItem{
			{Speaker: Speaker{Source: "microphone", Attribution: "me"}, Text: "Hello.", StartTime: "2026-12-01T09:00:05Z"},
			{Speaker: Speaker{Source: "microphone", Attribution: "me"}, Text: "Shall we start?", StartTime: "2026-12-01T09:00:07Z"},
			{Speaker: Speaker{Source: "speaker", Attribution: "them", Diarization: "Speaker B"}, Text: "Yes.", StartTime: "2026-12-01T09:00:09Z"},
		},
	}
	return n
}

func setup(t *testing.T, notes ...Note) (*fakeGranola, *Connector) {
	t.Helper()
	f := &fakeGranola{notes: map[string]Note{}, tooLarge: map[string]bool{}, key: "grn_test", fetches: map[string]int{}}
	for _, n := range notes {
		f.notes[n.ID] = n
	}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	key := filepath.Join(dir, "key")
	if err := os.WriteFile(key, []byte("grn_test\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := New(Config{BaseURL: srv.URL, TokenFile: key, Owner: "Owner@Example.com", StatePath: filepath.Join(dir, "state.json"),
		Lookback: 50 * 365 * 24 * time.Hour}) // the notes have fixed dates
	if err != nil {
		t.Fatal(err)
	}
	return f, c
}

func tick(t *testing.T, c *Connector) []event.Message {
	t.Helper()
	got, err := tickWith(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// tickWith ticks while a stand-in pipeline stores each message (calls Stored
// with storeErr), as the daemon's does.
func tickWith(c *Connector, storeErr error) ([]event.Message, error) {
	out := make(chan event.Message, 100)
	var msgs []event.Message
	done := make(chan struct{})
	go func() {
		for m := range out {
			msgs = append(msgs, m)
			if m.Stored != nil {
				m.Stored(storeErr)
			}
		}
		close(done)
	}()
	err := c.Tick(context.Background(), out)
	close(out)
	<-done
	return msgs, err
}

func TestNotesBecomeMeetingChats(t *testing.T) {
	_, c := setup(t, note("not_aaaaaaaaaaaaaa", "2026-12-01T10:00:00Z"))
	msgs := tick(t, c)
	if len(msgs) != 3 {
		t.Fatalf("want summary + 2 turns, got %d", len(msgs))
	}
	s := msgs[0]
	if s.ID != "granola:not_aaaaaaaaaaaaaa:summary" || s.ChatID != "granola:not_aaaaaaaaaaaaaa" || s.ChatType != event.ChatMeeting ||
		s.AccountID != "granola:owner@example.com" || !s.Sender.IsSelf || s.Platform != event.PlatformGranola {
		t.Fatalf("summary: %+v", s)
	}
	for _, want := range []string{"Meeting notes: Weekly sync", "Ann <ann@example.com>", "### Decisions", "My notes:\nask about budget", "https://notes.example/"} {
		if !strings.Contains(s.Text, want) {
			t.Fatalf("summary text lacks %q:\n%s", want, s.Text)
		}
	}
	if strings.Contains(string(s.Raw), "Shall we start") {
		t.Fatal("the summary's raw payload must not carry the transcript")
	}
	if msgs[1].Text != "Hello. Shall we start?" || !msgs[1].Sender.IsSelf || msgs[1].ID != "granola:not_aaaaaaaaaaaaaa:t0" {
		t.Fatalf("first turn: %+v", msgs[1])
	}
	if msgs[2].Text != "Yes." || msgs[2].Sender.IsSelf || msgs[2].Sender.DisplayName != "Speaker B" {
		t.Fatalf("second turn: %+v", msgs[2])
	}
	if titles, _ := c.ChatMetadata(context.Background()); len(titles) != 1 || titles[0].Title != "Weekly sync not_aaaaaaaaaaaaaa" {
		t.Fatalf("chat metadata: %+v", titles)
	}
}

func TestOnlyChangedNotesAreFetchedAgainAndLateNotesCatchUp(t *testing.T) {
	f, c := setup(t, note("not_aaaaaaaaaaaaaa", "2026-12-01T10:00:00Z"), note("not_bbbbbbbbbbbbbb", "2026-12-02T10:00:00Z"))
	if got := len(tick(t, c)); got != 6 {
		t.Fatalf("first tick: %d messages", got)
	}
	if got := len(tick(t, c)); got != 0 {
		t.Fatalf("nothing changed, yet %d messages", got)
	}
	// A meeting recorded on 1 Dec while the laptop was offline is summarised days later:
	// its creation is old, its update new.
	f.mu.Lock()
	late := note("not_cccccccccccccc", "2026-12-05T08:00:00Z")
	f.notes[late.ID] = late
	edited := f.notes["not_aaaaaaaaaaaaaa"]
	edited.UpdatedAt = "2026-12-05T09:00:00Z"
	edited.SummaryMarkdown = sp("### Decisions\n- Ship it on Friday")
	f.notes[edited.ID] = edited
	f.mu.Unlock()
	msgs := tick(t, c)
	if len(msgs) != 6 {
		t.Fatalf("late note + edited note: %d messages", len(msgs))
	}
	if f.fetches["not_bbbbbbbbbbbbbb"] != 1 {
		t.Fatalf("an unchanged note was fetched again: %d", f.fetches["not_bbbbbbbbbbbbbb"])
	}
	if !strings.Contains(msgs[3].Text, "Friday") || msgs[3].ID != "granola:not_aaaaaaaaaaaaaa:summary" || msgs[3].EditedTS == nil {
		t.Fatalf("edited summary keeps its id and carries the change: %+v", msgs[3])
	}
	last := f.afterSeen[len(f.afterSeen)-1]
	if last != "2026-12-02T04:00:00Z" {
		t.Fatalf("the poll should ask from the cursor minus the overlap, asked %s", last)
	}
}

func TestStateSurvivesARestart(t *testing.T) {
	f, c := setup(t, note("not_aaaaaaaaaaaaaa", "2026-12-01T10:00:00Z"))
	tick(t, c)
	again, err := New(c.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(tick(t, again)); got != 0 {
		t.Fatalf("after a restart nothing is new, got %d", got)
	}
	if f.fetches["not_aaaaaaaaaaaaaa"] != 1 {
		t.Fatalf("fetched %d times", f.fetches["not_aaaaaaaaaaaaaa"])
	}
	info, _ := os.Stat(c.cfg.StatePath)
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("state file mode %v", info.Mode().Perm())
	}
}

func TestATooLargeTranscriptIsPaged(t *testing.T) {
	f, c := setup(t, note("not_aaaaaaaaaaaaaa", "2026-12-01T10:00:00Z"))
	f.tooLarge["not_aaaaaaaaaaaaaa"] = true
	msgs := tick(t, c)
	if len(msgs) != 3 || msgs[1].Text != "Hello. Shall we start?" || msgs[2].Text != "Yes." {
		t.Fatalf("paged transcript: %d messages %+v", len(msgs), msgs)
	}
}

func TestARefusedKeyNeedsAuth(t *testing.T) {
	f, c := setup(t, note("not_aaaaaaaaaaaaaa", "2026-12-01T10:00:00Z"))
	f.key = "another"
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan event.Message, 10)
	done := make(chan struct{})
	go func() { _ = c.Connect(ctx, out); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, _ := c.Status(ctx)
		if st.NeedsAuth {
			if strings.Contains(st.Detail, "grn_test") {
				t.Fatal("the key must never appear in the status")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("status never asked for auth: %+v", st)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
}

// backfillWith backfills one chat while a stand-in pipeline stores each message
// (calls Stored with storeErr), as the daemon's does.
func backfillWith(c *Connector, chatID string, storeErr error) ([]event.Message, error) {
	out := make(chan event.Message, 100)
	var msgs []event.Message
	done := make(chan struct{})
	go func() {
		for m := range out {
			msgs = append(msgs, m)
			if m.Stored != nil {
				m.Stored(storeErr)
			}
		}
		close(done)
	}()
	err := c.Backfill(context.Background(), chatID, time.Time{}, out)
	close(out)
	<-done
	return msgs, err
}

func TestBackfillOfOneMeeting(t *testing.T) {
	_, c := setup(t, note("not_aaaaaaaaaaaaaa", "2026-12-01T10:00:00Z"))
	msgs, err := backfillWith(c, "granola:not_aaaaaaaaaaaaaa", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range msgs {
		if m.Source != event.SourceBackfill {
			t.Fatalf("source %q", m.Source)
		}
	}
	if len(msgs) != 3 {
		t.Fatalf("%d messages", len(msgs))
	}
}

// A one-meeting backfill records the transcript as sent only once its turns are
// stored, and that record survives a restart.
func TestBackfillRecordsTheTranscriptOnlyOnceStored(t *testing.T) {
	_, c := setup(t, note("not_aaaaaaaaaaaaaa", "2026-12-01T10:00:00Z"))
	if _, err := backfillWith(c, "granola:not_aaaaaaaaaaaaaa", errors.New("disk full")); err == nil {
		t.Fatal("a storing error must fail the backfill")
	}
	if sig := c.sentSig("not_aaaaaaaaaaaaaa"); sig != "" {
		t.Fatalf("transcript recorded as sent before it was stored: %q", sig)
	}
	if _, err := backfillWith(c, "granola:not_aaaaaaaaaaaaaa", nil); err != nil {
		t.Fatal(err)
	}
	sig := c.sentSig("not_aaaaaaaaaaaaaa")
	if sig == "" {
		t.Fatal("stored transcript not recorded")
	}
	again, err := New(c.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got := again.sentSig("not_aaaaaaaaaaaaaa"); got != sig {
		t.Fatalf("after restart the transcript record is %q, want %q", got, sig)
	}
}

// Without the key owner's email the connector does not start: it could not
// tell the owner's notes from those colleagues shared.
func TestOwnerIsRequired(t *testing.T) {
	if _, err := New(Config{TokenFile: "/nonexistent", StatePath: filepath.Join(t.TempDir(), "s.json")}); err == nil || !strings.Contains(err.Error(), "-granola-owner") {
		t.Fatalf("started without an owner: %v", err)
	}
}

// A note a colleague shared is listed with the owner's notes: it is filed
// under the configured account, and neither its summary nor its "me"
// (microphone) turns are the owner's words.
func TestSharedNoteIsNotSelf(t *testing.T) {
	shared := note("not_ssssssssssssss", "2026-12-01T10:00:00Z")
	shared.Owner = User{Name: sp("Colleague"), Email: "other@example.com"}
	shared.Transcript = append(shared.Transcript, TranscriptItem{Speaker: Speaker{Source: "microphone"}, Text: "From my mic.", StartTime: "2026-12-01T09:00:11Z"})
	_, c := setup(t, shared, note("not_aaaaaaaaaaaaaa", "2026-12-02T10:00:00Z"))
	msgs := tick(t, c)
	var own, theirs []event.Message
	for _, m := range msgs {
		if m.AccountID != "granola:owner@example.com" {
			t.Fatalf("account %q, want the configured owner's for every note", m.AccountID)
		}
		if strings.Contains(m.ChatID, "not_ssss") {
			theirs = append(theirs, m)
		} else {
			own = append(own, m)
		}
	}
	if len(theirs) != 4 || len(own) != 3 {
		t.Fatalf("messages: %d shared, %d own", len(theirs), len(own))
	}
	for _, m := range theirs {
		if m.Sender.IsSelf {
			t.Fatalf("a shared note's message is self: %+v", m)
		}
	}
	if s := theirs[0]; s.Sender.Email != "other@example.com" || strings.Contains(s.Text, "My notes:") || !strings.Contains(s.Text, "Notes by Colleague:") {
		t.Fatalf("shared summary: %+v", s)
	}
	// "me" in the colleague's transcript is the colleague.
	if m := theirs[1]; m.Sender.Email != "other@example.com" || m.Sender.DisplayName != "Colleague" {
		t.Fatalf("shared note's me turn: %+v", m.Sender)
	}
	if m := theirs[3]; m.Text != "From my mic." || m.Sender.Email != "other@example.com" {
		t.Fatalf("shared note's microphone turn: %+v", m)
	}
	// The owner's own note (its email in another case) is self.
	if !own[0].Sender.IsSelf || !own[1].Sender.IsSelf || own[2].Sender.IsSelf {
		t.Fatalf("own note: %+v", own)
	}
}

// When a refetched note's transcript changed, its turns go out as edits, so
// the stored turns take the new text (the store keeps the first message under
// an id). An unchanged transcript goes out as before.
func TestChangedTranscriptTurnsAreEdits(t *testing.T) {
	f, c := setup(t, note("not_aaaaaaaaaaaaaa", "2026-12-01T10:00:00Z"))
	first := tick(t, c)
	for _, m := range first[1:] {
		if m.EditedTS != nil {
			t.Fatalf("a first transcript is not an edit: %+v", m)
		}
	}
	f.mu.Lock()
	n := f.notes["not_aaaaaaaaaaaaaa"]
	n.UpdatedAt = "2026-12-03T10:00:00Z"
	n.SummaryMarkdown = sp("### Decisions\n- Ship it later")
	f.notes[n.ID] = n
	f.mu.Unlock()
	for _, m := range tick(t, c)[1:] {
		if m.EditedTS != nil {
			t.Fatalf("an unchanged transcript was sent as edits: %+v", m)
		}
	}
	f.mu.Lock()
	n.UpdatedAt = "2026-12-04T10:00:00Z"
	n.Transcript = append([]TranscriptItem(nil), n.Transcript...)
	n.Transcript[2].Text = "Yes, let us."
	f.notes[n.ID] = n
	f.mu.Unlock()
	msgs := tick(t, c)
	turn := msgs[2]
	if turn.ID != "granola:not_aaaaaaaaaaaaaa:t1" || turn.Text != "Yes, let us." || turn.EditedTS == nil || !turn.EditedTS.Equal(time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("changed turn: %+v", turn)
	}
	// Through the store: the turn now reads the new text.
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	for _, m := range append(first, msgs...) {
		if _, err := st.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	got, ok, err := st.MessageByID(ctx, "granola:not_aaaaaaaaaaaaaa:t1")
	if err != nil || !ok || got.Text != "Yes, let us." {
		t.Fatalf("stored turn: %+v %v %v", got, ok, err)
	}
}

func TestANoteIsSeenOnlyOnceStored(t *testing.T) {
	_, c := setup(t, note("not_aaaaaaaaaaaaaa", "2026-12-01T10:00:00Z"))
	if _, err := tickWith(c, errors.New("disk full")); err == nil {
		t.Fatal("a storing error must fail the tick")
	}
	if c.state.Cursor != "" || c.state.Seen["not_aaaaaaaaaaaaaa"] != "" {
		t.Fatalf("note marked seen before it was stored: cursor %q seen %v", c.state.Cursor, c.state.Seen)
	}
	if msgs := tick(t, c); len(msgs) != 3 || c.state.Seen["not_aaaaaaaaaaaaaa"] == "" {
		t.Fatalf("retry: %d messages, seen %v", len(msgs), c.state.Seen)
	}
}
