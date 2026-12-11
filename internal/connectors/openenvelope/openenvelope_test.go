package openenvelope

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

const testToken = "oer.switchboard.test-secret-test-secret-0000"

// fakeServer serves whoami and a feed of `events` in pages of two, checking the token.
func fakeServer(t *testing.T, events []Event, scopes []string) (*httptest.Server, *[]string) {
	t.Helper()
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+testToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/agent/whoami":
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "switchboard", "member": "alex", "scopes": scopes})
		case "/api/agent/events":
			after := r.URL.Query().Get("after")
			asked = append(asked, after)
			start := 0
			for i, e := range events {
				if e.Cursor == after {
					start = i + 1
				}
			}
			end := min(start+2, len(events))
			page := events[start:end]
			next := after
			if len(page) > 0 {
				next = page[len(page)-1].Cursor
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"events": page, "next": next, "more": end < len(events)})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &asked
}

func newTest(t *testing.T, url string) (*Connector, string) {
	t.Helper()
	dir := t.TempDir()
	tok := filepath.Join(dir, "token")
	if err := os.WriteFile(tok, []byte(testToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(dir, "state.json")
	c, err := New(Config{BaseURL: url, TokenFile: tok, StatePath: state})
	if err != nil {
		t.Fatal(err)
	}
	return c, state
}

func feed() []Event {
	return []Event{
		{Cursor: "1.0.a", ID: "pt-a", Kind: "location.arrived", At: 1, RecordedAt: 1765418400000,
			Data: json.RawMessage(`{"lat":1.3554,"lng":103.9864,"place":"Changi Airport T3","motion":"still","battery":81}`)},
		{Cursor: "2.0.b", ID: "pt-b", Kind: "location.point", At: 2, RecordedAt: 1765418500000,
			Data: json.RawMessage(`{"lat":1.36,"lng":103.99,"place":null,"motion":"driving","accuracyM":250}`)},
		{Cursor: "3.1.q", ID: "ans-q", Kind: "phone.answer", At: 3, RecordedAt: 1765418600000,
			Data: json.RawMessage(`{"promptId":"q","askedBy":"mamba","question":"On SQ322?","answer":{"kind":"option","option":"yes","optionLabel":"Yes"}}`)},
		{Cursor: "4.0.c", ID: "x-c", Kind: "something.new", At: 4, RecordedAt: 1765418700000, Data: json.RawMessage(`{}`)},
		{Cursor: "5.0.d", ID: "pt-d", Kind: "location.left", At: 5, RecordedAt: 1765418800000,
			Data: json.RawMessage(`{"lat":1.3554,"lng":103.9864,"place":"Changi Airport T3"}`)},
	}
}

func drain(t *testing.T, c *Connector) []event.Message {
	t.Helper()
	got, err := drainWith(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// drainWith ticks while a stand-in pipeline stores each message (calls Stored
// with storeErr), as the daemon's does.
func drainWith(c *Connector, storeErr error) ([]event.Message, error) {
	out := make(chan event.Message, 100)
	var got []event.Message
	done := make(chan struct{})
	go func() {
		for m := range out {
			got = append(got, m)
			if m.Stored != nil {
				m.Stored(storeErr)
			}
		}
		close(done)
	}()
	err := c.Tick(context.Background(), out)
	close(out)
	<-done
	return got, err
}

func TestTickMapsPagesAndResumes(t *testing.T) {
	srv, asked := fakeServer(t, feed(), []string{"events"})
	c, state := newTest(t, srv.URL)
	got := drain(t, c)
	if len(got) != 4 {
		t.Fatalf("want 4 messages (unknown kind skipped), got %d", len(got))
	}
	want := []string{
		"Arrived at Changi Airport T3 (1.35540, 103.98640) · still, battery 81%",
		"At 1.36000, 103.99000 · driving, ±250 m",
		`Answered mamba's question "On SQ322?": Yes`,
		"Left Changi Airport T3 (1.35540, 103.98640)",
	}
	for i, m := range got {
		if m.Text != want[i] {
			t.Errorf("message %d text = %q, want %q", i, m.Text, want[i])
		}
		if m.AccountID != "openenvelope:alex" || m.ChatType != event.ChatContext || !m.Sender.IsSelf {
			t.Errorf("message %d envelope wrong: %+v", i, m)
		}
	}
	if got[0].ID != "openenvelope:pt-a" || got[0].ChatID != "openenvelope:alex:location" || got[0].Kind != event.KindSystem {
		t.Errorf("location message wrong: %+v", got[0])
	}
	if got[2].ChatID != "openenvelope:alex:phone" || got[2].Kind != event.KindText {
		t.Errorf("answer message wrong: %+v", got[2])
	}
	b, _ := os.ReadFile(state)
	if !strings.Contains(string(b), `"cursor":"5.0.d"`) {
		t.Errorf("state not saved at the end of the feed: %s", b)
	}
	// A restart resumes from the saved cursor and emits nothing new.
	c2, _ := newTest(t, srv.URL)
	c2.cfg.StatePath = state
	c2.state = stateFile{}
	if b, err := os.ReadFile(state); err == nil {
		_ = json.Unmarshal(b, &c2.state)
	}
	*asked = nil
	if again := drain(t, c2); len(again) != 0 {
		t.Errorf("resume replayed %d messages", len(again))
	}
	if len(*asked) != 1 || (*asked)[0] != "5.0.d" {
		t.Errorf("resume asked from %v, want [5.0.d]", *asked)
	}
}

func TestNeedsEventsScope(t *testing.T) {
	srv, _ := fakeServer(t, feed(), []string{"presence"})
	c, _ := newTest(t, srv.URL)
	if err := c.Tick(context.Background(), make(chan event.Message, 10)); err == nil {
		t.Fatal("tick with a token lacking the events scope succeeded")
	}
	c.lastErr = c.Tick(context.Background(), make(chan event.Message, 10))
	st, _ := c.Status(context.Background())
	if !st.NeedsAuth {
		t.Errorf("status should ask for a new token: %+v", st)
	}
}

func TestBackfillFiltersBySince(t *testing.T) {
	srv, _ := fakeServer(t, feed(), []string{"events"})
	c, _ := newTest(t, srv.URL)
	out := make(chan event.Message, 10)
	since := got0Time().Add(150_000_000_000) // between the 2nd (+100s) and 3rd (+200s) events
	if err := c.Backfill(context.Background(), "", since, out); err != nil {
		t.Fatal(err)
	}
	close(out)
	n := 0
	for m := range out {
		n++
		if m.Source != event.SourceBackfill {
			t.Errorf("backfill source = %q", m.Source)
		}
	}
	if n != 2 {
		t.Errorf("backfill since: want 2, got %d", n)
	}
}

func TestRejectsBadConfig(t *testing.T) {
	if _, err := New(Config{BaseURL: "ftp://x", TokenFile: "t"}); err == nil {
		t.Error("ftp URL accepted")
	}
	if _, err := New(Config{BaseURL: "http://127.0.0.1:3101"}); err == nil {
		t.Error("missing token file accepted")
	}
}

func got0Time() (t0 time.Time) { return time.UnixMilli(1765418400000).UTC() }

func TestCursorStaysUntilEventsAreStored(t *testing.T) {
	srv, _ := fakeServer(t, feed(), []string{"events"})
	c, _ := newTest(t, srv.URL)
	got, err := drainWith(c, errors.New("disk full"))
	if err == nil || len(got) == 0 {
		t.Fatalf("a storing error must fail the tick: %d messages, err %v", len(got), err)
	}
	if c.state.Cursor != "" {
		t.Fatalf("cursor moved to %q past events that were not stored", c.state.Cursor)
	}
	// Stored now: read again from the first page, and the cursor moves.
	if again := drain(t, c); len(again) != 4 || again[0].ID != got[0].ID || c.state.Cursor == "" {
		t.Fatalf("retry: %d messages, cursor %q", len(again), c.state.Cursor)
	}
}

func TestAPageThatNeverStoresIsGivenUpAfterStoreTries(t *testing.T) {
	srv, _ := fakeServer(t, feed(), []string{"events"})
	c, _ := newTest(t, srv.URL)
	for i := 1; i < connectors.StoreTries; i++ {
		if _, err := drainWith(c, errors.New("constraint failed")); err == nil || c.state.Cursor != "" {
			t.Fatalf("try %d: err %v, cursor %q: held while it may still be stored", i, err, c.state.Cursor)
		}
	}
	// The third try gives the first page up: the cursor moves past it (the next page, failing too, starts its own tries).
	if _, err := drainWith(c, errors.New("constraint failed")); c.state.Cursor == "" {
		t.Fatalf("after %d tries: err %v: the connector must move past the page", connectors.StoreTries, err)
	}
}
