package larkmail

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// pollOnce runs one Connect cycle and returns what it emitted.
func pollOnce(t *testing.T, c *Connector) []string {
	t.Helper()
	out := make(chan event.Message, 1000)
	for _, f := range c.cfg.Folders {
		if err := c.pollFolder(context.Background(), f, out); err != nil {
			t.Fatal(err)
		}
	}
	close(out)
	var got []string
	for m := range out {
		got = append(got, m.ID)
	}
	return got
}

func cursorConn(t *testing.T, base, state string) *Connector {
	t.Helper()
	c, err := New(Config{
		Token:       func(context.Context) (string, error) { return "tok", nil },
		Account:     owner,
		Folders:     []string{"INBOX"},
		BaseURL:     base,
		StatePath:   state,
		MinInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// pages splits ids (newest first) into pages of pageSize.
func pages(ids []string) [][]string {
	var p [][]string
	for len(ids) > 0 {
		n := min(pageSize, len(ids))
		p = append(p, ids[:n])
		ids = ids[n:]
	}
	return p
}

func TestCursorSurvivesRestartAndCatchesUp(t *testing.T) {
	retryBase = time.Millisecond
	f, srv := newFake(t)
	base := time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC)
	var ids []string // newest first
	add := func(n int) {
		for i := 0; i < n; i++ {
			k := len(f.messages) + 1
			id := fmt.Sprintf("m%d", k)
			f.messages[id] = fixture(id, fmt.Sprintf("<s%d@x>", k), "t", base.Add(time.Duration(k)*time.Minute), nil)
			ids = append([]string{id}, ids...)
		}
		f.folders["INBOX"] = pages(ids)
	}
	add(30)
	state := filepath.Join(t.TempDir(), "larkmail.json")

	first := cursorConn(t, srv.URL+"/base", state)
	if got := pollOnce(t, first); len(got) != 30 {
		t.Fatalf("first poll emitted %d, want 30", len(got))
	}
	if fi, err := os.Stat(state); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("cursor file: %v %v", fi, err)
	}

	// Restart: nothing new means nothing fetched.
	before := len(f.getCount)
	for k := range f.getCount {
		f.getCount[k] = 0
	}
	again := cursorConn(t, srv.URL+"/base", state)
	if got := pollOnce(t, again); len(got) != 0 {
		t.Fatalf("restart re-emitted %v", got)
	}
	for id, n := range f.getCount {
		if n != 0 {
			t.Fatalf("restart refetched %s", id)
		}
	}
	_ = before

	// An outage longer than the first-run reach (5 pages): 150 new mails, and
	// a rate limit on the way. The cursor pages back to the last id it read.
	add(150)
	f.failRate = 2
	later := cursorConn(t, srv.URL+"/base", state)
	got := pollOnce(t, later)
	if len(got) != 150 {
		t.Fatalf("catch-up emitted %d, want 150", len(got))
	}
	for id, n := range f.getCount {
		if n > 1 {
			t.Fatalf("%s fetched %d times", id, n)
		}
	}
}

func TestNoCursorFirstRunReachIsBounded(t *testing.T) {
	f, srv := newFake(t)
	base := time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC)
	var ids []string
	for k := 1; k <= 200; k++ {
		id := fmt.Sprintf("m%d", k)
		f.messages[id] = fixture(id, fmt.Sprintf("<s%d@x>", k), "t", base.Add(time.Duration(k)*time.Minute), nil)
		ids = append([]string{id}, ids...)
	}
	f.folders["INBOX"] = pages(ids)
	c := cursorConn(t, srv.URL+"/base", filepath.Join(t.TempDir(), "s.json"))
	if got := pollOnce(t, c); len(got) != maxLivePages*pageSize {
		t.Fatalf("first run emitted %d, want %d", len(got), maxLivePages*pageSize)
	}
}
