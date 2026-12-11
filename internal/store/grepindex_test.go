package store

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

func TestTrigramQuery(t *testing.T) {
	cases := []struct {
		pattern string
		want    string
		ok      bool
	}{
		{`invoice`, `"invoice"`, true},
		{`(?i)lease agreement`, `"lease agreement"`, true},
		{`foo\d+barbaz`, `("foo" AND "barbaz")`, true},
		{`(alpha|beta)gamma`, `(("alpha" OR "beta") AND "gamma")`, true},
		{`(alpha|be)gamma`, `"gamma"`, true},
		{`\d{6}`, ``, false},
		{`ab`, ``, false},
		{`(abc)?xy`, ``, false},
		{`(?:abc)+`, `"abc"`, true},
		{`发票号码`, `"发票号码"`, true},
		{`say "hi" now`, `"say ""hi"" now"`, true},
	}
	for _, c := range cases {
		got, ok := trigramQuery(c.pattern)
		if ok != c.ok || !strings.EqualFold(got, c.want) {
			t.Errorf("trigramQuery(%q) = %q %v, want %q %v", c.pattern, got, ok, c.want, c.ok)
		}
	}
}

func grepIDs(t *testing.T, s *Store, pattern string, limit int) []string {
	t.Helper()
	r, err := s.Grep(context.Background(), pattern, "", nil, time.Time{}, limit)
	if err != nil {
		t.Fatalf("grep %q: %v", pattern, err)
	}
	var ids []string
	for _, m := range r.Matches {
		ids = append(ids, m.ID)
	}
	return ids
}

func TestGrepIndexStaysInStepAndMatchesAScan(t *testing.T) {
	s := openMediaTextStore(t)
	ctx := context.Background()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	texts := []string{"The Invoice is attached", "reinvoiced last week", "nothing here", "发票号码 12345", "Lease Agreement signed", "lease agreement draft"}
	for i, txt := range texts {
		m := event.Message{ID: fmt.Sprintf("telegram:%d", i), Platform: "telegram", ChatID: "telegram:c", TS: t0.Add(time.Duration(i) * time.Hour), Kind: event.KindText, Text: txt}
		if _, err := s.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, ready := s.GrepIndexState(ctx); !ready {
		t.Fatal("a new store's index should be ready")
	}
	check := func(pattern string, want ...string) {
		t.Helper()
		got := fmt.Sprint(grepIDs(t, s, pattern, 50))
		if got != fmt.Sprint(want) {
			t.Errorf("grep %q = %v, want %v", pattern, got, want)
		}
	}
	check(`(?i)invoice`, "telegram:1", "telegram:0") // substring inside a word too, newest first
	check(`Invoice`, "telegram:0")                   // case-sensitive regex, verified after the index
	check(`发票`, "telegram:3")
	check(`\d{5}`, "telegram:3") // no literal: scanned
	check(`(?i)lease agreement`, "telegram:5", "telegram:4")
	check(`lease agreement`, "telegram:5")

	// An in-place edit (the repair paths) re-indexes the row.
	if _, err := s.db.Exec(`UPDATE messages SET text = 'statement attached' WHERE id = 'telegram:0'`); err != nil {
		t.Fatal(err)
	}
	check(`(?i)invoice`, "telegram:1")
	check(`statement`, "telegram:0")
	// A purge removes the entries.
	if _, err := s.PurgeChat(ctx, "telegram:c"); err != nil {
		t.Fatal(err)
	}
	check(`statement`)
}

func TestGrepIndexBuildsInTheBackground(t *testing.T) {
	s := openMediaTextStore(t)
	ctx := context.Background()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 250; i++ {
		txt := fmt.Sprintf("routine message %d", i)
		if i%50 == 7 {
			txt = fmt.Sprintf("parcel tracking number %d", i)
		}
		m := event.Message{ID: fmt.Sprintf("whatsapp:%d", i), Platform: "whatsapp", ChatID: "whatsapp:c", TS: t0.Add(time.Duration(i) * time.Minute), Kind: event.KindText, Text: txt}
		if _, err := s.Append(ctx, m, nil); err != nil {
			t.Fatal(err)
		}
	}
	// As if these rows predated the index.
	if _, err := s.db.Exec(`DELETE FROM messages_trgm`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`UPDATE meta SET value = (SELECT MAX(rowid) FROM messages) WHERE key = ?`, metaTrgmUpto); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`DELETE FROM meta WHERE key = ?`, metaTrgmReady); err != nil {
		t.Fatal(err)
	}
	scanned := fmt.Sprint(grepIDs(t, s, `parcel tracking`, 50)) // not ready: a scan
	if err := s.BuildGrepIndex(ctx, 40, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	cursor, upto, ready := s.GrepIndexState(ctx)
	if !ready || cursor != upto {
		t.Fatalf("state %d/%d ready=%v", cursor, upto, ready)
	}
	indexed := fmt.Sprint(grepIDs(t, s, `parcel tracking`, 50))
	if indexed != scanned || indexed != "[whatsapp:207 whatsapp:157 whatsapp:107 whatsapp:57 whatsapp:7]" {
		t.Fatalf("indexed %s, scanned %s", indexed, scanned)
	}
	// The limit keeps the newest.
	if got := fmt.Sprint(grepIDs(t, s, `parcel tracking`, 2)); got != "[whatsapp:207 whatsapp:157]" {
		t.Fatalf("limit: %s", got)
	}
}

func TestGrepMediaTextUsesItsIndex(t *testing.T) {
	s := openMediaTextStore(t)
	ctx := context.Background()
	rec := MediaText{ID: "x#0", Source: SourceAttachment, EventID: "x", ChatID: "c", Platform: "telegram", MsgTS: time.Now(), Status: TextDone, Text: "Boarding pass for gate twelve"}
	if err := s.SaveMediaText(ctx, rec); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{`(?i)boarding pass`, `gate\s+twelve`, `\btw`} {
		h, _, err := s.GrepMediaText(ctx, p, "", nil, time.Time{}, 10)
		if err != nil || len(h) != 1 {
			t.Fatalf("%q: %+v %v", p, h, err)
		}
	}
	rec.Text = "something else"
	s.SaveMediaText(ctx, rec)
	if h, _, _ := s.GrepMediaText(ctx, `boarding`, "", nil, time.Time{}, 10); len(h) != 0 {
		t.Fatalf("stale media index: %+v", h)
	}
	_ = regexp.MustCompile
}
