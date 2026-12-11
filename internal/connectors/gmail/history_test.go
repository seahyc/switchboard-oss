package gmail

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	gmailapi "google.golang.org/api/gmail/v1"
	"google.golang.org/api/option"
)

// fakeMailbox serves messages.list (after:/before: in q) and messages.get.
type fakeMailbox struct {
	mu    sync.Mutex
	dates map[string]int64 // gmail id -> unix seconds
	gets  map[string]int
}

var qTerm = regexp.MustCompile(`(after|before):(\d+)`)

func (f *fakeMailbox) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	p := strings.TrimPrefix(r.URL.Path, "/gmail/v1/users/me/messages")
	if p == "" {
		after, before := int64(0), int64(1<<62)
		for _, m := range qTerm.FindAllStringSubmatch(r.URL.Query().Get("q"), -1) {
			n, _ := strconv.ParseInt(m[2], 10, 64)
			if m[1] == "after" {
				after = n
			} else {
				before = n
			}
		}
		var ids []string
		for id, d := range f.dates {
			if d > after && d < before {
				ids = append(ids, id)
			}
		}
		sort.Slice(ids, func(i, j int) bool { return f.dates[ids[i]] > f.dates[ids[j]] })
		if max, _ := strconv.Atoi(r.URL.Query().Get("maxResults")); max > 0 && len(ids) > max {
			ids = ids[:max]
		}
		var msgs []map[string]string
		for _, id := range ids {
			msgs = append(msgs, map[string]string{"id": id})
		}
		json.NewEncoder(w).Encode(map[string]any{"messages": msgs})
		return
	}
	id := strings.TrimPrefix(p, "/")
	f.gets[id]++
	json.NewEncoder(w).Encode(&gmailapi.Message{Id: id, ThreadId: "t" + id, InternalDate: f.dates[id] * 1000,
		Payload: &gmailapi.MessagePart{Headers: []*gmailapi.MessagePartHeader{
			{Name: "From", Value: "ann@example.com"}, {Name: "Subject", Value: "s"}, {Name: "Message-ID", Value: "<" + id + "@x>"}}}})
}

func TestWalkHistoryRecentFirstThenPastResumes(t *testing.T) {
	historyRestBetween = time.Millisecond
	now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	f := &fakeMailbox{dates: map[string]int64{}, gets: map[string]int{}}
	for d := 1; d <= 120; d += 1 { // one mail a day for 120 days
		f.dates[fmt.Sprintf("m%03d", d)] = now.Add(-time.Duration(d)*24*time.Hour + time.Hour).Unix()
	}
	srv := httptest.NewServer(f)
	defer srv.Close()
	svc, err := gmailapi.NewService(context.Background(), option.WithEndpoint(srv.URL+"/"), option.WithHTTPClient(srv.Client()), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	statePath := filepath.Join(t.TempDir(), "state.json")
	conn := func() *Connector {
		st, err := newStateStore(statePath)
		if err != nil {
			t.Fatal(err)
		}
		return &Connector{cfg: Config{HistoryMax: 90 * 24 * time.Hour, HistoryPace: time.Microsecond}, log: slog.Default(), state: st,
			now: func() time.Time { return now }, accounts: map[string]*account{"me@example.com": {addr: "me@example.com", svc: svc}}}
	}
	out := make(chan event.Message, 500)
	c := conn()
	c.walkHistory(context.Background(), c.accounts["me@example.com"], out)
	close(out)
	var got []event.Message
	for m := range out {
		got = append(got, m)
	}
	if len(got) != 90 {
		t.Fatalf("read %d past mails, want the 90 within the limit", len(got))
	}
	for i, m := range got {
		if m.Source != event.SourceBackfill {
			t.Fatalf("source %s", m.Source)
		}
		if i == 29 && now.Sub(m.TS) > 30*24*time.Hour {
			t.Fatalf("the first 30 are the last 30 days, got %v", m.TS)
		}
		if i > 0 && m.TS.After(got[i-1].TS) {
			t.Fatalf("not newest first at %d", i)
		}
	}
	if p := c.state.past("me@example.com"); !p.Done {
		t.Fatalf("state %+v", p)
	}
	// A restart after the walk is done reads nothing.
	out2 := make(chan event.Message, 10)
	conn().walkHistory(context.Background(), c.accounts["me@example.com"], out2)
	if len(out2) != 0 {
		t.Fatalf("restart reread %d", len(out2))
	}
	for id, n := range f.gets {
		if n > 1 {
			t.Fatalf("%s fetched %d times", id, n)
		}
	}
}
