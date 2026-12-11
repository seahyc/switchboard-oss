package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

func feedMsg(id, account, chat string) event.Message {
	m := event.Message{Platform: event.PlatformTelegram, AccountID: account, ChatID: chat, ChatType: event.ChatDM,
		TS: time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC), Kind: event.KindText, Text: "hi " + id, Source: event.SourceLive,
		Raw: json.RawMessage(`{"secret":"raw"}`)}
	m.SetID(id)
	return m
}

type feedServer struct {
	t   *testing.T
	st  *store.Store
	hub *Hub
	be  *fakeBackend
	url string
}

func newFeedServer(t *testing.T, policy Policy) *feedServer {
	t.Helper()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	hub := NewHub()
	be := &fakeBackend{st: st}
	h := NewServer(be, hub).Handler()
	if policy.AdminToken != "" {
		h = SecureHandler(h, policy)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &feedServer{t: t, st: st, hub: hub, be: be, url: srv.URL}
}

func (f *feedServer) do(method, path, token, body string) (int, string) {
	f.t.Helper()
	req, _ := http.NewRequest(method, f.url+path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Host = "127.0.0.1"
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func (f *feedServer) page(path, token string) store.FeedPage {
	f.t.Helper()
	code, body := f.do(http.MethodGet, path, token, "")
	if code != 200 {
		f.t.Fatalf("GET %s = %d %s", path, code, body)
	}
	var p store.FeedPage
	if err := json.Unmarshal([]byte(body), &p); err != nil {
		f.t.Fatal(err)
	}
	return p
}

func TestFeedCursorAckAndResume(t *testing.T) {
	f := newFeedServer(t, Policy{AdminToken: "admin", ReadToken: "reader"})
	ctx := context.Background()
	f.st.Append(ctx, feedMsg("a", "telegram:1", "telegram:c1"), nil)

	// A new named cursor starts at the head: nothing old is replayed unasked.
	p := f.page("/feed?cursor=bot", "reader")
	if len(p.Entries) != 0 || p.Next != 1 {
		t.Fatalf("latest start = %+v", p)
	}
	// start=earliest replays from the beginning.
	p = f.page("/feed?cursor=bot&start=earliest", "reader")
	if len(p.Entries) != 1 || p.Entries[0].ID != "telegram:a" {
		t.Fatalf("earliest = %+v", p)
	}
	if _, body := f.do(http.MethodGet, "/feed?after=0", "reader", ""); strings.Contains(body, "secret") {
		t.Fatalf("raw payload leaked: %s", body)
	}
	// The read credential may store its own cursor (and nothing else).
	if code, body := f.do(http.MethodPost, "/feed/ack", "reader", `{"cursor":"bot","seq":1}`); code != 200 {
		t.Fatalf("ack = %d %s", code, body)
	}
	if code, _ := f.do(http.MethodPost, "/feed/ack", "reader", `{"cursor":"bot","seq":99}`); code != 400 {
		t.Fatalf("ack past head = %d", code)
	}
	// A late acknowledgement of an earlier seq is ignored and says so; replay moves back on purpose.
	if code, body := f.do(http.MethodPost, "/feed/ack", "reader", `{"cursor":"bot","seq":0}`); code != 200 || !strings.Contains(body, `"stale":true`) || !strings.Contains(body, `"seq":1`) {
		t.Fatalf("stale ack = %d %s", code, body)
	}
	if code, body := f.do(http.MethodPost, "/feed/ack", "reader", `{"cursor":"bot","seq":0,"replay":true}`); code != 200 || !strings.Contains(body, `"seq":0`) || strings.Contains(body, "stale") {
		t.Fatalf("replay ack = %d %s", code, body)
	}
	if code, _ := f.do(http.MethodPost, "/feed/ack", "reader", `{"cursor":"bot","seq":1}`); code != 200 {
		t.Fatalf("ack after replay = %d", code)
	}
	f.st.Append(ctx, feedMsg("b", "telegram:1", "telegram:c1"), nil)
	p = f.page("/feed?cursor=bot", "reader")
	if len(p.Entries) != 1 || p.Entries[0].ID != "telegram:b" {
		t.Fatalf("resume = %+v", p)
	}
	// Cursors are per credential: the administrator's "bot" is a different cursor.
	p = f.page("/feed?cursor=bot&start=earliest", "admin")
	if len(p.Entries) != 2 {
		t.Fatalf("admin cursor = %+v", p)
	}
	code, body := f.do(http.MethodGet, "/feed/cursors", "admin", "")
	if code != 200 || !strings.Contains(body, `"subscriber":"read"`) {
		t.Fatalf("cursors = %d %s", code, body)
	}
	code, body = f.do(http.MethodGet, "/accounts", "reader", "")
	if code != 200 || !strings.Contains(body, `"account_id":"telegram:1"`) {
		t.Fatalf("accounts = %d %s", code, body)
	}
	if code, _ := f.do(http.MethodGet, "/feed", "reader", ""); code != 400 {
		t.Fatalf("no position = %d", code)
	}
}

func TestFeedLongPollWakesOnWrite(t *testing.T) {
	f := newFeedServer(t, Policy{})
	done := make(chan store.FeedPage, 1)
	go func() { done <- f.page("/feed?after=0&wait=10", "") }()
	time.Sleep(200 * time.Millisecond)
	f.st.Append(context.Background(), feedMsg("late", "telegram:1", "telegram:c1"), nil)
	select {
	case p := <-done:
		if len(p.Entries) != 1 || p.Entries[0].ID != "telegram:late" {
			t.Fatalf("long poll = %+v", p)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("long poll did not wake")
	}
}

func TestParseSince(t *testing.T) {
	now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	for in, want := range map[string]time.Time{
		"7d":                   now.Add(-7 * 24 * time.Hour),
		"36h":                  now.Add(-36 * time.Hour),
		"2026-12-01T00:00:00Z": time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
	} {
		got, err := ParseSince(in, now)
		if err != nil || !got.Equal(want) {
			t.Fatalf("ParseSince(%q) = %v, %v", in, got, err)
		}
	}
	for _, bad := range []string{"", "yesterday", "-3h", "7x"} {
		if _, err := ParseSince(bad, now); err == nil {
			t.Fatalf("ParseSince(%q) should fail", bad)
		}
	}
	for _, bad := range []string{"1/1", "a/2", "0/0", "-1/2", "2"} {
		if _, _, err := parsePartition(bad); err == nil {
			t.Fatalf("parsePartition(%q) should fail", bad)
		}
	}
}
