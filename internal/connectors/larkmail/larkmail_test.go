package larkmail

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

const owner = "owner@example.com"

func b64(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }

// gmailCanonKey replicates gmail.canonMsgID's trimming (that func is unexported).
func gmailCanonKey(rfc822ID, gmailID string) string {
	id := strings.Trim(strings.TrimSpace(rfc822ID), "<>")
	if id == "" {
		id = gmailID
	}
	return id
}

func TestCanonIDMatchesGmailKey(t *testing.T) {
	cases := []struct{ in, larkID, want string }{
		{"<abc@x>", "L1", "larkmail:abc@x"},
		{"abc@x", "L1", "larkmail:abc@x"},
		{"  <abc@x> \n", "L1", "larkmail:abc@x"},
		{"", "L1", "larkmail:L1"},
		{"<>", "L1", "larkmail:L1"},
	}
	for _, c := range cases {
		got := canonMsgID(c.in, c.larkID)
		if got != c.want {
			t.Errorf("canonMsgID(%q) = %q, want %q", c.in, got, c.want)
		}
		key := strings.TrimPrefix(got, event.PlatformLarkMail+":")
		gmailID := event.MakeID(event.PlatformGmail, gmailCanonKey(c.in, c.larkID))
		if event.PlatformGmail+":"+key != gmailID {
			t.Errorf("key %q != gmail key for %q (%q)", key, c.in, gmailID)
		}
	}
}

// fixture builds a synthetic Lark message object.
func fixture(id, smtp, thread string, ts time.Time, extra map[string]any) map[string]any {
	m := map[string]any{
		"message_id":      id,
		"smtp_message_id": smtp,
		"thread_id":       thread,
		"folder_id":       "INBOX",
		"subject":         "Lunch Friday?",
		"internal_date":   fmt.Sprint(ts.UnixMilli()),
		"head_from":       map[string]any{"mail_address": "Alice@Example.com", "name": "Alice Smith"},
		"to":              []any{map[string]any{"mail_address": owner, "name": ""}},
		"cc":              []any{map[string]any{"mail_address": "Carol@Example.org", "name": "Carol"}},
		"body_plain_text": b64("Are we still on for lunch?"),
		"body_html":       b64("<p>Are we still on for lunch?</p>"),
		"attachments":     []any{},
		"label_ids":       []any{"OTHER"},
		"message_state":   1,
	}
	for k, v := range extra {
		m[k] = v
	}
	return m
}

func rawOf(t *testing.T, m map[string]any) []byte {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestMapMessage(t *testing.T) {
	ts := time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC)
	m := fixture("lark-1", "msg-abc-123@example.com", "thr-9", ts, map[string]any{
		"in_reply_to": "<parent-xyz-789@example.com>",
		"references":  "<root@example.com> <parent-xyz-789@example.com>",
		"attachments": []any{
			map[string]any{"id": "a1", "filename": "menu.pdf", "attachment_type": 1},
			map[string]any{"id": "a2", "filename": "logo.png", "is_inline": true, "cid": "c1"},
		},
	})
	got, ok := mapMessage(rawOf(t, m), "Owner@Example.com", event.SourceLive, ts.Add(time.Second))
	if !ok {
		t.Fatal("ok=false")
	}
	eq := func(name, g, w string) {
		t.Helper()
		if g != w {
			t.Errorf("%s = %q, want %q", name, g, w)
		}
	}
	eq("ID", got.ID, "larkmail:msg-abc-123@example.com")
	eq("Platform", got.Platform, "larkmail")
	eq("AccountID", got.AccountID, "larkmail:owner@example.com")
	eq("ChatID", got.ChatID, "larkmail:owner@example.com:thr-9")
	eq("ChatType", got.ChatType, event.ChatEmail)
	eq("Kind", got.Kind, event.KindText)
	eq("Text", got.Text, "Lunch Friday?\n\nAre we still on for lunch?")
	eq("Sender.Email", got.Sender.Email, "alice@example.com")
	eq("Sender.PlatformUserID", got.Sender.PlatformUserID, "alice@example.com")
	eq("Sender.DisplayName", got.Sender.DisplayName, "Alice Smith")
	eq("ReplyTo", got.ReplyTo, "larkmail:parent-xyz-789@example.com")
	eq("ThreadID", got.ThreadID, "thr-9")
	eq("Source", got.Source, event.SourceLive)
	if got.Sender.IsSelf {
		t.Error("IsSelf should be false")
	}
	if !got.TS.Equal(ts) {
		t.Errorf("TS = %v, want %v", got.TS, ts)
	}
	if strings.Join(got.Mentions, ",") != "owner@example.com,carol@example.org" {
		t.Errorf("Mentions = %v", got.Mentions)
	}
	if len(got.Attachments) != 2 || got.Attachments[0].Type != "document" || got.Attachments[0].MIME != "application/pdf" ||
		got.Attachments[0].Name != "menu.pdf" || got.Attachments[0].Ref != `{"msg":"lark-1","att":"a1"}` ||
		got.Attachments[1].Type != "image" || got.Attachments[1].MIME != "image/png" {
		t.Errorf("Attachments = %+v", got.Attachments)
	}
	if strings.Contains(string(got.Raw), "body_html") || strings.Contains(string(got.Raw), "body_plain_text") {
		t.Error("Raw still contains bodies")
	}
	var raw map[string]any
	if err := json.Unmarshal(got.Raw, &raw); err != nil || raw["message_id"] != "lark-1" {
		t.Errorf("Raw not preserved: %v %v", err, raw)
	}
}

func TestMapMessageFallbacks(t *testing.T) {
	ts := time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC)
	// No smtp id, no plain body (HTML only), self sender, references-only parent.
	m := fixture("lark-2", "", "thr-1", ts, map[string]any{
		"body_plain_text": "",
		"body_html":       b64("<html><head><style>p{}</style></head><body><p>Hi&nbsp;there</p><div>  a   b </div></body></html>"),
		"head_from":       map[string]any{"mail_address": owner, "name": "Me"},
		"references":      "<r1@x> <r2@x>",
	})
	got, ok := mapMessage(rawOf(t, m), owner, event.SourceBackfill, ts)
	if !ok {
		t.Fatal("ok=false")
	}
	if got.ID != "larkmail:lark-2" {
		t.Errorf("ID = %q", got.ID)
	}
	if !got.Sender.IsSelf {
		t.Error("IsSelf should be true")
	}
	if got.ReplyTo != "larkmail:r2@x" {
		t.Errorf("ReplyTo = %q (last reference expected)", got.ReplyTo)
	}
	if got.Text != "Lunch Friday?\n\nHi there\na b" {
		t.Errorf("Text = %q", got.Text)
	}
	if got.Source != event.SourceBackfill {
		t.Errorf("Source = %q", got.Source)
	}
}

func TestDecodeBodyPaddedAndUnpadded(t *testing.T) {
	for _, s := range []string{"héllo wörld ✓", "a", "ab", "abc"} {
		for _, enc := range []string{base64.URLEncoding.EncodeToString([]byte(s)), base64.RawURLEncoding.EncodeToString([]byte(s))} {
			if got := decodeBody(enc); got != s {
				t.Errorf("decodeBody(%q) = %q, want %q", enc, got, s)
			}
		}
	}
}

func TestChatIDRoundTrip(t *testing.T) {
	id := canonChatID("owner@example.com", "thr-9")
	if id != "larkmail:owner@example.com:thr-9" {
		t.Fatal(id)
	}
	if a, th := parseChatID(id); a != "owner@example.com" || th != "thr-9" {
		t.Errorf("parse = %q %q", a, th)
	}
}

// fakeAPI serves folder lists and message GETs from fixtures.
type fakeAPI struct {
	mu       sync.Mutex
	folders  map[string][][]string // folder -> pages of ids (newest first)
	messages map[string]map[string]any
	fail429  int // remaining 429 responses
	failRate int // remaining Lark rate-limit (code 99991400) responses
	lastAuth string
	getCount map[string]int
}

func (f *fakeAPI) handler(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastAuth = r.Header.Get("Authorization")
	if f.fail429 > 0 {
		f.fail429--
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	p := strings.TrimPrefix(r.URL.Path, "/base")
	w.Header().Set("Content-Type", "application/json")
	if f.failRate > 0 {
		f.failRate--
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]any{"code": 99991400, "msg": "request trigger frequency limit"})
		return
	}
	if p == "/messages" {
		pages := f.folders[r.URL.Query().Get("folder_id")]
		idx := 0
		if tok := r.URL.Query().Get("page_token"); tok != "" {
			fmt.Sscanf(tok, "p%d", &idx)
		}
		var items []string
		if idx < len(pages) {
			items = pages[idx]
		}
		d := map[string]any{"items": items, "has_more": idx+1 < len(pages)}
		if idx+1 < len(pages) {
			d["page_token"] = fmt.Sprintf("p%d", idx+1)
		}
		json.NewEncoder(w).Encode(map[string]any{"code": 0, "msg": "success", "data": d})
		return
	}
	id := strings.TrimPrefix(p, "/messages/")
	f.getCount[id]++
	m, ok := f.messages[id]
	if !ok {
		json.NewEncoder(w).Encode(map[string]any{"code": 1234, "msg": "not found"})
		return
	}
	json.NewEncoder(w).Encode(map[string]any{"code": 0, "msg": "success", "data": map[string]any{"message": m}})
}

func newFake(t *testing.T) (*fakeAPI, *httptest.Server) {
	f := &fakeAPI{folders: map[string][][]string{}, messages: map[string]map[string]any{}, getCount: map[string]int{}}
	srv := httptest.NewServer(http.HandlerFunc(f.handler))
	t.Cleanup(srv.Close)
	return f, srv
}

func newConn(t *testing.T, base string, folders []string) *Connector {
	c, err := New(Config{
		Token:        func(context.Context) (string, error) { return "tok", nil },
		Account:      owner,
		Folders:      folders,
		PollInterval: 20 * time.Millisecond,
		BaseURL:      base,
		MinInterval:  -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestConnectPollsDedupesAndFollowsPages(t *testing.T) {
	retryBase = time.Millisecond
	f, srv := newFake(t)
	base := time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC)
	for i := 1; i <= 4; i++ {
		id := fmt.Sprintf("m%d", i)
		f.messages[id] = fixture(id, fmt.Sprintf("<s%d@x>", i), "t", base.Add(time.Duration(i)*time.Minute), nil)
	}
	// two pages, all unseen at first -> both pages must be followed
	f.folders["INBOX"] = [][]string{{"m4", "m3"}, {"m2", "m1"}}
	f.fail429 = 1 // first request gets a 429 and must be retried

	c := newConn(t, srv.URL+"/base", []string{"INBOX"})
	out := make(chan event.Message, 16)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Connect(ctx, out) }()

	var got []string
	deadline := time.After(3 * time.Second)
	for len(got) < 4 {
		select {
		case m := <-out:
			if m.Source != event.SourceLive {
				t.Errorf("source = %q", m.Source)
			}
			got = append(got, m.ID)
		case <-deadline:
			t.Fatalf("timeout, got %v", got)
		}
	}
	// page 1 is emitted oldest-first within the page, then page 2.
	if strings.Join(got, ",") != "larkmail:s3@x,larkmail:s4@x,larkmail:s1@x,larkmail:s2@x" {
		t.Errorf("got %v", got)
	}
	// Let several more polls run; then add a new message and expect only it.
	time.Sleep(100 * time.Millisecond)
	f.mu.Lock()
	f.messages["m5"] = fixture("m5", "<s5@x>", "t", base.Add(time.Hour), nil)
	f.folders["INBOX"] = [][]string{{"m5", "m4", "m3"}, {"m2", "m1"}}
	f.mu.Unlock()
	select {
	case m := <-out:
		if m.ID != "larkmail:s5@x" {
			t.Errorf("new msg id = %q", m.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("new message not emitted")
	}
	cancel()
	if err := <-done; err != context.Canceled {
		t.Errorf("Connect returned %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for id, n := range f.getCount {
		if n != 1 {
			t.Errorf("message %s fetched %d times, want 1", id, n)
		}
	}
	if f.lastAuth != "Bearer tok" {
		t.Errorf("auth header = %q", f.lastAuth)
	}
	select {
	case m := <-out:
		t.Errorf("unexpected extra event %s", m.ID)
	default:
	}
}

func TestBackfillBoundsBySinceAndChat(t *testing.T) {
	f, srv := newFake(t)
	base := time.Date(2026, 6, 9, 8, 0, 0, 0, time.UTC)
	f.messages["n3"] = fixture("n3", "<n3@x>", "thrA", base.Add(3*time.Hour), nil)
	f.messages["n2"] = fixture("n2", "<n2@x>", "thrB", base.Add(2*time.Hour), nil)
	f.messages["n1"] = fixture("n1", "<n1@x>", "thrA", base.Add(1*time.Hour), nil)
	f.messages["n0"] = fixture("n0", "<n0@x>", "thrA", base.Add(-5*time.Hour), nil)
	f.folders["INBOX"] = [][]string{{"n3", "n2"}, {"n1", "n0"}}
	c := newConn(t, srv.URL+"/base", []string{"INBOX"})

	run := func(chat string) []string {
		out := make(chan event.Message, 16)
		if err := c.Backfill(context.Background(), chat, base, out); err != nil {
			t.Fatal(err)
		}
		close(out)
		var ids []string
		for m := range out {
			if m.Source != event.SourceBackfill {
				t.Errorf("source %q", m.Source)
			}
			ids = append(ids, m.ID)
		}
		return ids
	}
	if got := run(""); strings.Join(got, ",") != "larkmail:n3@x,larkmail:n2@x,larkmail:n1@x" {
		t.Errorf("all = %v", got)
	}
	if got := run("larkmail:owner@example.com:thrA"); strings.Join(got, ",") != "larkmail:n3@x,larkmail:n1@x" {
		t.Errorf("chat = %v", got)
	}
	if err := c.Backfill(context.Background(), "larkmail:someone@else.example.com:thrA", base, make(chan event.Message, 1)); err == nil {
		t.Error("expected error for foreign account")
	}
}

func TestStatusAndErrors(t *testing.T) {
	f, srv := newFake(t)
	f.folders["INBOX"] = [][]string{{}}
	c := newConn(t, srv.URL+"/base", nil)
	st, err := c.Status(context.Background())
	if err != nil || !st.Connected {
		t.Fatalf("status = %+v err=%v", st, err)
	}

	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"code": 99991679, "msg": "missing scope mail:readonly"})
	}))
	defer bad.Close()
	c2 := newConn(t, bad.URL, nil)
	st, _ = c2.Login(context.Background())
	if st.Connected || !st.NeedsAuth || !strings.Contains(st.Detail, "missing scope") {
		t.Errorf("status = %+v", st)
	}

	c3, _ := New(Config{Token: func(context.Context) (string, error) { return "", fmt.Errorf("no session") }, Account: owner})
	if st, _ := c3.Status(context.Background()); st.Connected || !st.NeedsAuth {
		t.Errorf("token failure status = %+v", st)
	}
}

func TestSendReactUnsupportedAndNewValidation(t *testing.T) {
	c, _ := New(Config{Token: func(context.Context) (string, error) { return "", nil }, Account: owner})
	if _, err := c.Send(context.Background(), connectors.SendRequest{Text: "x"}); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Errorf("send err = %v", err)
	}
	if err := c.React(context.Background(), "", "", ""); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Errorf("react err = %v", err)
	}
	if c.Name() != "larkmail" {
		t.Error("name")
	}
	if _, err := New(Config{Account: owner}); err == nil {
		t.Error("expected error without Token")
	}
	if _, err := New(Config{Token: func(context.Context) (string, error) { return "", nil }}); err == nil {
		t.Error("expected error without Account")
	}
	if got := strings.Join(c.cfg.Folders, ","); got != "INBOX,SENT" {
		t.Errorf("default folders = %q", got)
	}
}

func TestSeenSetBounded(t *testing.T) {
	s := newSeenSet(3)
	for _, id := range []string{"a", "b", "c", "d"} {
		s.add(id)
	}
	if s.has("a") || !s.has("b") || !s.has("d") || len(s.m) != 3 {
		t.Errorf("seen set wrong: %v", s.m)
	}
}
