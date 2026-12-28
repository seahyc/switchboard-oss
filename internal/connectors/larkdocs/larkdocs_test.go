package larkdocs

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
	"github.com/seahyc/switchboard-oss/internal/watch"
)

const (
	base  = "BasTokenExample0000000000a"
	table = "tblExample000001"
	rec   = "recExample000001"
)

type call struct {
	method, path string
	query        map[string]string
	asUser       bool
}

type fakeLark struct {
	mu       sync.Mutex
	calls    []call
	appRefus bool // the app may not subscribe (it cannot manage the file)
}

func (f *fakeLark) Call(_ context.Context, method, path string, query map[string]string, _ any, asUser bool) (json.RawMessage, error) {
	f.mu.Lock()
	f.calls = append(f.calls, call{method, path, query, asUser})
	f.mu.Unlock()
	switch {
	case strings.HasSuffix(path, "/subscribe"):
		if f.appRefus && !asUser {
			return nil, &Refused{Code: codeSubscribeForbidden, Msg: "forbidden"}
		}
		return json.RawMessage(`{}`), nil
	case path == "/open-apis/drive/v1/metas/batch_query":
		return json.RawMessage(`{"metas":[{"title":"Work tracker","url":"https://example.larksuite.com/base/` + base + `"}]}`), nil
	case strings.HasSuffix(path, "/fields"):
		return json.RawMessage(`{"items":[
			{"field_id":"fldTitle","field_name":"Title","type":1},
			{"field_id":"fldStatus","field_name":"Status","type":3,"property":{"options":[{"id":"optA","name":"In progress"},{"id":"optB","name":"Verification"}]}},
			{"field_id":"fldWhy","field_name":"Why","type":1}]}`), nil
	case strings.HasSuffix(path, "/tables"):
		return json.RawMessage(`{"items":[{"table_id":"` + table + `","name":"Work items"}]}`), nil
	case strings.Contains(path, "/records/"):
		return json.RawMessage(`{"record":{"fields":{"Title":"Staging database runs on its own","Status":"Verification","Why":[{"type":"text","text":"staging read production"}],"Last verified":1797240000000}}}`), nil
	case strings.HasSuffix(path, "/comments/batch_query"):
		return json.RawMessage(`{"items":[{"comment_id":"c1","quote":"record","reply_list":{"replies":[{"reply_id":"r1","content":{"elements":[{"type":"person","person":{"user_id":"ou_bot"}},{"type":"text_run","text_run":{"text":" please verify this"}}]},"extra":{"notify_extra":{"record":"recItem1","table":"` + table + `","view":"vewX"}}}]}}]}`), nil
	case path == "/open-apis/wiki/v2/spaces/get_node":
		return json.RawMessage(`{"node":{"obj_token":"` + base + `","obj_type":"bitable"}}`), nil
	}
	return json.RawMessage(`{}`), nil
}

func (f *fakeLark) count(suffix string, asUser bool) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if strings.HasSuffix(c.path, suffix) && c.asUser == asUser {
			n++
		}
	}
	return n
}

func newConn(t *testing.T, api Caller) *Connector {
	t.Helper()
	// Contacts know people, not the app's bot: its name comes from BotName (bot/v3/info), as in the daemon.
	names := map[string]string{"ou_ann": "Ann Lee"}
	c, err := New(Config{API: api, AppID: "cli_app", StatePath: filepath.Join(t.TempDir(), "s.json"),
		BotOpenID: func(context.Context) string { return "ou_bot" },
		BotName:   func(context.Context) string { return "Team Assistant" },
		Name:      func(_ context.Context, id string) string { return names[id] },
		Now:       func() time.Time { return time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC) }})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func drain(t *testing.T, c *Connector) []event.Message {
	t.Helper()
	out := make(chan event.Message, 100)
	done := make(chan []event.Message)
	go func() {
		var got []event.Message
		for m := range out {
			if m.Stored != nil {
				m.Stored(nil)
			}
			got = append(got, m)
		}
		done <- got
	}()
	if err := c.Tick(context.Background(), out); err != nil {
		t.Fatal(err)
	}
	close(out)
	return <-done
}

func TestLinks(t *testing.T) {
	got, host := Links(`<p>https://example.larksuite.com/base/` + base + `?from=auth_notice&hash=x</p> and https://example.larksuite.com/docx/AbCdEfGhIjKlMnOpQrStUv and again https://example.larksuite.com/base/` + base)
	if host != "example.larksuite.com" || len(got) != 2 || got[0] != [2]string{"bitable", base} || got[1][0] != "docx" {
		t.Fatalf("links: %v %s", got, host)
	}
}

func TestShareNoticeFollowsAsApp(t *testing.T) {
	api := &fakeLark{}
	c := newConn(t, api)
	if n := c.FollowLinks("https://example.larksuite.com/base/"+base+"?from=auth_notice", "ou_ann"); n != 1 {
		t.Fatalf("follow requests = %d", n)
	}
	msgs := drain(t, c)
	if len(msgs) != 1 || !strings.Contains(msgs[0].Text, `Now following Base "Work tracker"`) || !strings.Contains(msgs[0].Text, "shared by Ann Lee") {
		t.Fatalf("follow event: %+v", msgs)
	}
	f := c.Follows()[base]
	if f.Status != "on" || f.Via != "app" || api.count("/subscribe", true) != 0 {
		t.Fatalf("follow state: %+v", f)
	}
	// Already followed: a second share notice changes nothing.
	if n := c.FollowLinks("https://example.larksuite.com/base/"+base, "ou_ann"); n != 0 {
		t.Fatalf("refollow = %d", n)
	}
}

func TestFollowFallsBackToUserThenSaysWhenRefused(t *testing.T) {
	api := &fakeLark{appRefus: true}
	c := newConn(t, api)
	c.FollowLinks("https://example.larksuite.com/base/"+base, "ou_ann")
	drain(t, c)
	if f := c.Follows()[base]; f.Status != "on" || f.Via != "user" {
		t.Fatalf("user fallback: %+v", f)
	}
}

func recordEvent(eventID string) []byte { return recordEventValues(eventID, `"optA"`, `"optB"`) }

func recordEventValues(eventID, before, after string) []byte {
	ev := map[string]any{
		"schema": "2.0",
		"header": map[string]any{"event_id": eventID, "event_type": EventRecordChanged, "create_time": "1797241000000"},
		"event": map[string]any{
			"file_token": base, "file_type": "bitable", "table_id": table,
			"operator_id": map[string]any{"open_id": "ou_ann"},
			"action_list": []any{map[string]any{
				"record_id": rec, "action": "record_edited",
				"before_value": []any{map[string]any{"field_id": "fldStatus", "field_value": before}},
				"after_value":  []any{map[string]any{"field_id": "fldStatus", "field_value": after}},
			}},
		},
	}
	b, _ := json.Marshal(ev)
	return b
}

func TestRecordChangedNamesFieldsAndOptions(t *testing.T) {
	c := newConn(t, &fakeLark{})
	c.Event(EventRecordChanged, recordEvent("ev1"))
	msgs := drain(t, c)
	if len(msgs) != 1 {
		t.Fatalf("messages: %d", len(msgs))
	}
	m := msgs[0]
	if m.ID != "larkdocs:ev1:"+rec || m.ChatID != "larkdocs:"+base || m.ChatType != event.ChatDoc || m.Platform != event.PlatformLarkDocs {
		t.Fatalf("ids: %+v", m)
	}
	if !strings.Contains(m.Text, `Ann Lee edited "Staging database runs on its own" in Base "Work tracker" (table "Work items")`) ||
		!strings.Contains(m.Text, "Status: In progress → Verification") || !strings.Contains(m.Text, "record="+rec) {
		t.Fatalf("text: %s", m.Text)
	}
	if m.Sender.IsSelf || m.Sender.DisplayName != "Ann Lee" {
		t.Fatalf("sender: %+v", m.Sender)
	}
	// The watcher's view: kind record_changed, the current fields and the change.
	v := watch.ViewOf(store.FeedEntry{Event: m, AccountID: m.AccountID, ChatID: m.ChatID}, time.Now())
	if v["source"] != "larkdocs" || v["kind"] != "record_changed" || v["subject"] != "Work tracker" {
		t.Fatalf("view: %v", v)
	}
	raw := v["raw"].(map[string]any)
	b, _ := json.Marshal(raw)
	for _, want := range []string{`"Status":"Verification"`, `"Why":"staging read production"`, `"to":"Verification"`, `"Last verified":"2026-12-14T09:20:00Z"`} {
		if !strings.Contains(string(b), want) {
			t.Fatalf("raw lacks %s: %s", want, b)
		}
	}
}

// Live Lark events carry a single select as the bare option id, not JSON (14 Dec 2026: "Status: optlWZZuq1 →
// optduIcXk8" reached the archive, so a watcher on .to == "Verification" never fired).
func TestRecordChangedNamesBareOptionIDs(t *testing.T) {
	c := newConn(t, &fakeLark{})
	c.Event(EventRecordChanged, recordEventValues("ev9", "optA", "optB"))
	msgs := drain(t, c)
	if len(msgs) != 1 || !strings.Contains(msgs[0].Text, "Status: In progress → Verification") {
		t.Fatalf("messages: %+v", msgs)
	}
	var raw Raw
	_ = json.Unmarshal(msgs[0].Raw, &raw)
	if len(raw.Changes) != 1 || raw.Changes[0].From != "In progress" || raw.Changes[0].To != "Verification" {
		t.Fatalf("changes: %+v", raw.Changes)
	}
	if got := fieldValue("optA,optB", fieldInfo{options: map[string]string{"optA": "A", "optB": "B"}}); got != "A, B" {
		t.Fatalf("multi select: %q", got)
	}
	if got := fieldValue("plain words", fieldInfo{options: map[string]string{"optA": "A"}}); got != "plain words" {
		t.Fatalf("plain text: %q", got)
	}
}

func TestBotsOwnEditIsSelf(t *testing.T) {
	c := newConn(t, &fakeLark{})
	body := strings.Replace(string(recordEvent("ev2")), "ou_ann", "ou_bot", 1)
	c.Event(EventRecordChanged, []byte(body))
	msgs := drain(t, c)
	if len(msgs) != 1 || !msgs[0].Sender.IsSelf {
		t.Fatalf("own edit: %+v", msgs)
	}
}

func TestCommentMentionFollowsTheFile(t *testing.T) {
	api := &fakeLark{}
	c := newConn(t, api)
	body, _ := json.Marshal(map[string]any{
		"header": map[string]any{"event_id": "ev3", "event_type": EventCommentNotice},
		"event": map[string]any{"comment_id": "c1", "reply_id": "r1", "is_mentioned": true,
			"notice_meta": map[string]any{"file_token": base, "file_type": "bitable", "from_user_id": map[string]any{"open_id": "ou_ann"}, "notice_type": "add_comment"}},
	})
	c.Event(EventCommentNotice, body)
	msgs := drain(t, c)
	if len(msgs) != 1 || msgs[0].Kind != event.KindText || !strings.Contains(msgs[0].Text, "@Team Assistant please verify this") ||
		strings.Contains(msgs[0].Text, "ou_bot") {
		t.Fatalf("comment: %+v", msgs)
	}
	if msgs[0].ID != ReplyMessageID(base, "r1") || msgs[0].ReplyTo != CommentRoot(base, "c1") || msgs[0].ThreadID != "c1" {
		t.Fatalf("comment ids: %s %s %s", msgs[0].ID, msgs[0].ReplyTo, msgs[0].ThreadID)
	}
	var raw Raw
	_ = json.Unmarshal(msgs[0].Raw, &raw)
	if raw.RecordID != "recItem1" || raw.TableID != table || !strings.Contains(raw.URL, "record=recItem1") {
		t.Fatalf("comment anchor: %+v", raw)
	}
	msgs = drain(t, c) // the follow it asked for
	if len(msgs) != 1 || c.Follows()[base].Status != "on" {
		t.Fatalf("comment follow: %+v %+v", msgs, c.Follows())
	}
}

func TestWikiLinkResolvesToItsBase(t *testing.T) {
	c := newConn(t, &fakeLark{})
	c.FollowLinks("https://example.larksuite.com/wiki/WikiTokenAbcdefghijklmn", "ou_ann")
	drain(t, c)
	if f := c.Follows()[base]; f.Status != "on" || f.Type != "bitable" {
		t.Fatalf("wiki follow: %+v", c.Follows())
	}
}

func TestStateSurvivesRestart(t *testing.T) {
	api := &fakeLark{}
	dir := t.TempDir()
	cfg := Config{API: api, AppID: "cli_app", StatePath: filepath.Join(dir, "s.json")}
	c, _ := New(cfg)
	c.FollowLinks("https://example.larksuite.com/base/"+base, "ou_ann")
	drain(t, c)
	c2, err := New(cfg)
	if err != nil || c2.Follows()[base].Status != "on" {
		t.Fatalf("restart: %v %+v", err, c2.Follows())
	}
}

func TestUnstoredEventsAreSentAgain(t *testing.T) {
	c := newConn(t, &fakeLark{})
	c.Event(EventRecordChanged, recordEvent("ev9"))
	out := make(chan event.Message, 10)
	go func() {
		m := <-out
		m.Stored(errors.New("disk full"))
	}()
	if err := c.Tick(context.Background(), out); err == nil {
		t.Fatal("want the storing error")
	}
	msgs := drain(t, c)
	if len(msgs) != 1 || msgs[0].ID != "larkdocs:ev9:"+rec {
		t.Fatalf("retry: %+v", msgs)
	}
}

func TestCommentRootIDs(t *testing.T) {
	root := CommentRoot("tok", "c1")
	if tok, c, ok := ParseCommentRoot(root); !ok || tok != "tok" || c != "c1" {
		t.Fatalf("parse %q: %q %q %v", root, tok, c, ok)
	}
	for _, bad := range []string{"larkdocs:tok", "larkdocs:reply:tok:r1", "larkdocs:comment:tok", "lark:om_1"} {
		if _, _, ok := ParseCommentRoot(bad); ok {
			t.Fatalf("parsed %q", bad)
		}
	}
	if ReplyMessageID("tok", "r1") != "larkdocs:reply:tok:r1" {
		t.Fatal(ReplyMessageID("tok", "r1"))
	}
}

// A comment thread read from Lark has the same ids as its events.
func TestFetchThreadReadsTheReplies(t *testing.T) {
	c := newConn(t, &fakeLark{})
	if thread, _, ok := c.PollThread(CommentRoot(base, "c1")); !ok || thread != "c1" {
		t.Fatalf("poll: %q %v", thread, ok)
	}
	msgs, err := c.FetchThread(context.Background(), chatID(base), "c1")
	if err != nil || len(msgs) != 1 {
		t.Fatalf("fetch: %+v %v", msgs, err)
	}
	m := msgs[0]
	if m.ID != ReplyMessageID(base, "r1") || m.ReplyTo != CommentRoot(base, "c1") || m.ThreadID != "c1" || m.Kind != event.KindText ||
		!strings.Contains(m.Text, "please verify this") {
		t.Fatalf("reply: %+v", m)
	}
	var raw Raw
	_ = json.Unmarshal(m.Raw, &raw)
	if !raw.Mentioned || raw.Type != "comment" {
		t.Fatalf("raw: %+v", raw)
	}
}
