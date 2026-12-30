package gitlab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
	"github.com/seahyc/switchboard-oss/internal/watch"
)

var t0 = time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

func at(min int) string { return t0.Add(time.Duration(min) * time.Minute).Format(time.RFC3339) }

type obj = map[string]any

var (
	botUser = obj{"id": 99, "username": "chris-bot", "name": "Chris Bot"}
	ann     = obj{"id": 5, "username": "ann", "name": "Ann Lee"}
	ben     = obj{"id": 6, "username": "ben", "name": "Ben Tan"}
)

// fakeGL is an in-memory GitLab: project 7 ("acme/app").
type fakeGL struct {
	mu       sync.Mutex
	calls    []string
	tokens   map[string]bool
	mrs      map[int]obj
	notes    map[int][]obj
	versions map[int][]obj
	force    map[string]Response // path suffix -> forced answer
}

func newFake() *fakeGL {
	return &fakeGL{tokens: map[string]bool{}, mrs: map[int]obj{}, notes: map[int][]obj{}, versions: map[int][]obj{}, force: map[string]Response{}}
}

// mr adds or replaces MR iid in project 7. extra overrides fields.
func (f *fakeGL) mr(iid int, updated string, extra obj) {
	m := obj{"id": 1000 + iid, "iid": iid, "project_id": 7, "title": fmt.Sprintf("Change %d", iid), "state": "opened",
		"web_url": fmt.Sprintf("https://gitlab.example.com/acme/app/-/merge_requests/%d", iid), "sha": "",
		"created_at": at(-300), "updated_at": updated, "author": ann, "description": "", "user_notes_count": 0,
		"reviewers": []obj{}, "assignees": []obj{}, "references": obj{"full": fmt.Sprintf("acme/app!%d", iid)}}
	for k, v := range extra {
		m[k] = v
	}
	f.mu.Lock()
	f.mrs[iid] = m
	f.mu.Unlock()
}

func (f *fakeGL) note(iid int, id int, created, body string, extra obj) {
	n := obj{"id": id, "body": body, "author": ann, "created_at": created, "updated_at": created, "system": false, "type": nil, "position": nil}
	for k, v := range extra {
		n[k] = v
	}
	f.mu.Lock()
	f.notes[iid] = append(f.notes[iid], n)
	if m := f.mrs[iid]; m != nil && !n["system"].(bool) {
		m["user_notes_count"] = m["user_notes_count"].(int) + 1
	}
	f.mu.Unlock()
}

func (f *fakeGL) version(iid int, id int, created, head string) {
	f.mu.Lock()
	f.versions[iid] = append([]obj{{"id": id, "head_commit_sha": head, "base_commit_sha": "base000", "created_at": created}}, f.versions[iid]...)
	if m := f.mrs[iid]; m != nil {
		m["sha"] = head
	}
	f.mu.Unlock()
}

func (f *fakeGL) set(iid int, k string, v any) {
	f.mu.Lock()
	f.mrs[iid][k] = v
	f.mu.Unlock()
}

func resp(v any) Response {
	b, _ := json.Marshal(v)
	return Response{Status: 200, Body: b}
}

func (f *fakeGL) Call(_ context.Context, token, method, path string, q url.Values, _ any) (Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, method+" "+path)
	for suffix, r := range f.force {
		if strings.HasSuffix(path, suffix) {
			return r, nil
		}
	}
	if token != "glpat-secret" {
		return Response{Status: 401, Body: json.RawMessage(`{"message":"401 Unauthorized"}`)}, nil
	}
	if path == "/user" {
		return resp(botUser), nil
	}
	p := strings.TrimPrefix(path, "/projects/")
	proj, rest, _ := strings.Cut(p, "/")
	if proj != "7" && proj != "acme%2Fapp" {
		return Response{Status: 404, Body: json.RawMessage(`{}`)}, nil
	}
	switch {
	case rest == "merge_requests":
		after, _ := time.Parse(time.RFC3339, q.Get("updated_after"))
		want := map[string]bool{}
		for _, i := range q["iids[]"] {
			want[i] = true
		}
		var list []obj
		for iid, m := range f.mrs {
			up, _ := time.Parse(time.RFC3339, m["updated_at"].(string))
			if up.Before(after) || len(want) > 0 && !want[strconv.Itoa(iid)] {
				continue
			}
			list = append(list, m)
		}
		sort.Slice(list, func(i, j int) bool { return list[i]["updated_at"].(string) < list[j]["updated_at"].(string) })
		return resp(list), nil
	case strings.HasPrefix(rest, "merge_requests/"):
		parts := strings.Split(strings.TrimPrefix(rest, "merge_requests/"), "/")
		iid, _ := strconv.Atoi(parts[0])
		m := f.mrs[iid]
		if m == nil {
			return Response{Status: 404, Body: json.RawMessage(`{}`)}, nil
		}
		switch {
		case len(parts) == 1:
			return resp(m), nil
		case parts[1] == "notes":
			return resp(f.notes[iid]), nil // ignores updated_after: the connector filters too
		case parts[1] == "versions":
			return resp(f.versions[iid]), nil
		}
	}
	return Response{Status: 404, Body: json.RawMessage(`{}`)}, nil
}

func (f *fakeGL) count(substr string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if strings.Contains(c, substr) {
			n++
		}
	}
	return n
}

func (f *fakeGL) reset() {
	f.mu.Lock()
	f.calls = nil
	f.mu.Unlock()
}

type env struct {
	f     *fakeGL
	c     *Connector
	cfg   Config
	clock *time.Time
}

func newEnv(t *testing.T, mod func(*Config)) *env {
	t.Helper()
	dir := t.TempDir()
	tok := filepath.Join(dir, "token")
	if err := os.WriteFile(tok, []byte("glpat-secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	f := newFake()
	clock := t0
	cfg := Config{API: f, TokenFile: tok, URL: "https://gitlab.example.com", Projects: []string{"7"},
		StatePath: filepath.Join(dir, "state.json"), Now: func() time.Time { return clock }}
	if mod != nil {
		mod(&cfg)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return &env{f: f, c: c, cfg: cfg, clock: &clock}
}

func (e *env) setClock(d time.Duration) { *e.clock = t0.Add(d) }

// drain runs one Tick, storing every event it emits.
func drain(t *testing.T, c *Connector) []event.Message {
	t.Helper()
	msgs, err := drainErr(c)
	if err != nil {
		t.Fatal(err)
	}
	return msgs
}

func drainErr(c *Connector) ([]event.Message, error) {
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
	err := c.Tick(context.Background(), out)
	close(out)
	return <-done, err
}

func byID(msgs []event.Message) map[string]event.Message {
	m := map[string]event.Message{}
	for _, x := range msgs {
		m[x.ID] = x
	}
	return m
}

func TestFollowsReviewerAssigneeAndDescriptionMention(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-5), obj{"reviewers": []obj{botUser}})
	e.f.mr(2, at(-5), obj{"assignees": []obj{botUser}})
	e.f.mr(3, at(-5), obj{"description": "Please look, cc @Chris-Bot."})
	e.f.mr(4, at(-5), obj{"description": "mail ann@chris-bot.example only", "reviewers": []obj{ben}})
	drain(t, e.c)
	got := e.c.Follows()
	if got["7:1"].Via != "reviewer" || got["7:2"].Via != "assignee" || got["7:3"].Via != "description" {
		t.Fatalf("follows: %+v", got)
	}
	if _, ok := got["7:4"]; ok || len(got) != 3 {
		t.Fatalf("MR 4 must not be followed: %+v", got)
	}
	if e.c.AccountID() != "gitlab:chris-bot" || e.c.Name() != event.PlatformGitLab {
		t.Fatalf("account: %s", e.c.AccountID())
	}
}

func TestMentionInNoteFollowsAndEmitsIt(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(5, at(-5), obj{})
	e.f.note(5, 501, at(-6), "hey @chris-bot, can you review this? cc @ben", nil)
	e.f.mr(6, at(-5), obj{})
	e.f.note(6, 601, at(-6), "talking to @ben only", nil)
	msgs := drain(t, e.c)
	if e.c.Follows()["7:5"].Via != "mention" {
		t.Fatalf("follows: %+v", e.c.Follows())
	}
	if _, ok := e.c.Follows()["7:6"]; ok {
		t.Fatal("an MR whose notes do not mention the bot must not be followed")
	}
	if len(msgs) != 1 || msgs[0].ID != "gitlab:note:501" {
		t.Fatalf("messages: %+v", msgs)
	}
	var raw NoteRaw
	_ = json.Unmarshal(msgs[0].Raw, &raw)
	if !raw.Mentioned || strings.Join(msgs[0].Mentions, ",") != "chris-bot,ben" {
		t.Fatalf("mentions: %v raw=%+v", msgs[0].Mentions, raw)
	}
}

func TestNoteEventShape(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-1), obj{"reviewers": []obj{botUser}})
	e.f.note(1, 11, at(-3), "Looks good @chris-bot?", obj{"discussion_id": "disc1", "position": obj{"new_line": 4}, "type": "DiffNote"})
	e.f.note(1, 12, at(-2), "Done, thanks", obj{"author": botUser})
	msgs := drain(t, e.c)
	if len(msgs) != 2 {
		t.Fatalf("messages: %d %+v", len(msgs), msgs)
	}
	m := msgs[0]
	if m.ID != "gitlab:note:11" || m.Platform != "gitlab" || m.AccountID != "gitlab:chris-bot" || m.ChatID != "gitlab:7:mr:1" ||
		m.ChatType != event.ChatDoc || m.Kind != "comment" || m.ThreadID != "disc1" || m.Source != event.SourceLive {
		t.Fatalf("envelope: %+v", m)
	}
	if m.Sender.PlatformUserID != "ann" || m.Sender.DisplayName != "Ann Lee" || m.Sender.IsSelf {
		t.Fatalf("sender: %+v", m.Sender)
	}
	if want := `Ann Lee commented on MR !1 "Change 1": Looks good @chris-bot? https://gitlab.example.com/acme/app/-/merge_requests/1`; m.Text != want {
		t.Fatalf("text: %q", m.Text)
	}
	var raw NoteRaw
	_ = json.Unmarshal(m.Raw, &raw)
	if raw.ProjectID != 7 || raw.ProjectPath != "acme/app" || raw.MRIID != 1 || raw.MRTitle != "Change 1" || raw.NoteID != 11 ||
		raw.DiscussionID != "disc1" || raw.System || !raw.Mentioned || !raw.Position || !strings.HasSuffix(raw.URL, "/merge_requests/1") {
		t.Fatalf("raw: %+v", raw)
	}
	own := msgs[1]
	var rawOwn NoteRaw
	_ = json.Unmarshal(own.Raw, &rawOwn)
	if !own.Sender.IsSelf || rawOwn.Mentioned || rawOwn.Position {
		t.Fatalf("own note: %+v %+v", own.Sender, rawOwn)
	}
	// What a watcher sees.
	v := watch.ViewOf(store.FeedEntry{Event: m, AccountID: m.AccountID, ChatID: m.ChatID}, time.Now())
	r := v["raw"].(map[string]any)
	if v["source"] != "gitlab" || v["kind"] != "comment" || v["subject"] != "Change 1" || !strings.HasSuffix(v["link"].(string), "/merge_requests/1") ||
		r["mentioned"] != true || r["position"] != true || r["mr_iid"] != float64(1) || r["project_path"] != "acme/app" {
		t.Fatalf("view: %v", v)
	}
}

func TestLongNoteIsClipped(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-1), obj{"reviewers": []obj{botUser}})
	e.f.note(1, 11, at(-3), strings.Repeat("é", 800), nil)
	msgs := drain(t, e.c)
	if len(msgs) != 1 || strings.Count(msgs[0].Text, "é") != 500 || !strings.Contains(msgs[0].Text, "…") {
		t.Fatalf("clip: %d", strings.Count(msgs[0].Text, "é"))
	}
}

func TestSystemNoteIsSystemKind(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-1), obj{"reviewers": []obj{botUser}})
	e.f.note(1, 21, at(-3), "approved this merge request", obj{"system": true, "author": ben})
	msgs := drain(t, e.c)
	if len(msgs) != 1 || msgs[0].Kind != event.KindSystem || msgs[0].ID != "gitlab:note:21" {
		t.Fatalf("system: %+v", msgs)
	}
	var raw NoteRaw
	_ = json.Unmarshal(msgs[0].Raw, &raw)
	if !raw.System || raw.Mentioned {
		t.Fatalf("raw: %+v", raw)
	}
	v := watch.ViewOf(store.FeedEntry{Event: msgs[0], AccountID: msgs[0].AccountID, ChatID: msgs[0].ChatID}, time.Now())
	if v["kind"] != "system" {
		t.Fatalf("view kind: %v", v["kind"])
	}
}

func TestNewVersionIsPush(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-30), obj{"reviewers": []obj{botUser}})
	e.f.version(1, 100, at(-200), "aaaaaaa1111111")
	msgs := drain(t, e.c)
	if len(msgs) != 0 {
		t.Fatalf("baseline version must not be an event: %+v", msgs)
	}
	// A push: a new version, the MR's updated_at moves.
	e.setClock(10 * time.Minute)
	e.f.version(1, 101, at(5), "bbbbbbb2222222")
	e.f.set(1, "updated_at", at(5))
	msgs = drain(t, e.c)
	if len(msgs) != 1 {
		t.Fatalf("push: %+v", msgs)
	}
	m := msgs[0]
	if m.ID != "gitlab:push:7:1:101" || m.Kind != "push" || m.Sender.PlatformUserID != "ann" ||
		m.Text != `Ann Lee pushed to MR !1 "Change 1" (aaaaaaa→bbbbbbb) https://gitlab.example.com/acme/app/-/merge_requests/1` {
		t.Fatalf("push: %+v", m)
	}
	var raw PushRaw
	_ = json.Unmarshal(m.Raw, &raw)
	if raw.VersionID != 101 || raw.BeforeSHA != "aaaaaaa1111111" || raw.AfterSHA != "bbbbbbb2222222" || raw.MRIID != 1 || raw.ProjectID != 7 {
		t.Fatalf("raw: %+v", raw)
	}
	// Same head, MR touched again: no versions call, no event.
	e.f.reset()
	e.f.set(1, "updated_at", at(6))
	drain(t, e.c)
	if e.f.count("/versions") != 0 {
		t.Fatalf("versions read though the head did not move: %v", e.f.calls)
	}
}

func TestMergedTransition(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-30), obj{"reviewers": []obj{botUser}})
	drain(t, e.c)
	if e.c.Follows()["7:1"].State != "opened" {
		t.Fatalf("baseline state: %+v", e.c.Follows()["7:1"])
	}
	e.setClock(10 * time.Minute)
	e.f.set(1, "state", "merged")
	e.f.set(1, "merged_at", at(8))
	e.f.set(1, "merged_by", ben)
	e.f.set(1, "updated_at", at(8))
	msgs := drain(t, e.c)
	if len(msgs) != 1 {
		t.Fatalf("merged: %+v", msgs)
	}
	m := msgs[0]
	wantID := "gitlab:mr:7:1:merged:" + strconv.FormatInt(t0.Add(8*time.Minute).Unix(), 10)
	if m.ID != wantID || m.Kind != "merged" || m.Sender.PlatformUserID != "ben" ||
		m.Text != `MR !1 "Change 1" was merged by Ben Tan https://gitlab.example.com/acme/app/-/merge_requests/1` {
		t.Fatalf("merged: %+v", m)
	}
	var raw StateRaw
	_ = json.Unmarshal(m.Raw, &raw)
	if raw.State != "merged" || raw.MergedBy != "ben" || raw.MRIID != 1 {
		t.Fatalf("raw: %+v", raw)
	}
	if f := e.c.Follows()["7:1"]; f.Ended == nil || f.State != "merged" {
		t.Fatalf("follow: %+v", f)
	}
	// Reopened.
	e.setClock(20 * time.Minute)
	e.f.set(1, "state", "opened")
	e.f.set(1, "updated_at", at(15))
	e.f.note(1, 31, at(15), "reopened", obj{"system": true, "author": ben})
	msgs = drain(t, e.c)
	kinds := []string{}
	for _, m := range msgs {
		kinds = append(kinds, m.Kind)
	}
	if strings.Join(kinds, ",") != "system,reopened" && strings.Join(kinds, ",") != "reopened,system" {
		t.Fatalf("reopen kinds: %v", kinds)
	}
	if f := e.c.Follows()["7:1"]; f.Ended != nil || f.State != "opened" {
		t.Fatalf("follow after reopen: %+v", f)
	}
}

func TestRepollEmitsNothing(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-5), obj{"reviewers": []obj{botUser}})
	e.f.mr(2, at(-4), obj{})
	e.f.note(1, 11, at(-6), "first", nil)
	e.f.version(1, 100, at(-5), "aaaaaaa")
	if msgs := drain(t, e.c); len(msgs) != 2 {
		t.Fatalf("first tick: %+v", msgs)
	}
	e.f.reset()
	e.setClock(time.Minute)
	if msgs := drain(t, e.c); len(msgs) != 0 {
		t.Fatalf("re-poll emitted: %+v", msgs)
	}
	// Idle steady state: one list call, nothing else.
	if len(e.f.calls) != 1 || !strings.HasSuffix(e.f.calls[0], "/projects/7/merge_requests") {
		t.Fatalf("idle calls: %v", e.f.calls)
	}
	// The unfollowed MR with no comments cost no notes call either, at any time.
	if e.f.count("/merge_requests/2/") != 0 {
		t.Fatalf("calls: %v", e.f.calls)
	}
}

func TestCursorsSurviveRestart(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-5), obj{"reviewers": []obj{botUser}})
	e.f.note(1, 11, at(-6), "first", nil)
	drain(t, e.c)
	c2, err := New(e.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if c2.Follows()["7:1"].NotesID != 11 {
		t.Fatalf("restart: %+v", c2.Follows())
	}
	if msgs := drain(t, c2); len(msgs) != 0 {
		t.Fatalf("after restart: %+v", msgs)
	}
}

func TestStoreFailureHoldsCursor(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-5), obj{"reviewers": []obj{botUser}})
	e.f.note(1, 11, at(-6), "first", nil)
	out := make(chan event.Message, 10)
	go func() {
		m := <-out
		m.Stored(errors.New("disk full"))
	}()
	if err := e.c.Tick(context.Background(), out); err == nil {
		t.Fatal("want the storing error")
	}
	if _, ok := e.c.Follows()["7:1"]; ok {
		t.Fatalf("the follow and its cursors moved past an event that was not stored: %+v", e.c.Follows())
	}
	// Next tick sends it again, and then the cursor moves.
	msgs := drain(t, e.c)
	if len(msgs) != 1 || msgs[0].ID != "gitlab:note:11" || e.c.Follows()["7:1"].NotesID != 11 {
		t.Fatalf("retry: %+v %+v", msgs, e.c.Follows())
	}
	if msgs := drain(t, e.c); len(msgs) != 0 {
		t.Fatalf("after retry: %+v", msgs)
	}
}

func TestStoreFailureOnFollowedMRHoldsNotesCursor(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-5), obj{"reviewers": []obj{botUser}})
	drain(t, e.c)
	e.setClock(5 * time.Minute)
	e.f.note(1, 12, at(2), "later", nil)
	e.f.set(1, "updated_at", at(2))
	out := make(chan event.Message, 10)
	go func() {
		m := <-out
		m.Stored(errors.New("boom"))
	}()
	if err := e.c.Tick(context.Background(), out); err == nil {
		t.Fatal("want error")
	}
	if f := e.c.Follows()["7:1"]; f.NotesID != 0 || !f.UpdatedAt.Equal(t0.Add(-5*time.Minute)) {
		t.Fatalf("cursor moved: %+v", f)
	}
	if msgs := drain(t, e.c); len(msgs) != 1 || msgs[0].ID != "gitlab:note:12" {
		t.Fatalf("retry: %+v", msgs)
	}
}

func TestBackfillBoundsBySince(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-5), obj{"reviewers": []obj{botUser}})
	e.f.mr(2, at(-5), obj{"assignees": []obj{botUser}})
	e.f.note(1, 11, at(-100), "old", nil)
	e.f.note(1, 12, at(-20), "newer", nil)
	e.f.version(1, 100, at(-100), "aaa1111")
	e.f.version(1, 101, at(-20), "bbb2222")
	e.f.note(2, 21, at(-15), "other MR", nil)
	drain(t, e.c)
	collect := func(chat string, since time.Time) []event.Message {
		out := make(chan event.Message, 50)
		var got []event.Message
		done := make(chan struct{})
		go func() {
			for m := range out {
				m.Stored(nil)
				got = append(got, m)
			}
			close(done)
		}()
		if err := e.c.Backfill(context.Background(), chat, since, out); err != nil {
			t.Error(err)
		}
		close(out)
		<-done
		return got
	}
	got := collect("gitlab:7:mr:1", t0.Add(-60*time.Minute))
	ids := byID(got)
	if len(got) != 2 || ids["gitlab:note:12"].ID == "" || ids["gitlab:push:7:1:101"].ID == "" {
		t.Fatalf("backfill one MR: %+v", got)
	}
	for _, m := range got {
		if m.Source != event.SourceBackfill {
			t.Fatalf("source: %s", m.Source)
		}
	}
	var raw PushRaw
	_ = json.Unmarshal(ids["gitlab:push:7:1:101"].Raw, &raw)
	if raw.BeforeSHA != "aaa1111" || raw.AfterSHA != "bbb2222" {
		t.Fatalf("backfill push: %+v", raw)
	}
	if got := collect("gitlab:7:mr:1", t0.Add(-10*time.Minute)); len(got) != 0 {
		t.Fatalf("since after everything: %+v", got)
	}
	all := collect("", t0.Add(-60*time.Minute))
	if len(all) != 3 {
		t.Fatalf("backfill all followed: %+v", all)
	}
	if err := e.c.Backfill(context.Background(), "gmail:xyz", t0, make(chan event.Message, 1)); err == nil {
		t.Fatal("a foreign chat id must be refused")
	}
}

func TestSendAndReactAreRefused(t *testing.T) {
	e := newEnv(t, nil)
	if _, err := e.c.Send(context.Background(), connectorsSend()); err == nil || !strings.Contains(err.Error(), "read-only connector") {
		t.Fatalf("send: %v", err)
	}
	if err := e.c.React(context.Background(), "gitlab:7:mr:1", "x", "👍"); err == nil || !strings.Contains(err.Error(), "read-only connector") {
		t.Fatalf("react: %v", err)
	}
}

func TestRateLimitBacksOffAndRespectsRetryAfter(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-5), obj{"reviewers": []obj{botUser}})
	e.f.force["/projects/7/merge_requests"] = Response{Status: 429, Body: json.RawMessage(`{}`), RetryAfter: 120 * time.Second}
	_, err := drainErr(e.c)
	if !errors.Is(err, errRateLimited) {
		t.Fatalf("want rate limited, got %v", err)
	}
	e.f.reset()
	e.setClock(30 * time.Second)
	if _, err := drainErr(e.c); !errors.Is(err, errRateLimited) || len(e.f.calls) != 0 {
		t.Fatalf("must make no calls during backoff: %v %v", err, e.f.calls)
	}
	e.setClock(130 * time.Second)
	delete(e.f.force, "/projects/7/merge_requests")
	msgs, err := drainErr(e.c)
	if err != nil || len(e.c.Follows()) != 1 {
		t.Fatalf("after backoff: %v %v %v", msgs, err, e.c.Follows())
	}
}

func TestRateLimitWithoutHeaderBacksOffExponentially(t *testing.T) {
	e := newEnv(t, nil)
	e.f.force["/projects/7/merge_requests"] = Response{Status: 429, Body: json.RawMessage(`{}`)}
	drainErr(e.c)
	e.c.mu.Lock()
	first := e.c.backoffUntil.Sub(t0)
	e.c.mu.Unlock()
	e.setClock(first + time.Second)
	drainErr(e.c)
	e.c.mu.Lock()
	second := e.c.backoffUntil.Sub(*e.clock)
	e.c.mu.Unlock()
	if first != backoffStart || second != 2*backoffStart {
		t.Fatalf("backoff %s then %s", first, second)
	}
}

func TestAuthFailureIsNeedsAuthNotACrash(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-5), obj{"reviewers": []obj{botUser}})
	st, err := e.c.Status(context.Background())
	if err != nil || !st.Connected || st.Detail != "chris-bot" {
		t.Fatalf("status: %+v %v", st, err)
	}
	// The token is revoked.
	e.f.force["/user"] = Response{Status: 401}
	e.f.force["/merge_requests"] = Response{Status: 403}
	e.c.mu.Lock()
	e.c.user = userJSON{}
	e.c.mu.Unlock()
	if _, err := drainErr(e.c); !errors.Is(err, errAuth) {
		t.Fatalf("tick: %v", err)
	}
	st, err = e.c.Login(context.Background())
	if err != nil || st.Connected || !st.NeedsAuth || !strings.Contains(st.Detail, "401") {
		t.Fatalf("login status: %+v %v", st, err)
	}
	if strings.Contains(st.Detail, "glpat-secret") {
		t.Fatal("the token leaked into the status")
	}
}

func TestMissingTokenFileNeedsAuth(t *testing.T) {
	e := newEnv(t, nil)
	_ = os.Remove(e.cfg.TokenFile)
	st, err := e.c.Status(context.Background())
	if err != nil || st.Connected || !st.NeedsAuth || !strings.Contains(st.Detail, "token file") {
		t.Fatalf("status: %+v %v", st, err)
	}
	if _, err := drainErr(e.c); err == nil {
		t.Fatal("tick must fail, not crash")
	}
}

func TestOpenTokenFileIsRefused(t *testing.T) {
	e := newEnv(t, nil)
	if err := os.Chmod(e.cfg.TokenFile, 0o644); err != nil {
		t.Fatal(err)
	}
	if st, _ := e.c.Status(context.Background()); st.Connected || !st.NeedsAuth {
		t.Fatalf("status: %+v", st)
	}
}

func TestWatchListAndFollowMR(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.WatchMRs = []string{"acme/app:8"}; c.Projects = nil })
	e.f.mr(8, at(-5), obj{})
	e.f.note(8, 81, at(-6), "watching this", nil)
	e.f.mr(9, at(-5), obj{})
	msgs := drain(t, e.c)
	if f := e.c.Follows()["7:8"]; f.Via != "watch" || len(msgs) != 1 {
		t.Fatalf("watch: %+v %+v", e.c.Follows(), msgs)
	}
	if !e.c.FollowMR(7, 9) || e.c.FollowMR(7, 8) {
		t.Fatal("FollowMR reports whether it is new")
	}
	drain(t, e.c)
	if e.c.Follows()["7:9"].Via != "watch" {
		t.Fatalf("FollowMR: %+v", e.c.Follows())
	}
	// A followed MR outside the configured projects is polled by iid, and new comments arrive.
	e.setClock(5 * time.Minute)
	e.f.note(8, 82, at(3), "more", nil)
	e.f.set(8, "updated_at", at(3))
	e.f.reset()
	msgs = drain(t, e.c)
	if len(msgs) != 1 || msgs[0].ID != "gitlab:note:82" {
		t.Fatalf("outside project: %+v calls=%v", msgs, e.f.calls)
	}
}

func TestEndedFollowIsKeptSevenDaysThenPruned(t *testing.T) {
	e := newEnv(t, nil)
	e.f.mr(1, at(-30), obj{"reviewers": []obj{botUser}})
	drain(t, e.c)
	e.setClock(10 * time.Minute)
	e.f.set(1, "state", "closed")
	e.f.set(1, "closed_at", at(8))
	e.f.set(1, "updated_at", at(8))
	drain(t, e.c)
	e.setClock(6 * 24 * time.Hour)
	drain(t, e.c)
	if _, ok := e.c.Follows()["7:1"]; !ok {
		t.Fatal("pruned too early: late notes would be lost")
	}
	e.setClock(8 * 24 * time.Hour)
	drain(t, e.c)
	if _, ok := e.c.Follows()["7:1"]; ok {
		t.Fatal("not pruned after 7 days")
	}
}

func TestFollowLimit(t *testing.T) {
	e := newEnv(t, nil)
	e.c.mu.Lock()
	for i := 0; i < maxFollowed; i++ {
		e.c.state.Follows[followKey(7, 100+i)] = &Follow{ProjectID: 7, IID: 100 + i, State: "opened", UpdatedAt: t0}
	}
	e.c.mu.Unlock()
	e.f.mr(1, at(-5), obj{"reviewers": []obj{botUser}})
	drain(t, e.c)
	if _, ok := e.c.Follows()["7:1"]; ok || len(e.c.Follows()) != maxFollowed {
		t.Fatalf("limit: %d", len(e.c.Follows()))
	}
}

func TestMentionsAndChatParsing(t *testing.T) {
	got := MentionsIn("hi @Ann, @ben.k and @ann again; mail me at x@y.example or see git@host:a/b and (@dev-1)")
	if strings.Join(got, ",") != "ann,ben.k,dev-1" {
		t.Fatalf("mentions: %v", got)
	}
	if p, i, ok := ParseChat("gitlab:7:mr:12"); !ok || p != 7 || i != 12 {
		t.Fatalf("chat: %d %d %v", p, i, ok)
	}
	if _, _, ok := ParseChat("gitlab:7:12"); ok {
		t.Fatal("bad chat parsed")
	}
}

func TestHTTPCaller(t *testing.T) {
	var gotToken, gotPath, gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotToken, gotPath, gotQuery = r.Header.Get("PRIVATE-TOKEN"), r.URL.EscapedPath(), r.URL.RawQuery
		if strings.HasSuffix(r.URL.Path, "/limited") {
			w.Header().Set("Retry-After", "42")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	h := HTTPCaller{BaseURL: srv.URL + "/"}
	r, err := h.Call(context.Background(), "tok-1", "GET", "/projects/acme%2Fapp/merge_requests", url.Values{"state": {"all"}, "iids[]": {"1", "2"}}, nil)
	if err != nil || r.Status != 200 || gotToken != "tok-1" || gotPath != "/api/v4/projects/acme%2Fapp/merge_requests" {
		t.Fatalf("call: %+v %v token=%q path=%q", r, err, gotToken, gotPath)
	}
	if q, _ := url.ParseQuery(gotQuery); strings.Join(q["iids[]"], ",") != "1,2" || q.Get("state") != "all" {
		t.Fatalf("query: %s", gotQuery)
	}
	r, err = h.Call(context.Background(), "tok-1", "GET", "/limited", nil, nil)
	if err != nil || r.Status != 429 || r.RetryAfter != 42*time.Second {
		t.Fatalf("429: %+v %v", r, err)
	}
}

func TestNewRequiresTokenFileAndValidWatch(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("a token file is required")
	}
	if _, err := New(Config{TokenFile: "x"}); err == nil {
		t.Fatal("an instance URL is required")
	}
	if _, err := New(Config{TokenFile: "x", URL: "https://gitlab.example.com", StatePath: filepath.Join(t.TempDir(), "s.json"), WatchMRs: []string{"nocolon"}}); err == nil {
		t.Fatal("bad watch entry accepted")
	}
}

func connectorsSend() connectors.SendRequest {
	return connectors.SendRequest{ChatID: "gitlab:7:mr:1", Text: "hello"}
}
