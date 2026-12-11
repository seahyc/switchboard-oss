package larktask

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

const (
	me    = "ou_me"
	other = "ou_colleague"
	list  = "tl_assistants"
	field = "cf_status"
)

type fakeAPI struct {
	mu       sync.Mutex
	tasks    map[string]*Task
	inList   map[string]bool
	mine     map[string]bool
	comments map[string][]Comment
	reads    int
	lists    int
	changes  int
	fieldDef FieldDef
	seq      map[string]int // guid -> change number (the fake's update-time cursor)
	nseq     int
}

func newFake() *fakeAPI {
	// Shaped as Lark answers GET /task/v2/custom_fields/:guid (options inside the type's setting).
	var def struct {
		CustomField FieldDef `json:"custom_field"`
	}
	if err := json.Unmarshal([]byte(`{"custom_field":{"guid":"`+field+`","name":"Status","type":"single_select",
		"single_select_setting":{"options":[{"guid":"opt_open","name":"Open","color_index":1},{"guid":"opt_stop","name":"Stop"}]}}}`), &def); err != nil {
		panic(err)
	}
	return &fakeAPI{tasks: map[string]*Task{}, inList: map[string]bool{}, mine: map[string]bool{}, comments: map[string][]Comment{},
		fieldDef: def.CustomField, seq: map[string]int{}}
}

func TestResolveOptionsTurnsRecordedGuidsIntoNames(t *testing.T) {
	names := func(field, option string) string {
		return map[string]string{"opt_open": "Open", "opt_stop": "Stop"}[option] + map[bool]string{true: option}[option != "opt_open" && option != "opt_stop"]
	}
	tk := Task{CustomFields: []FieldValue{{GUID: field, Name: "Status", Type: "single_select", SingleSelectValue: "opt_stop"},
		{GUID: "f2", Name: "Tags", Type: "multi_select"}, {GUID: "f3", Name: "Note", Type: "text", TextValue: "opt_open"}}}
	prev := map[string]string{"custom:Status": "opt_open", "custom:Tags": "opt_stop,Open", "custom:Note": "opt_open", "summary": "s"}
	got := resolveOptions(prev, tk, names)
	if got["custom:Status"] != "Open" || got["custom:Tags"] != "Open,Stop" || got["custom:Note"] != "opt_open" || got["summary"] != "s" {
		t.Fatalf("resolved = %v", got)
	}
	if prev["custom:Status"] != "opt_open" {
		t.Fatal("prev must not be modified")
	}
	if resolveOptions(nil, tk, names) != nil {
		t.Fatal("nil stays nil")
	}
}

func (f *fakeAPI) put(t Task, inList, mine bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t.Raw, _ = json.Marshal(t)
	f.tasks[t.GUID] = &t
	f.inList[t.GUID] = inList
	f.mine[t.GUID] = mine
	f.nseq++
	f.seq[t.GUID] = f.nseq
}

// Updated serves changes after a cursor; a cursor that is a real update time
// (a first run) means "from now".
func (f *fakeAPI) Updated(_ context.Context, since string) ([]Task, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.changes++
	from, _ := strconv.Atoi(since)
	if from > 1_000_000_000 {
		from = f.nseq
	}
	var out []Task
	for g, n := range f.seq {
		if n > from {
			c := *f.tasks[g]
			c.CustomFields = nil
			if f.inList[g] {
				c.Tasklists = []TasklistRef{{TasklistGUID: list}}
			}
			if f.mine[g] {
				c.Members = append(c.Members, Member{ID: me, Role: "assignee"})
			}
			out = append(out, c)
		}
	}
	return out, strconv.Itoa(f.nseq), nil
}

func (f *fakeAPI) Self(context.Context) (string, error) { return me, nil }

func (f *fakeAPI) open(pick map[string]bool, summary bool) []Task {
	var out []Task
	for g, t := range f.tasks {
		if !pick[g] || t.CompletedAt != "" && t.CompletedAt != "0" {
			continue
		}
		c := *t
		if summary {
			c = Task{GUID: t.GUID, Summary: t.Summary, CompletedAt: t.CompletedAt, Due: t.Due, Members: t.Members}
		}
		out = append(out, c)
	}
	return out
}

func (f *fakeAPI) TasklistTasks(_ context.Context, l string) ([]Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lists++
	return f.open(f.inList, true), nil
}

func (f *fakeAPI) MyTasks(context.Context) ([]Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lists++
	return f.open(f.mine, false), nil
}

func (f *fakeAPI) Task(_ context.Context, g string) (Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	t, ok := f.tasks[g]
	if !ok {
		return Task{}, ErrGone
	}
	return *t, nil
}

func (f *fakeAPI) Comments(_ context.Context, g string) ([]Comment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	return append([]Comment(nil), f.comments[g]...), nil
}

func (f *fakeAPI) CustomField(context.Context, string) (FieldDef, error) { return f.fieldDef, nil }

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func setup(t *testing.T, f *fakeAPI, my bool) (*Connector, *clock) {
	t.Helper()
	ck := &clock{t: time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)}
	c, err := New(Config{API: f, Tasklists: []string{list}, MyTasks: my, StatePath: filepath.Join(t.TempDir(), "s.json"), Now: ck.now})
	if err != nil {
		t.Fatal(err)
	}
	return c, ck
}

func tick(t *testing.T, c *Connector) []event.Message {
	t.Helper()
	out := make(chan event.Message, 100)
	if err := c.ensureSelf(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Tick(context.Background(), out); err != nil {
		t.Fatal(err)
	}
	close(out)
	var ms []event.Message
	for m := range out {
		ms = append(ms, m)
	}
	return ms
}

func task(g, summary, updated string, status string) Task {
	t := Task{GUID: g, Summary: summary, UpdatedAt: updated, CreatedAt: "1796970000000", Creator: Member{ID: me, Type: "user"},
		Tasklists: []TasklistRef{{TasklistGUID: list, SectionGUID: "sec_chris"}}, URL: "https://example.invalid/" + g}
	if status != "" {
		t.CustomFields = []FieldValue{{GUID: field, Name: "Status", Type: "single_select", SingleSelectValue: status}}
	}
	return t
}

func TestFirstListingIsQuietThenNewTaskAndCommentsAreEmitted(t *testing.T) {
	f := newFake()
	f.put(task("t1", "old", "1", "opt_open"), true, false)
	f.comments["t1"] = []Comment{{ID: "c0", Content: "old comment", Creator: Member{ID: me}, CreatedAt: "1796970000000", UpdatedAt: "1"}}
	c, ck := setup(t, f, false)
	if ms := tick(t, c); len(ms) != 0 {
		t.Fatalf("first listing emitted %d events, want 0: %+v", len(ms), ms)
	}
	ck.t = ck.t.Add(20 * time.Second)
	f.put(task("t2", "Find the Q3 numbers", "5", "opt_open"), true, false)
	f.comments["t2"] = []Comment{{ID: "c1", Content: "@Chris please", Creator: Member{ID: me}, CreatedAt: "1796970001000", UpdatedAt: "1796970001000"}}
	ms := tick(t, c)
	if len(ms) != 2 {
		t.Fatalf("got %d events, want created + comment: %+v", len(ms), ms)
	}
	if ms[0].ID != "larktask:task:t2:5" || ms[0].Kind != event.KindSystem || ms[0].ChatID != "larktask:t2" || ms[0].AccountID != "larktask:"+me {
		t.Fatalf("created event = %+v", ms[0])
	}
	if !strings.HasPrefix(ms[0].Text, "Task created: Find the Q3 numbers") || !ms[0].Sender.IsSelf {
		t.Fatalf("created text/sender = %q %+v", ms[0].Text, ms[0].Sender)
	}
	var raw Raw
	_ = json.Unmarshal(ms[0].Raw, &raw)
	if raw.Change != "created" || raw.Fields["custom:Status"] != "Open" || raw.TaskGUID != "t2" {
		t.Fatalf("raw = %+v", raw)
	}
	if ms[1].ID != "larktask:comment:c1" || ms[1].Text != "@Chris please" || !ms[1].Sender.IsSelf || ms[1].ChatType != event.ChatTask {
		t.Fatalf("comment = %+v", ms[1])
	}
}

func TestCustomFieldChangeCompletionAndDeletion(t *testing.T) {
	f := newFake()
	f.put(task("t1", "Work", "1", "opt_open"), true, false)
	c, ck := setup(t, f, false)
	tick(t, c)
	// The status field changes: a tasklist listing cannot show it, but the change
	// cursor does, so it is read on the next tick.
	f.put(task("t1", "Work", "2", "opt_stop"), true, false)
	ck.t = ck.t.Add(20 * time.Second)
	ms := tick(t, c)
	if len(ms) != 1 || ms[0].Text != "Task updated: Work (Status: Open → Stop)" {
		t.Fatalf("status change = %+v", ms)
	}
	var raw Raw
	_ = json.Unmarshal(ms[0].Raw, &raw)
	if len(raw.Changes) != 1 || raw.Changes[0] != (Change{Field: "custom:Status", From: "Open", To: "Stop"}) || raw.Actor != "unknown" {
		t.Fatalf("changes = %+v", raw)
	}
	// Completed: it leaves the open listing and is read at once.
	done := task("t1", "Work", "3", "opt_stop")
	done.CompletedAt = "1796971000000"
	f.put(done, true, false)
	ck.t = ck.t.Add(20 * time.Second)
	ms = tick(t, c)
	if len(ms) != 1 || !strings.HasPrefix(ms[0].Text, "Task completed: Work") {
		t.Fatalf("completion = %+v", ms)
	}
	// A completed task is no longer polled.
	before := f.reads
	ck.t = ck.t.Add(time.Hour)
	if ms := tick(t, c); len(ms) != 0 || f.reads != before {
		t.Fatalf("closed task polled: %d events, %d reads", len(ms), f.reads-before)
	}
	// Deleted while open.
	f.put(task("t9", "Temp", "1", ""), true, false)
	ck.t = ck.t.Add(20 * time.Second)
	tick(t, c)
	delete(f.tasks, "t9")
	// Lark keeps no change for a deleted task: it is seen missing from the next listing.
	ck.t = ck.t.Add(DefaultListInterval)
	ms = tick(t, c)
	if len(ms) != 1 || ms[0].ID != "larktask:task:t9:deleted" {
		t.Fatalf("deletion = %+v", ms)
	}
}

func TestCommentEditsAndHotPolling(t *testing.T) {
	f := newFake()
	f.put(task("t1", "Work", "1", ""), true, false)
	c, ck := setup(t, f, false)
	tick(t, c)
	// A comment arrives; found on the warm listing, after which the task is hot.
	f.comments["t1"] = []Comment{{ID: "c1", Content: "first", Creator: Member{ID: other}, CreatedAt: "1796970001000", UpdatedAt: "10"}}
	ck.t = ck.t.Add(DefaultWarmInterval)
	ms := tick(t, c)
	if len(ms) != 1 || ms[0].Sender.PlatformUserID != other || ms[0].Sender.IsSelf {
		t.Fatalf("comment = %+v", ms)
	}
	// Hot: the next tick lists comments again without waiting.
	f.comments["t1"][0].Content, f.comments["t1"][0].UpdatedAt = "first, edited", "11"
	f.comments["t1"] = append(f.comments["t1"], Comment{ID: "c2", Content: "reply", Creator: Member{ID: me}, CreatedAt: "1796970002000", UpdatedAt: "12", ReplyToCommentID: "c1"})
	ck.t = ck.t.Add(20 * time.Second)
	ms = tick(t, c)
	if len(ms) != 2 {
		t.Fatalf("hot tick = %+v", ms)
	}
	if ms[0].ID != "larktask:comment:c1" || ms[0].EditedTS == nil || ms[0].Text != "first, edited" {
		t.Fatalf("edit = %+v", ms[0])
	}
	if ms[1].ReplyTo != "larktask:comment:c1" {
		t.Fatalf("reply = %+v", ms[1])
	}
}

func TestQuietTasksAreCheapEveryTick(t *testing.T) {
	f := newFake()
	for _, g := range []string{"a", "b", "c"} {
		f.put(task(g, "Quiet "+g, "1", "opt_open"), true, false)
	}
	c, ck := setup(t, f, false)
	tick(t, c)
	reads, lists, changes := f.reads, f.lists, f.changes
	ck.t = ck.t.Add(20 * time.Second)
	if ms := tick(t, c); len(ms) != 0 {
		t.Fatalf("quiet tick emitted %+v", ms)
	}
	// One change query and each open task's comments; no listing, no full reads.
	if f.changes-changes != 1 || f.lists != lists || f.reads-reads != 3 {
		t.Fatalf("changes %d lists %d reads %d", f.changes-changes, f.lists-lists, f.reads-reads)
	}
	// A comment on a quiet task is seen on the next tick.
	f.comments["b"] = []Comment{{ID: "q1", Content: "steer", Creator: Member{ID: me}, CreatedAt: "1796970001000", UpdatedAt: "5"}}
	ck.t = ck.t.Add(20 * time.Second)
	if ms := tick(t, c); len(ms) != 1 || ms[0].Text != "steer" {
		t.Fatalf("comment = %+v", ms)
	}
	// The listing comes back every ListInterval (deletions).
	ck.t = ck.t.Add(DefaultListInterval)
	tick(t, c)
	if f.lists == lists {
		t.Fatal("sources not listed after ListInterval")
	}
}

func TestMyTasksUseUpdatedAt(t *testing.T) {
	f := newFake()
	mine := task("m1", "From a colleague", "1", "")
	mine.Creator = Member{ID: other}
	mine.Tasklists = nil
	f.put(mine, false, true)
	c, ck := setup(t, f, true)
	tick(t, c)
	reads := f.reads
	ck.t = ck.t.Add(DefaultListInterval + time.Second)
	tick(t, c)
	if f.reads-reads != 1 { // comments only: an unchanged task needs no read
		t.Fatalf("reads = %d, want 1", f.reads-reads)
	}
	mine.Due = &TimePoint{Timestamp: "1797000000000"}
	mine.UpdatedAt = "2"
	f.put(mine, false, true)
	ck.t = ck.t.Add(20 * time.Second)
	ms := tick(t, c)
	if len(ms) != 1 || !strings.Contains(ms[0].Text, "due: none → 2026-12-11T14:40:00Z") {
		t.Fatalf("due change = %+v", ms)
	}
	if ms[0].Sender.PlatformUserID != "" {
		t.Fatalf("an update's actor is unknown, got %+v", ms[0].Sender)
	}
}

func TestStateSurvivesRestart(t *testing.T) {
	f := newFake()
	f.put(task("t1", "Work", "1", ""), true, false)
	dir := t.TempDir()
	ck := &clock{t: time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)}
	mk := func() *Connector {
		c, err := New(Config{API: f, Tasklists: []string{list}, StatePath: filepath.Join(dir, "s.json"), Now: ck.now})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	tick(t, mk())
	f.put(task("t2", "New", "2", ""), true, false)
	ck.t = ck.t.Add(20 * time.Second)
	if ms := tick(t, mk()); len(ms) != 1 || ms[0].ID != "larktask:task:t2:2" {
		t.Fatalf("after restart = %+v", ms)
	}
}

func TestChatGUID(t *testing.T) {
	if ChatGUID("larktask:abc") != "abc" || ChatGUID("larktask:task:abc:1") != "" || ChatGUID("lark:oc_1") != "" {
		t.Fatal("ChatGUID")
	}
}

// A task given to an agent app is watched wherever it lives, and an agent event
// for it is archived and makes the next tick read it at once.
func TestAgentTasks(t *testing.T) {
	f := newFake()
	c, ck := setup(t, f, false)
	c.cfg.AgentApps = []string{"cli_bot"}
	tick(t, c)
	given := task("ag1", "Pull the churn numbers", "1", "")
	given.Tasklists = nil
	given.Members = []Member{{ID: "cli_bot", Type: "app", Role: "assignee"}, {ID: me, Type: "user", Role: "follower"}}
	f.put(given, false, false)
	ck.t = ck.t.Add(20 * time.Second)
	ms := tick(t, c)
	if len(ms) != 1 || !strings.Contains(string(ms[0].Raw), `"change":"created"`) || !strings.Contains(string(ms[0].Raw), `"assignees":"cli_bot"`) {
		t.Fatalf("given task = %+v", ms)
	}
	// A listing does not drop it (no listed source names it).
	ck.t = ck.t.Add(DefaultListInterval)
	tick(t, c)
	f.comments["ag1"] = []Comment{{ID: "k1", Content: "use net churn", Creator: Member{ID: me}, CreatedAt: "1796970001000", UpdatedAt: "5"}}
	ck.t = ck.t.Add(20 * time.Second)
	if ms := tick(t, c); len(ms) != 1 || ms[0].Text != "use net churn" {
		t.Fatalf("comment on a given task = %+v", ms)
	}
	// The agent status is a field: a change of it is seen.
	f.tasks["ag1"].AgentTaskStatus, f.tasks["ag1"].UpdatedAt = 2, "9"
	f.nseq++
	f.seq["ag1"] = f.nseq
	ck.t = ck.t.Add(20 * time.Second)
	if ms := tick(t, c); len(ms) != 1 || !strings.Contains(string(ms[0].Raw), `"field":"agent_status"`) {
		t.Fatalf("agent status change = %+v", ms)
	}
	// An agent event is archived and the task read in the same tick.
	reads := f.reads
	c.AgentEvent("ev1", "ag1", json.RawMessage(`{"event_types":["task_agent_stop"],"action":"STOP","execution_id":"x1"}`))
	select {
	case <-c.wake:
	default:
		t.Fatal("an agent event does not wake the poller")
	}
	ck.t = ck.t.Add(time.Second)
	ms = tick(t, c)
	if len(ms) == 0 || ms[0].ID != event.MakeID(event.PlatformLarkTask, "agent:ev1") || !strings.Contains(string(ms[0].Raw), `"action":"STOP"`) {
		t.Fatalf("agent event = %+v", ms)
	}
	if f.reads == reads {
		t.Fatal("the task was not read after its agent event")
	}
}
