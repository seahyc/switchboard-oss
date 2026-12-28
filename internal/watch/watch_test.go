package watch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

func openStore(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

var t0 = time.Now().Add(-time.Hour).UTC().Truncate(time.Second)

func msg(account, id, chat, from, text string, at time.Time) event.Message {
	platform, _, _ := strings.Cut(account, ":")
	return event.Message{
		ID: platform + ":" + id, Platform: platform, AccountID: account, ChatID: chat, ChatType: event.ChatDM,
		Sender: event.Sender{PlatformUserID: from, DisplayName: from, Email: from}, TS: at, Kind: event.KindText,
		Text: text, Source: event.SourceLive, IngestedAt: at,
	}
}

func add(t *testing.T, s *store.Store, m event.Message) {
	t.Helper()
	if _, err := s.Append(context.Background(), m, nil); err != nil {
		t.Fatal(err)
	}
}

type fakeJudge struct {
	mu    sync.Mutex
	p     float64
	err   error
	calls int
}

func (f *fakeJudge) Judge(_ context.Context, _ string, _ ModelRef, _ map[string]any) (float64, float64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.p, 0.001, f.err
}

func spec(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func newService(t *testing.T, st *store.Store, grants map[string]Grant) *Service {
	t.Helper()
	b, err := NewBroker(BrokerConfig{Store: st, Grants: grants})
	if err != nil {
		t.Fatal(err)
	}
	return New(Config{Store: st, Broker: b, Backoff: time.Millisecond, Attempts: 3})
}

func scopeOf(accounts ...string) Grant {
	return Grant{Scope: &store.Scope{Accounts: accounts}}
}

// The jq sandbox: no environment, no input, no modules, a time limit.
func TestJQSandbox(t *testing.T) {
	t.Setenv("SECRET_FOR_TEST", "hunter2")
	ctx := context.Background()
	for _, expr := range []string{`$ENV.SECRET_FOR_TEST`, `env.SECRET_FOR_TEST`, `$ENV | length`} {
		code, err := CompileJQ(expr)
		if err != nil {
			t.Fatalf("%s: %v", expr, err)
		}
		v, err := runJQ(ctx, code, map[string]any{})
		if err == nil && v != nil && v != 0 && fmt.Sprint(v) != "0" {
			t.Fatalf("%s leaked %v", expr, v)
		}
	}
	for _, expr := range []string{`import "a" as a; .`, `include "a"; .`} {
		if _, err := CompileJQ(expr); err == nil {
			t.Fatalf("%s compiled", expr)
		}
	}
	if code, err := CompileJQ(`input`); err == nil {
		if _, err := runJQ(ctx, code, map[string]any{}); err == nil {
			t.Fatal("input must fail")
		}
	}
	code, _ := CompileJQ(`def f: f; f`)
	start := time.Now()
	if _, err := runJQ(ctx, code, map[string]any{}); err == nil {
		t.Fatal("a runaway program must stop")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("time limit not applied: %v", time.Since(start))
	}
	if _, err := CompileJQ(strings.Repeat("1+", MaxExpr)); err == nil {
		t.Fatal("over-long expression compiled")
	}
}

func TestDecideOrderFiltersAndInlineJev(t *testing.T) {
	ctx := context.Background()
	f := false
	set, err := NewSet([]NamedWatcher{
		{Name: "b-second", Spec: Watcher{Priority: 20, Match: `.text | test("hello")`, Action: Wake}},
		{Name: "a-off", Spec: Watcher{Priority: 0, Enabled: &f, Match: `true`, Action: Drop}},
		{Name: "a-first", Spec: Watcher{Priority: 10, Source: "gmail", Match: `true`, Action: Digest}},
		{Name: "c-judged", Spec: Watcher{Priority: 30, Match: `true`, Action: Wake, Jev: &InlineJev{Instructions: "important?", Threshold: 0.5}}},
		{Name: "d-acct", Spec: Watcher{Priority: 5, Accounts: []string{"lark:*"}, Match: `true`, Action: Drop}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(set.Watchers(), ","); got != "a-off,d-acct,a-first,b-second,c-judged" {
		t.Fatalf("order %s", got)
	}
	view := func(account, text string) map[string]any {
		return ViewOf(store.FeedEntry{ID: "x", AccountID: account, ChatID: "c", Event: msg(account, "x", "c", "p", text, time.Now())}, time.Now())
	}
	cases := []struct {
		account, text, want, watcher string
		p                            float64
	}{
		{"gmail:me", "hello", Digest, "a-first", 0},     // source filter admits gmail first
		{"telegram:me", "hello", Wake, "b-second", 0},   // not gmail: next
		{"lark:me", "hello", Drop, "d-acct", 0},         // accounts filter
		{"telegram:me", "other", Wake, "c-judged", 0.9}, // judge says yes
		{"telegram:me", "other", Digest, "", 0.1},       // judge says no: next, then no match
	}
	for _, c := range cases {
		j := &fakeJudge{p: c.p}
		d, err := set.Decide(ctx, view(c.account, c.text), Options{Judge: j})
		if err != nil {
			t.Fatal(err)
		}
		if d.Outcome != c.want || d.Watcher != c.watcher {
			t.Fatalf("%s %q: got %s/%s want %s/%s (%s)", c.account, c.text, d.Outcome, d.Watcher, c.want, c.watcher, d.Reason)
		}
	}
	// A judge failure is an error (retried by the runner); a spent budget is a digest.
	_, err = set.Decide(ctx, view("telegram:me", "other"), Options{Judge: &fakeJudge{err: errors.New("503")}})
	if err == nil {
		t.Fatal("judge failure must surface")
	}
	d, err := set.Decide(ctx, view("telegram:me", "other"), Options{Judge: &fakeJudge{err: fmt.Errorf("%w: 500 calls", ErrBudget)}})
	if err != nil || d.Outcome != Digest || !strings.HasPrefix(d.Reason, "budget:") {
		t.Fatalf("budget: %+v %v", d, err)
	}
}

func TestOldEventsNeverWake(t *testing.T) {
	set, _ := NewSet([]NamedWatcher{{Name: "all", Spec: Watcher{Match: "true", Action: Wake}}}, nil)
	old := msg("gmail:me", "x", "c", "p", "hi", time.Now().Add(-72*time.Hour))
	v := ViewOf(store.FeedEntry{ID: old.ID, AccountID: old.AccountID, ChatID: "c", Event: old}, time.Now())
	d, _ := set.Decide(context.Background(), v, Options{})
	if d.Outcome != Digest || !strings.Contains(d.Reason, "too old") {
		t.Fatalf("old event: %+v", d)
	}
	set, _ = NewSet([]NamedWatcher{{Name: "all", Spec: Watcher{Match: "true", Action: Wake, WakeOld: true}}}, nil)
	if d, _ := set.Decide(context.Background(), v, Options{}); d.Outcome != Wake {
		t.Fatalf("wake_old: %+v", d)
	}
}

func TestTransformAndSummary(t *testing.T) {
	set, _ := NewSet([]NamedWatcher{{Name: "w", Spec: Watcher{Match: "true", Action: Wake, Transform: `{from: .actor.name, subject}`}}}, nil)
	m := msg("gmail:me", "x", "c", "Ann", "Lunch?\n\nAre you free", time.Now())
	d, _ := set.Decide(context.Background(), ViewOf(store.FeedEntry{ID: m.ID, AccountID: m.AccountID, ChatID: "c", Event: m}, time.Now()), Options{})
	if d.Summary != `{"from":"Ann","subject":"Lunch?"}` {
		t.Fatalf("summary %q", d.Summary)
	}
}

func TestVersionsRollbackDeleteAudit(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	svc := newService(t, st, map[string]Grant{"bot": scopeOf("*")})
	w1 := spec(t, Watcher{Match: "true", Action: Digest})
	w2 := spec(t, Watcher{Match: "false", Action: Wake})
	if v, err := svc.PutWatcher(ctx, "bot", "bot", "w", w1, "", 0); err != nil || v != 1 {
		t.Fatalf("create: %d %v", v, err)
	}
	if _, err := svc.PutWatcher(ctx, "bot", "bot", "w", w2, "", 0); !errors.Is(err, store.ErrWatchVersion) {
		t.Fatalf("stale expect: %v", err)
	}
	if v, err := svc.PutWatcher(ctx, "bot", "bot", "w", w2, "", 1); err != nil || v != 2 {
		t.Fatalf("update: %d %v", v, err)
	}
	if _, err := svc.PutWatcher(ctx, "bot", "bot", "bad", spec(t, Watcher{Match: "(((", Action: Wake}), "", -1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad jq: %v", err)
	}
	if _, err := svc.PutWatcher(ctx, "bot", "bot", "bad", []byte(`{"match":"true","action":"wake","shell":"rm -rf /"}`), "", -1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown field: %v", err)
	}
	if _, err := svc.PutWatcher(ctx, "bot", "bot", "bad", spec(t, Watcher{Match: "true", Action: "decide:nope"}), "", -1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("missing model: %v", err)
	}
	if v, err := svc.Rollback(ctx, "bot", "admin", store.WatchKindWatcher, "w", 1, ""); err != nil || v != 3 {
		t.Fatalf("rollback: %d %v", v, err)
	}
	objs, _ := st.WatchObjects(ctx, "bot", store.WatchKindWatcher, false)
	if len(objs) != 1 || objs[0].Version != 3 || string(objs[0].Spec) != string(w1) {
		t.Fatalf("after rollback: %+v", objs)
	}
	if _, err := svc.Delete(ctx, "bot", "bot", store.WatchKindWatcher, "w", "", -1); err != nil {
		t.Fatal(err)
	}
	if objs, _ := st.WatchObjects(ctx, "bot", store.WatchKindWatcher, false); len(objs) != 0 {
		t.Fatal("deleted watcher is live")
	}
	vs, _ := st.WatchVersions(ctx, "bot", store.WatchKindWatcher, "w")
	if len(vs) != 4 || !vs[3].Deleted {
		t.Fatalf("versions: %+v", vs)
	}
	audit, _ := st.WatchAuditRows(ctx, "bot", 0, 100)
	var acts []string
	for _, a := range audit {
		acts = append(acts, a.Actor+":"+a.Action)
	}
	if got := strings.Join(acts, ","); got != "bot:create,bot:update,admin:rollback,bot:delete" {
		t.Fatalf("audit: %s", got)
	}
	// Another subscriber's objects are its own.
	if objs, _ := st.WatchObjects(ctx, "other", store.WatchKindWatcher, true); len(objs) != 0 {
		t.Fatal("objects leaked across subscribers")
	}
	// A model in use cannot be deleted.
	if _, err := svc.PutModel(ctx, "bot", "bot", "m", spec(t, Model{Instructions: "important?"}), "", -1); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PutWatcher(ctx, "bot", "bot", "uses", spec(t, Watcher{Match: "true", Action: "decide:m"}), "", -1); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Delete(ctx, "bot", "bot", store.WatchKindModel, "m", "", -1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("delete model in use: %v", err)
	}
}

// The engine sees only the subscriber's scope, starts at the head, decides each
// event once however many accounts in scope saw it, and advances its cursor.
func TestRunnerScopeOnceAndCursor(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	add(t, st, msg("gmail:bot", "before", "gmail:bot:t0", "a@x", "before the watchers", t0))
	svc := newService(t, st, map[string]Grant{"bot": scopeOf("gmail:bot", "gmail:other")})
	if _, err := svc.PutWatcher(ctx, "bot", "bot", "all", spec(t, Watcher{Match: "true", Action: Wake}), "", -1); err != nil {
		t.Fatal(err)
	}
	if n, err := svc.Step(ctx, "bot", 100); err != nil || n != 0 {
		t.Fatalf("first step positions at the head: %d %v", n, err)
	}
	add(t, st, msg("gmail:bot", "m1", "gmail:bot:t1", "a@x", "mine", t0))
	add(t, st, msg("telegram:owner", "m2", "telegram:c", "b", "not in scope", t0))
	// The same email in a second mailbox in scope: one event, two sightings.
	same := msg("gmail:other", "m1", "gmail:other:t9", "a@x", "mine", t0)
	add(t, st, same)
	for i := 0; i < 5; i++ {
		if _, err := svc.Step(ctx, "bot", 100); err != nil {
			t.Fatal(err)
		}
	}
	outs, _ := st.Outcomes(ctx, store.OutcomeQuery{Subscriber: "bot"})
	if len(outs) != 1 || outs[0].EventID != "gmail:m1" || outs[0].Outcome != Wake {
		t.Fatalf("outcomes: %+v", outs)
	}
	if len(outs[0].View) == 0 {
		t.Fatal("a wake carries its event view")
	}
	var v map[string]any
	_ = json.Unmarshal(outs[0].View, &v)
	if _, has := v["event"]; has {
		t.Fatal("outcome view must not carry the canonical event")
	}
	head, _ := st.FeedHead(ctx)
	pos, _, _ := st.WatchCursor(ctx, "bot", engineCursor)
	if pos != head {
		t.Fatalf("cursor %d head %d", pos, head)
	}
	// A subscriber without a grant never runs.
	if _, err := svc.PutWatcher(ctx, "ghost", "admin", "all", spec(t, Watcher{Match: "true", Action: Wake}), "", -1); err != nil {
		t.Fatal(err)
	}
	if n, _ := svc.Step(ctx, "ghost", 100); n != 0 {
		t.Fatal("ungranted subscriber ran")
	}
}

func TestDeadLetterAndReplay(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	j := &fakeJudge{err: errors.New("jev: HTTP 503")}
	svc := newService(t, st, map[string]Grant{"bot": scopeOf("*")})
	testJudge = j
	t.Cleanup(func() { testJudge = nil })
	if _, err := svc.PutModel(ctx, "bot", "bot", "m", spec(t, Model{Instructions: "important?"}), "", -1); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PutWatcher(ctx, "bot", "bot", "ask", spec(t, Watcher{Match: "true", Action: "decide:m"}), "", -1); err != nil {
		t.Fatal(err)
	}
	svc.Step(ctx, "bot", 10)
	add(t, st, msg("gmail:bot", "m1", "gmail:bot:t1", "a@x", "hi", t0))
	if _, err := svc.Step(ctx, "bot", 10); err != nil {
		t.Fatal(err)
	}
	if j.calls != 3 {
		t.Fatalf("attempts: %d", j.calls)
	}
	dl, _ := st.DeadLetters(ctx, "bot", false, 10)
	if len(dl) != 1 || dl[0].EventID != "gmail:m1" || dl[0].Attempts != 3 {
		t.Fatalf("dead letters: %+v", dl)
	}
	outs, _ := st.Outcomes(ctx, store.OutcomeQuery{Subscriber: "bot"})
	if len(outs) != 1 || outs[0].Outcome != Digest || !strings.Contains(outs[0].Reason, "dead-lettered") {
		t.Fatalf("a dead letter still reaches the digest: %+v", outs)
	}
	// Replay while still failing: it stays, attempts counted.
	res, _ := svc.ReplayDeadLetters(ctx, "bot", "bot", nil)
	if len(res) != 1 || res[0].Error == "" {
		t.Fatalf("failing replay: %+v", res)
	}
	j.err, j.p = nil, 0.95
	res, err := svc.ReplayDeadLetters(ctx, "bot", "bot", []int64{dl[0].ID})
	if err != nil || len(res) != 1 || res[0].Outcome != Wake {
		t.Fatalf("replay: %+v %v", res, err)
	}
	if left, _ := st.DeadLetters(ctx, "bot", false, 10); len(left) != 0 {
		t.Fatal("replayed letter still pending")
	}
	outs, _ = st.Outcomes(ctx, store.OutcomeQuery{Subscriber: "bot"})
	if len(outs) != 2 || outs[1].Source != "replay" || outs[1].Outcome != Wake {
		t.Fatalf("replay outcome: %+v", outs)
	}
}

func TestBudgetsAndContextFiles(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "work"), 0o755)
	os.WriteFile(filepath.Join(dir, "work", "priorities.md"), []byte("ship the DD"), 0o644)
	os.WriteFile(filepath.Join(dir, "secret.md"), []byte("not for bots"), 0o644)
	os.Symlink(filepath.Join(dir, "secret.md"), filepath.Join(dir, "work", "link.md"))
	key := filepath.Join(dir, "key")
	os.WriteFile(key, []byte("k-test\n"), 0o600)
	g := Grant{Scope: &store.Scope{Accounts: []string{"*"}}, Budget: Budget{CallsPerDay: 2, CallsPerMinute: 100, USDPerDay: 10}, ContextFiles: []string{"work/*.md"}}
	b, err := NewBroker(BrokerConfig{Store: st, Grants: map[string]Grant{"bot": g}, ContextDir: dir, JevKeyFile: key, JevURL: "http://127.0.0.1:1/never"})
	if err != nil {
		t.Fatal(err)
	}
	if g.AllowsFile("secret.md") || !g.AllowsFile("work/priorities.md") || g.AllowsFile("work/../secret.md") {
		t.Fatal("allow list")
	}
	if _, err := ParseModel(spec(t, Model{Instructions: "q", Recipe: Recipe{Files: []string{"secret.md"}}}), g.AllowsFile); err == nil {
		t.Fatal("a model may not name a file outside the allow list")
	}
	state, err := b.State(ctx, "bot", Recipe{Files: []string{"work/priorities.md", "work/link.md"}, BotContext: true}, map[string]any{"text": "x"})
	if err != nil {
		t.Fatal(err)
	}
	files := state["context_files"].(map[string]string)
	if files["work/priorities.md"] != "ship the DD" || !strings.Contains(files["work/link.md"], "outside") {
		t.Fatalf("files: %v", files)
	}
	if _, err := b.State(ctx, "nobody", Recipe{}, map[string]any{}); err == nil {
		t.Fatal("a subscriber with no grant has no scope")
	}
	// Two calls a day: a failed call is not counted, and after two answered
	// calls the third is refused as a budget, without a call.
	m := ModelRef{Name: "m", Spec: Model{Instructions: "q"}}
	for i := 0; i < 3; i++ {
		if _, _, err := b.Judge(ctx, "bot", m, map[string]any{}); err == nil || errors.Is(err, ErrBudget) {
			t.Fatalf("call %d: %v (the URL fails, but the budget allows it)", i, err)
		}
	}
	if _, _, err := st.AddWatchUsage(ctx, "bot", time.Now().UTC().Format("2006-01-02"), 2, 0); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.Judge(ctx, "bot", m, map[string]any{}); !errors.Is(err, ErrBudget) {
		t.Fatalf("third call: %v", err)
	}
	// A key file others can read is refused.
	os.Chmod(key, 0o644)
	if _, err := NewBroker(BrokerConfig{Store: st, JevKeyFile: key}); err == nil {
		t.Fatal("world-readable key accepted")
	}
}

func TestDryRunComparesWithoutWriting(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	svc := newService(t, st, map[string]Grant{"bot": scopeOf("gmail:*")})
	svc.PutWatcher(ctx, "bot", "bot", "all", spec(t, Watcher{Match: "true", Action: Wake}), "", -1)
	svc.Step(ctx, "bot", 100)
	for i := 0; i < 6; i++ {
		add(t, st, msg("gmail:bot", fmt.Sprintf("m%d", i), "gmail:bot:t", "a@x", fmt.Sprintf("n%d", i), t0))
	}
	add(t, st, msg("telegram:me", "tg", "telegram:c", "b", "out of scope", t0))
	for i := 0; i < 3; i++ {
		svc.Step(ctx, "bot", 100)
	}
	before, _ := st.Outcomes(ctx, store.OutcomeQuery{Subscriber: "bot"})
	draft, err := svc.Draft(ctx, "bot", map[string]json.RawMessage{
		"evens": spec(t, Watcher{Priority: -1, Match: `.subject | test("n[024]")`, Action: Drop}),
	}, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.DryRun(ctx, "bot", draft, DryRunOptions{Since: time.Now().Add(-time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if res.Events != 6 || res.Counts[Drop] != 3 || res.Counts[Wake] != 3 || res.Compared != 6 || len(res.Changed) != 3 {
		t.Fatalf("dry run: %+v", res)
	}
	after, _ := st.Outcomes(ctx, store.OutcomeQuery{Subscriber: "bot"})
	if len(after) != len(before) {
		t.Fatal("a dry run recorded outcomes")
	}
	if objs, _ := st.WatchObjects(ctx, "bot", store.WatchKindWatcher, false); len(objs) != 1 {
		t.Fatal("a dry run saved a watcher")
	}
}

func TestDryRunOfChosenIDs(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	svc := newService(t, st, map[string]Grant{"bot": scopeOf("gmail:*")})
	old := t0.Add(-30 * 24 * time.Hour) // far outside any since window
	for i := 0; i < 4; i++ {
		add(t, st, msg("gmail:bot", fmt.Sprintf("m%d", i), "gmail:bot:t", "a@x", fmt.Sprintf("n%d", i), old))
	}
	add(t, st, msg("telegram:me", "tg", "telegram:c", "b", "out of scope", old))
	draft, err := svc.Draft(ctx, "bot", map[string]json.RawMessage{
		"n1":   spec(t, Watcher{Match: `.subject | test("n1")`, Action: Wake}),
		"rest": spec(t, Watcher{Priority: 10, Match: "true", Action: Drop}),
	}, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"gmail:m1", "gmail:m2", "telegram:tg", "gmail:absent"}
	res, err := svc.DryRun(ctx, "bot", draft, DryRunOptions{Since: time.Now(), IDs: ids})
	if err != nil {
		t.Fatal(err)
	}
	// m1 matches the wake watcher but is too old to wake: it digests, as in a replay.
	if res.Events != 2 || res.ByWatcher["n1"][Digest] != 1 || res.Counts[Drop] != 1 || len(res.Missing) != 2 {
		t.Fatalf("ids dry run: %+v", res)
	}
	if _, err := svc.DryRun(ctx, "bot", draft, DryRunOptions{IDs: make([]string, 201)}); err == nil {
		t.Fatal("more than 200 ids must be refused")
	}
}

func TestMissingJevKeyRunsWithoutModels(t *testing.T) {
	st := openStore(t)
	b, err := NewBroker(BrokerConfig{Store: st, JevKeyFile: filepath.Join(t.TempDir(), "absent.key")})
	if err != nil {
		t.Fatalf("a key not provisioned yet must not stop the daemon: %v", err)
	}
	if b.Ready() {
		t.Fatal("no key: models must not be ready")
	}
}

func TestMailClassInView(t *testing.T) {
	m := msg("gmail:me", "x", "c", "p", "Sale\n\n50% off", time.Now())
	m.Platform = event.PlatformGmail
	m.Sender.Email = "deals@shop.example"
	m.Raw = json.RawMessage(`{"labelIds":["CATEGORY_PROMOTIONS"],"payload":{"headers":[{"name":"List-Unsubscribe","value":"<mailto:u@x>"}]}}`)
	set, _ := NewSet([]NamedWatcher{
		{Name: "bulk", Spec: Watcher{Match: `.mail.bulk`, Action: Drop}},
		{Name: "people", Spec: Watcher{Match: `.mail.kind == "person"`, Action: Wake}},
	}, nil)
	v := ViewOf(store.FeedEntry{ID: m.ID, AccountID: m.AccountID, ChatID: "c", Event: m}, time.Now())
	if d, _ := set.Decide(context.Background(), v, Options{}); d.Outcome != Drop || d.Watcher != "bulk" {
		t.Fatalf("promotion: %+v", d)
	}
	m.Sender.Email, m.Raw = "ann@example.com", json.RawMessage(`{"labelIds":["CATEGORY_PERSONAL"]}`)
	v = ViewOf(store.FeedEntry{ID: m.ID, AccountID: m.AccountID, ChatID: "c", Event: m}, time.Now())
	if d, _ := set.Decide(context.Background(), v, Options{}); d.Outcome != Wake {
		t.Fatalf("person: %+v", d)
	}
	if _, ok := ViewOf(store.FeedEntry{Event: msg("telegram:me", "y", "c", "p", "hi", time.Now())}, time.Now())["mail"]; ok {
		t.Fatal("chat event has .mail")
	}
}

// A watcher's subagent (and its model) is the subscriber's: checked for shape, carried on each outcome like the lane.
func TestSubagentRidesOnOutcomes(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	svc := newService(t, st, map[string]Grant{"bot": scopeOf("gmail:bot")})
	for _, bad := range []Watcher{
		{Match: "true", Action: Wake, Subagent: "has space"},
		{Match: "true", Action: Wake, SubagentModel: "opus"},
		{Match: "true", Action: Wake, Subagent: "checks", SubagentModel: "a/b"},
	} {
		if _, err := svc.PutWatcher(ctx, "bot", "bot", "bad", spec(t, bad), "", -1); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
	w := Watcher{Match: "true", Action: Wake, Subagent: "release-checks", SubagentModel: "opus", Lane: "checks"}
	if _, err := svc.PutWatcher(ctx, "bot", "bot", "to-subagent", spec(t, w), "", -1); err != nil {
		t.Fatal(err)
	}
	objs, err := st.WatchObjects(ctx, "bot", store.WatchKindWatcher, false)
	if err != nil || len(objs) != 1 || !strings.Contains(string(objs[0].Spec), `"subagent":"release-checks"`) || !strings.Contains(string(objs[0].Spec), `"subagent_model":"opus"`) {
		t.Fatalf("stored: %+v %v", objs, err)
	}
	if _, err := svc.Step(ctx, "bot", 100); err != nil {
		t.Fatal(err)
	}
	add(t, st, msg("gmail:bot", "r1", "gmail:bot:t1", "a@x", "a card moved", t0))
	for i := 0; i < 3; i++ {
		if _, err := svc.Step(ctx, "bot", 100); err != nil {
			t.Fatal(err)
		}
	}
	outs, _ := st.Outcomes(ctx, store.OutcomeQuery{Subscriber: "bot"})
	if len(outs) != 1 || outs[0].Subagent != "release-checks" || outs[0].SubagentModel != "opus" || outs[0].Lane != "checks" {
		t.Fatalf("outcomes: %+v", outs)
	}
	b, _ := json.Marshal(outs[0])
	if !strings.Contains(string(b), `"subagent":"release-checks","subagent_model":"opus"`) || strings.Contains(string(b), `"role`) {
		t.Fatalf("json: %s", b)
	}
	// A dry run shows where the wake would go, as the outcome does.
	draft, err := svc.Draft(ctx, "bot", nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.DryRun(ctx, "bot", draft, DryRunOptions{Since: time.Now(), IDs: []string{"gmail:r1"}})
	if err != nil {
		t.Fatal(err)
	}
	if s := res.Samples[Wake]; len(s) != 1 || s[0].Subagent != "release-checks" || s[0].SubagentModel != "opus" || s[0].Lane != "checks" {
		t.Fatalf("dry run samples: %+v", res.Samples)
	}
}

// The earlier names of the subagent keys (role and role_model until Dec 2026, then specialist and specialist_model)
// are refused with the name to use, not silently dropped.
func TestEarlierSubagentKeysAreRefused(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	svc := newService(t, st, map[string]Grant{"bot": scopeOf("gmail:bot")})
	for old, want := range map[string]string{
		`{"match":"true","action":"wake","role":"release-checks"}`:                                 "role: renamed to subagent",
		`{"match":"true","action":"wake","subagent":"release-checks","role_model":"opus"}`:         "role_model: renamed to subagent_model",
		`{"match":"true","action":"wake","specialist":"release-checks"}`:                           "specialist: renamed to subagent",
		`{"match":"true","action":"wake","subagent":"release-checks","specialist_model":"opus"}`:   "specialist_model: renamed to subagent_model",
		`{"match":"true","action":"wake","specialist":"release-checks","specialist_model":"opus"}`: "renamed to subagent",
	} {
		_, err := svc.PutWatcher(ctx, "bot", "bot", "old-keys", []byte(old), "", -1)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: %v, want %q", old, err, want)
		}
	}
	if objs, _ := st.WatchObjects(ctx, "bot", store.WatchKindWatcher, true); len(objs) != 0 {
		t.Fatalf("stored: %+v", objs)
	}
}

// A wake for a message a session holds waits: the holder's answer makes it a
// digest, a pass makes it the wake it was.
func TestHeldWakeWaitsForTheHolder(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	b, err := NewBroker(BrokerConfig{Store: st, Grants: map[string]Grant{"bot": scopeOf("gmail:bot")}})
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	states := map[string]string{"gmail:held": "waiting", "gmail:answered": "waiting"}
	svc := New(Config{Store: st, Broker: b, Backoff: time.Millisecond, Attempts: 1, Holder: func(_ context.Context, m event.Message) string {
		mu.Lock()
		defer mu.Unlock()
		return states[m.ID]
	}})
	if _, err := svc.PutWatcher(ctx, "bot", "bot", "all", spec(t, Watcher{Match: "true", Action: Wake}), "", -1); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Step(ctx, "bot", 100); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	for _, id := range []string{"held", "answered", "free"} {
		add(t, st, msg("gmail:bot", id, "gmail:bot:t", "a@x", id, now))
	}
	if _, err := svc.Step(ctx, "bot", 100); err != nil {
		t.Fatal(err)
	}
	outcomes := func() map[string]string {
		outs, _ := st.Outcomes(ctx, store.OutcomeQuery{Subscriber: "bot"})
		got := map[string]string{}
		for _, o := range outs {
			got[o.EventID] = o.Outcome
		}
		return got
	}
	if got := outcomes(); len(got) != 1 || got["gmail:free"] != Wake {
		t.Fatalf("before: %v", got)
	}
	svc.releaseHeld(ctx)
	if got := outcomes(); len(got) != 1 {
		t.Fatalf("still waiting: %v", got)
	}
	mu.Lock()
	states["gmail:held"], states["gmail:answered"] = "", "answered"
	mu.Unlock()
	svc.releaseHeld(ctx)
	svc.releaseHeld(ctx)
	if got := outcomes(); len(got) != 3 || got["gmail:held"] != Wake || got["gmail:answered"] != Digest {
		t.Fatalf("after: %v", got)
	}
}

// Ask sends several typed questions in one call, and the call is counted at
// the tokens the judge reports. A call that fails without an answer is not
// counted against the caps; only a malformed or oversized request is refused
// for good. Today's usage from before tokens were counted is counted again at
// the estimate, once.
func TestAskCountsTokensAndFailures(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	day := time.Now().UTC().Format("2006-01-02")
	if _, _, err := st.AddWatchUsage(ctx, "bot", day, 100, 0.2); err != nil { // 100 calls at the old $0.002
		t.Fatal(err)
	}
	status := 200
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&got)
		if status != 200 {
			w.WriteHeader(status)
			return
		}
		io.WriteString(w, `{"answers":{"yes":{"type":"noul","noul":0.8},"day":{"type":"choice","choice":"tomorrow","confidence":0.9,
			"probabilities":{"tomorrow":0.9,"none":0.1}}},"usage":{"input_tokens":1000}}`)
	}))
	defer srv.Close()
	key := filepath.Join(t.TempDir(), "key")
	os.WriteFile(key, []byte("k-test"), 0o600)
	g := Grant{Scope: &store.Scope{Accounts: []string{"*"}}, Budget: Budget{CallsPerMinute: 2, CallsPerDay: 1000, USDPerDay: 0.01}}
	b, err := NewBroker(BrokerConfig{Store: st, Grants: map[string]Grant{"bot": g}, JevKeyFile: key, JevURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, cost, _ := st.WatchUsage(ctx, "bot", day); cost > 0.006 {
		t.Fatalf("old charges still count $%v today", cost)
	}
	if _, err := NewBroker(BrokerConfig{Store: st, Grants: map[string]Grant{"bot": g}, JevKeyFile: key, JevURL: srv.URL}); err != nil {
		t.Fatal(err)
	}
	ask := func() (map[string]Answer, float64, error) {
		return b.Ask(ctx, "bot", "", Recipe{}, map[string]any{"text": "x"}, map[string]Question{
			"yes": {Instructions: "q", Criteria: &Criteria{True: "t", False: "f"}},
			"day": {Instructions: "when", Options: map[string]string{"tomorrow": "Tomorrow", "none": "Not stated"}},
		})
	}
	a, cost, err := ask()
	if err != nil || a["yes"].P != 0.8 || a["day"].Choice != "tomorrow" || a["day"].Confidence != 0.9 {
		t.Fatalf("answers %+v, %v", a, err)
	}
	qs := got["questions"].(map[string]any)
	if qs["day"].(map[string]any)["type"] != "choice" || qs["yes"].(map[string]any)["type"] != "noul" {
		t.Fatalf("request: %v", qs)
	}
	if cost < 0.0000419 || cost > 0.0000421 {
		t.Fatalf("a thousand tokens counted as $%v", cost)
	}
	calls, _, _ := st.WatchUsage(ctx, "bot", day)
	for _, code := range []int{401, 402, 429, 503, 401, 503} { // more failures than the minute's cap of 2
		status = code
		if _, _, err := ask(); err == nil || errors.Is(err, ErrRejected) || errors.Is(err, ErrBudget) {
			t.Fatalf("HTTP %d: %v", code, err)
		}
	}
	if after, _, _ := st.WatchUsage(ctx, "bot", day); after != calls {
		t.Fatalf("failed calls counted: %d → %d", calls, after)
	}
	for _, code := range []int{400, 413, 422} {
		status = code
		if _, _, err := ask(); !errors.Is(err, ErrRejected) {
			t.Fatalf("HTTP %d not refused for good: %v", code, err)
		}
	}
}
