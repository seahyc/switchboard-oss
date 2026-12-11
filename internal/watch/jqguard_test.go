package watch

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/store"
)

func allocated() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.TotalAlloc
}

// The reported bombs, and their kin with literal counts, are refused when
// written: quickly and without allocating.
func TestJQBombsRefusedAtCompile(t *testing.T) {
	for _, expr := range []string{
		`("x" * 1000000000)|length>0`,
		`[range(20)]|map("x"*2000000000)`,
		`.text * 1000000000`,
		`1000000000 * .text`,
		`[range(1000000000)]`,
		`[limit(1e9; repeat(.))]`,
		`.a += .a`, // runs its own unchecked +
		`_multiply("x"; 1000000000)`,
		`def _sb_size(f): f; [.,.]`, // may not shadow the guards
	} {
		before, start := allocated(), time.Now()
		if _, err := CompileJQ(expr); err == nil {
			t.Fatalf("%s compiled", expr)
		}
		if d := time.Since(start); d > 200*time.Millisecond {
			t.Fatalf("%s: refusing took %v", expr, d)
		}
		if a := allocated() - before; a > 4<<20 {
			t.Fatalf("%s: refusing allocated %d bytes", expr, a)
		}
	}
}

// What the compile-time check cannot see is stopped while it runs, before one
// step builds something huge: each run stays small and short, and the error
// counts against the watcher.
func TestJQBombsStoppedAtRun(t *testing.T) {
	ctx := context.Background()
	view := map[string]any{"text": "xy", "n": 3.0}
	for _, expr := range []string{
		`(.text * (1000 * 1000000)) | length > 0`,                // repetition, count computed
		`.text as $t | [range(20)] | map($t * (2000 * 1000000))`, // the reported OOM, computed
		`last(limit(40; recurse([., .]))) | tojson | length`,     // 2^40 references, then serialised
		`last(limit(40; recurse({a: ., b: .}))) | tostring`,      // the same with objects
		`reduce range(40) as $i (.text; . + .) | length`,         // doubling concatenation
		`reduce range(40) as $i (.text; "\(.)\(.)") | length`,    // doubling interpolation
		`reduce range(40) as $i ([1]; . + .) | length`,           // doubling arrays
		`reduce range(100) as $i (3; . * .)`,                     // integer squaring
		`reduce range(40) as $i ({}; setpath(["a"]; .) | setpath(["b"]; .a)) | tojson`,
		`.text as $t | [range(100000) | $t * 50000] | length`, // many steps, each allocating
		`def f: f; f`,
	} {
		code, err := CompileJQ(expr)
		if err != nil {
			t.Fatalf("%s: %v", expr, err)
		}
		runtime.GC()
		before, start := allocated(), time.Now()
		_, err = runJQ(ctx, code, view)
		d, a := time.Since(start), allocated()-before
		if err == nil || !countsAgainst(err) {
			t.Fatalf("%s: got %v, want an overrun", expr, err)
		}
		// Generous for a loaded CI host; the unguarded programs take seconds
		// and allocate gigabytes.
		if d > 5*time.Second {
			t.Fatalf("%s: ran %v", expr, d)
		}
		if a > 600<<20 {
			t.Fatalf("%s: allocated %d MB", expr, a>>20)
		}
		t.Logf("%-70s %-50v %v %dMB", expr, err, d.Round(time.Millisecond), a>>20)
	}
}

// Ordinary watcher jq is unchanged by the guards, path expressions included.
func TestJQGuardsKeepOrdinaryJQ(t *testing.T) {
	ctx := context.Background()
	view := map[string]any{"text": "hello there", "n": 3.0, "items": []any{map[string]any{"x": 1.0}, map[string]any{"x": 2.0}}}
	for expr, want := range map[string]string{
		`.text + "!"`:               `"hello there!"`,
		`.n * 2`:                    `6`,
		`"ab" * 2`:                  `"abab"`,
		`[(1,2) * (10,20)]`:         `[10,20,20,40]`,
		`{a: {b: 1}} * {a: {c: 2}}`: `{"a":{"b":1,"c":2}}`,
		`[.items[].x] | add`:        `3`,
		`.items | map(.x * 10)`:     `[10,20]`,
		`del(.items[] | select(.x == 1)) | .items`:      `[{"x":2}]`,
		`(first(.items[]) | .x) |= . + 5 | .items[0].x`: `6`,
		`path(first(.items[]))`:                         `["items",0]`,
		`"\(.text) (\(.n))"`:                            `"hello there (3)"`,
		`@base64 "\(.n)"`:                               `"Mw=="`,
		`.text | test("hello") and (.|length) > 3`:      `true`,
		`to_entries | map(.key) | sort`:                 `["items","n","text"]`,
		`def twice(f): [f, f]; twice(.n)`:               `[3,3]`,
		`[limit(3; repeat(1))]`:                         `[1,1,1]`,
		`.n -= 1 | .n`:                                  `2`,
	} {
		code, err := CompileJQ(expr)
		if err != nil {
			t.Fatalf("%s: %v", expr, err)
		}
		v, err := runJQ(ctx, code, view)
		if err != nil {
			t.Fatalf("%s: %v", expr, err)
		}
		if b, _ := json.Marshal(v); string(b) != want {
			t.Fatalf("%s = %s, want %s", expr, b, want)
		}
	}
}

// A watcher that keeps overrunning is disabled in the store (shown by GET
// /watchers as enabled false, by switchboard, with the reason) and never runs
// again; the others go on.
func TestOverrunningWatcherIsDisabled(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	svc := newService(t, st, map[string]Grant{"bot": scopeOf("gmail:bot")})
	slow := `reduce range(100000) as $i (0; reduce range(100000) as $j (.; . + 1)) > 0`
	if _, err := svc.PutWatcher(ctx, "bot", "bot", "slow", spec(t, Watcher{Priority: 1, Match: slow, Action: Drop}), "", -1); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PutWatcher(ctx, "bot", "bot", "all", spec(t, Watcher{Priority: 2, Match: "true", Action: Wake}), "", -1); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Step(ctx, "bot", 100); err != nil { // positions at the head
		t.Fatal(err)
	}
	for i := 0; i < MaxStrikes+2; i++ {
		add(t, st, msg("gmail:bot", "m"+string(rune('a'+i)), "gmail:bot:t", "a@x", "hi", t0))
		if _, err := svc.Step(ctx, "bot", 100); err != nil {
			t.Fatal(err)
		}
	}
	objs, _ := st.WatchObjects(ctx, "bot", store.WatchKindWatcher, false)
	var slowObj store.WatchObject
	for _, o := range objs {
		if o.Name == "slow" {
			slowObj = o
		}
	}
	var w Watcher
	_ = json.Unmarshal(slowObj.Spec, &w)
	if w.Enabled == nil || *w.Enabled || slowObj.By != DisabledBy || !strings.Contains(slowObj.Note, "overran") || w.Match != slow {
		t.Fatalf("not disabled: %+v", slowObj)
	}
	outs, _ := st.Outcomes(ctx, store.OutcomeQuery{Subscriber: "bot"})
	if len(outs) != MaxStrikes+2 {
		t.Fatalf("outcomes: %d", len(outs))
	}
	for i, o := range outs {
		if o.Outcome != Wake || o.Watcher != "all" {
			t.Fatalf("event %d: %+v", i, o)
		}
		if i >= MaxStrikes && strings.Contains(o.Reason, "slow") {
			t.Fatalf("a disabled watcher ran: %+v", o)
		}
	}
	// Writing it again (enabled) is the subscriber's way back.
	if _, err := svc.PutWatcher(ctx, "bot", "bot", "slow", spec(t, Watcher{Priority: 1, Match: "false", Action: Drop}), "", -1); err != nil {
		t.Fatal(err)
	}
}

// A watcher stored before these checks (a bomb) is disabled when loaded,
// never run, and does not stop the subscriber's other watchers.
func TestStoredBombDisabledOnLoad(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	svc := newService(t, st, map[string]Grant{"bot": scopeOf("gmail:bot")})
	bomb := []byte(`{"match":"(\"x\" * 1000000000)|length>0","action":"wake","priority":1}`)
	if _, err := st.PutWatchObject(ctx, "bot", store.WatchKindWatcher, "bomb", bomb, false, "bot", "create", "", -1); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PutWatcher(ctx, "bot", "bot", "all", spec(t, Watcher{Priority: 2, Match: "true", Action: Digest}), "", -1); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Step(ctx, "bot", 100); err != nil {
		t.Fatal(err)
	}
	add(t, st, msg("gmail:bot", "m1", "gmail:bot:t", "a@x", "hi", t0))
	before := allocated()
	if _, err := svc.Step(ctx, "bot", 100); err != nil {
		t.Fatal(err)
	}
	if a := allocated() - before; a > 100<<20 {
		t.Fatalf("the bomb ran: %d MB", a>>20)
	}
	outs, _ := st.Outcomes(ctx, store.OutcomeQuery{Subscriber: "bot"})
	if len(outs) != 1 || outs[0].Watcher != "all" {
		t.Fatalf("outcomes: %+v", outs)
	}
	cur, _ := svc.current(ctx, "bot", store.WatchKindWatcher, "bomb")
	if !strings.Contains(string(cur.Spec), `"enabled":false`) || cur.By != DisabledBy || !strings.Contains(cur.Note, "string repetition") {
		t.Fatalf("not disabled in the store: %+v", cur)
	}
	// A dry run over the live set still works, the bomb left out.
	set, err := svc.Draft(ctx, "bot", nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.DryRun(ctx, "bot", set, DryRunOptions{Since: t0.Add(-time.Hour)})
	if err != nil || res.Events != 1 || res.ByWatcher["all"][Digest] != 1 {
		t.Fatalf("dry run: %+v %v", res, err)
	}
}

// A program that allocates over many small steps is stopped by its
// allocation budget, before the time limit.
func TestJQAllocationBudget(t *testing.T) {
	oldBudget, oldTimeout := jqAllocBudget, jqTimeout
	jqAllocBudget, jqTimeout = 16<<20, 10*time.Second // only memory can stop it
	t.Cleanup(func() { jqAllocBudget, jqTimeout = oldBudget, oldTimeout })
	start := time.Now()
	code, err := CompileJQ(`.text as $t | [range(100000) | $t * 50000] | length`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runJQ(context.Background(), code, map[string]any{"text": "xy"}); !errors.Is(err, errJQMemory) {
		t.Fatalf("got %v, want the allocation budget", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("stopped only after %v", d)
	}
}
