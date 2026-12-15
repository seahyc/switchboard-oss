package watch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/itchyny/gojq"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// compiled is one watcher ready to run.
type compiled struct {
	name      string
	version   int
	spec      Watcher
	match     *gojq.Code
	transform *gojq.Code
	accounts  *store.Scope
	// strikes counts consecutive overruns (time, memory or size limits); at
	// MaxStrikes the watcher is switched off here and disabled in the store.
	strikes *atomic.Int32
	off     *atomic.Bool
}

// MaxStrikes is how many consecutive overruns disable a watcher.
const MaxStrikes = 3

// Disabled is a watcher the engine switched off: its jq kept overrunning, or
// its stored spec no longer passes the checks. The service persists it.
type Disabled struct {
	Name    string
	Version int
	Reason  string
}

// ModelRef is a model at a version (inline questions have version 0 and the
// watcher's name with a "#jev" suffix).
type ModelRef struct {
	Name    string
	Version int
	Spec    Model
}

// Judge answers a model's question about an event for a subscriber: the
// probability of yes, what it cost, and why it did not run (a budget). It
// returns ErrBudget when the subscriber's budget is spent and any other error
// for a failure worth retrying.
type Judge interface {
	Judge(ctx context.Context, sub string, m ModelRef, view map[string]any) (p float64, costUSD float64, err error)
}

// ErrBudget is a judge's answer when the subscriber's budget is spent: the
// decision becomes a digest with the reason, never a drop.
var ErrBudget = errors.New("budget spent")

// Decision is what a watcher set decided about one event.
type Decision struct {
	Outcome         string
	Watcher         string
	WatcherVersion  int
	Model           string
	ModelVersion    int
	P               *float64
	Reason          string
	Summary         string
	Lane            string
	Specialist      string
	SpecialistModel string
	CostUSD         float64
	LatencyMS       int64
	// Pending is set in a dry run that did not run a model: the outcome is the
	// model's, not known.
	Pending bool
	// Disabled lists watchers this decision switched off.
	Disabled []Disabled
}

// Set is a subscriber's watchers, compiled, in evaluation order, and its models.
type Set struct {
	watchers []compiled
	models   map[string]ModelRef
	// broken lists enabled stored watchers whose spec no longer passes the checks.
	broken []Disabled
}

// Broken lists the enabled watchers LoadSet could not compile; they are off.
func (s *Set) Broken() []Disabled { return s.broken }

// Watchers returns the watcher names in evaluation order.
func (s *Set) Watchers() []string {
	out := make([]string, len(s.watchers))
	for i, w := range s.watchers {
		out[i] = w.name
	}
	return out
}

// Len is how many watchers the set has (enabled or not).
func (s *Set) Len() int { return len(s.watchers) }

// NamedWatcher is a watcher spec with its name and version.
type NamedWatcher struct {
	Name    string
	Version int
	Spec    Watcher
	// broken: the stored spec fails today's checks (it is kept, off).
	broken string
}

func (w NamedWatcher) enabled() bool { return w.Spec.Enabled == nil || *w.Spec.Enabled }

// NewSet compiles watchers and models. A disabled watcher is not compiled and
// never runs. A watcher that fails to compile is an error.
func NewSet(watchers []NamedWatcher, models []ModelRef) (*Set, error) {
	s := &Set{models: map[string]ModelRef{}}
	for _, m := range models {
		s.models[m.Name] = m
	}
	for _, w := range watchers {
		c := compiled{name: w.Name, version: w.Version, spec: w.Spec, strikes: new(atomic.Int32), off: new(atomic.Bool)}
		if w.broken != "" || !w.enabled() {
			c.off.Store(true)
			if w.broken != "" && w.enabled() {
				s.broken = append(s.broken, Disabled{Name: w.Name, Version: w.Version, Reason: w.broken})
			}
			s.watchers = append(s.watchers, c)
			continue
		}
		var err error
		if c.match, err = CompileJQ(w.Spec.Match); err != nil {
			return nil, fmt.Errorf("watcher %s: match: %w", w.Name, err)
		}
		if w.Spec.Transform != "" {
			if c.transform, err = CompileJQ(w.Spec.Transform); err != nil {
				return nil, fmt.Errorf("watcher %s: transform: %w", w.Name, err)
			}
		}
		if len(w.Spec.Accounts) > 0 {
			c.accounts = &store.Scope{Accounts: w.Spec.Accounts}
		}
		s.watchers = append(s.watchers, c)
	}
	sort.SliceStable(s.watchers, func(i, j int) bool {
		if s.watchers[i].spec.Priority != s.watchers[j].spec.Priority {
			return s.watchers[i].spec.Priority < s.watchers[j].spec.Priority
		}
		return s.watchers[i].name < s.watchers[j].name
	})
	return s, nil
}

// LoadSet reads a subscriber's live watchers and models from the store.
func LoadSet(ctx context.Context, st *store.Store, sub string) (*Set, error) {
	ws, err := st.WatchObjects(ctx, sub, store.WatchKindWatcher, false)
	if err != nil {
		return nil, err
	}
	ms, err := st.WatchObjects(ctx, sub, store.WatchKindModel, false)
	if err != nil {
		return nil, err
	}
	var models []ModelRef
	for _, o := range ms {
		m, err := ParseModel(o.Spec, nil)
		if err != nil {
			return nil, fmt.Errorf("model %s v%d: %w", o.Name, o.Version, err)
		}
		models = append(models, ModelRef{Name: o.Name, Version: o.Version, Spec: m})
	}
	var watchers []NamedWatcher
	for _, o := range ws {
		w, err := ParseWatcher(o.Spec, nil)
		if err != nil {
			// Written before today's checks (or by hand): keep it, off, so one
			// bad watcher neither stops the others nor runs.
			var loose Watcher
			if jerr := json.Unmarshal(o.Spec, &loose); jerr != nil {
				return nil, fmt.Errorf("watcher %s v%d: %w", o.Name, o.Version, err)
			}
			watchers = append(watchers, NamedWatcher{Name: o.Name, Version: o.Version, Spec: loose, broken: "fails the checks: " + clip(err.Error(), 200)})
			continue
		}
		watchers = append(watchers, NamedWatcher{Name: o.Name, Version: o.Version, Spec: w})
	}
	return NewSet(watchers, models)
}

// Options steer one evaluation.
type Options struct {
	// Judge runs models; nil leaves decisions that need a model Pending.
	Judge      Judge
	Subscriber string
	Now        time.Time
}

// Decide runs the set over one event view. Watchers are tried in order; the
// first enabled one whose source, accounts and match admit the event decides,
// unless its question (an inline jev, or a model whose answer is "next") sends
// evaluation on. No match is a digest. A match error is noted and skipped. An
// error is returned only for a judge failure worth retrying.
func (s *Set) Decide(ctx context.Context, view map[string]any, o Options) (Decision, error) {
	var notes []string
	var disabled []Disabled
	src, _ := view["source"].(string)
	acct, _ := view["account"].(string)
	var d *Decision
	for i := range s.watchers {
		w := &s.watchers[i]
		if w.off.Load() {
			continue
		}
		if w.spec.Source != "" && w.spec.Source != src {
			continue
		}
		if w.accounts != nil && !w.accounts.AccountAllowed(acct) {
			continue
		}
		v, err := runConfirmed(ctx, w.match, view)
		if s.strike(w, err, &disabled) {
			notes = append(notes, fmt.Sprintf("%s: disabled after %d overruns", w.name, MaxStrikes))
		}
		if err != nil {
			if !errors.Is(err, errNoOutput) {
				notes = append(notes, fmt.Sprintf("%s: match error %s", w.name, clip(err.Error(), 80)))
			}
			continue
		}
		if !truthy(v) {
			continue
		}
		action := w.spec.Action
		var model *ModelRef
		if name, ok := ModelName(action); ok {
			m, found := s.models[name]
			if !found {
				d = &Decision{Outcome: Digest, Watcher: w.name, WatcherVersion: w.version, Reason: "model " + name + " is gone"}
				break
			}
			model = &m
		} else if w.spec.Jev != nil {
			model = &ModelRef{Name: w.name + "#jev", Spec: Model{
				Engine: "jev", Instructions: w.spec.Jev.Instructions, Criteria: w.spec.Jev.Criteria,
				Threshold: w.spec.Jev.Threshold, Above: action, Below: next,
			}}
		}
		if model == nil {
			d = &Decision{Outcome: action, Watcher: w.name, WatcherVersion: w.version}
			break
		}
		dm := Decision{Watcher: w.name, WatcherVersion: w.version, Model: model.Name, ModelVersion: model.Version}
		if o.Judge == nil {
			dm.Pending, dm.Outcome = true, "decide:"+model.Name
			d = &dm
			break
		}
		start := time.Now()
		p, cost, err := o.Judge.Judge(ctx, o.Subscriber, *model, view)
		dm.LatencyMS, dm.CostUSD = time.Since(start).Milliseconds(), cost
		if errors.Is(err, ErrBudget) {
			dm.Outcome, dm.Reason = Digest, "budget: "+strings.TrimPrefix(err.Error(), ErrBudget.Error()+": ")
			d = &dm
			break
		}
		if err != nil {
			return Decision{Watcher: w.name, WatcherVersion: w.version, Model: model.Name, ModelVersion: model.Version, Disabled: disabled}, fmt.Errorf("%s: %w", model.Name, err)
		}
		dm.P = &p
		thr := model.Spec.Threshold
		if thr == 0 {
			thr = DefaultThreshold
		}
		out := model.Spec.Below
		if p >= thr {
			out = model.Spec.Above
		}
		if out == next {
			notes = append(notes, fmt.Sprintf("%s: %s %.2f", w.name, model.Name, p))
			continue
		}
		dm.Outcome = out
		d = &dm
		break
	}
	if d == nil {
		d = &Decision{Outcome: Digest, Reason: "no watcher matched"}
	}
	if d.Outcome == Wake {
		if age, _ := view["age_seconds"].(float64); age > DefaultMaxWakeAge.Seconds() && !s.wakeOld(d.Watcher) {
			d.Outcome, d.Reason = Digest, joinNote(d.Reason, "too old to wake (a backfill or replay)")
		}
	}
	if len(notes) > 0 {
		d.Reason = joinNote(d.Reason, strings.Join(notes, "; "))
	}
	if d.Outcome != Drop && !d.Pending {
		d.Summary = Summarize(view)
		if w := s.byName(d.Watcher); w != nil {
			d.Lane, d.Specialist, d.SpecialistModel = w.spec.Lane, w.spec.Specialist, w.spec.SpecialistModel
			if w.transform != nil {
				v, err := runConfirmed(ctx, w.transform, view)
				if s.strike(w, err, &disabled) {
					d.Reason = joinNote(d.Reason, fmt.Sprintf("%s: disabled after %d overruns", w.name, MaxStrikes))
				}
				switch {
				case err != nil && !errors.Is(err, errNoOutput):
					d.Reason = joinNote(d.Reason, "transform error "+clip(err.Error(), 80))
				case err == nil && truthy(v):
					if str, ok := v.(string); ok {
						d.Summary = clip(str, 3000)
					} else if b, err := json.Marshal(v); err == nil {
						d.Summary = clip(string(b), 3000)
					}
				}
			}
		}
	}
	d.Disabled = disabled
	return *d, nil
}

// runConfirmed runs jq and, when it overran its time or memory, runs it once
// more: a pause of the whole daemon (a GC, a busy host) is not the program's
// fault, and should not count against it.
func runConfirmed(ctx context.Context, code *gojq.Code, view map[string]any) (any, error) {
	v, err := runJQ(ctx, code, view)
	if errors.Is(err, errJQTimeout) || errors.Is(err, errJQMemory) {
		v, err = runJQ(ctx, code, view)
	}
	return v, err
}

// strike counts a jq run against its watcher: an overrun adds a strike, any
// other result clears them. It reports whether this run switched it off.
func (s *Set) strike(w *compiled, err error, disabled *[]Disabled) bool {
	if err == nil || !countsAgainst(err) {
		w.strikes.Store(0)
		return false
	}
	if w.strikes.Add(1) < MaxStrikes || !w.off.CompareAndSwap(false, true) {
		return false
	}
	*disabled = append(*disabled, Disabled{Name: w.name, Version: w.version,
		Reason: fmt.Sprintf("disabled by switchboard: %d runs in a row overran (%s)", MaxStrikes, clip(err.Error(), 120))})
	return true
}

func (s *Set) byName(name string) *compiled {
	for i := range s.watchers {
		if s.watchers[i].name == name {
			return &s.watchers[i]
		}
	}
	return nil
}

func (s *Set) wakeOld(name string) bool {
	w := s.byName(name)
	return w != nil && w.spec.WakeOld
}

func joinNote(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "":
		return a
	}
	return a + "; " + b
}
