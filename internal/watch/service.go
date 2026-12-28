package watch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// engineCursor is the engine's position in each subscriber's feed.
const engineCursor = "engine"

// Config configures the watch service.
type Config struct {
	Store  *store.Store
	Broker *Broker
	Logger *slog.Logger
	// Attempts is how often a decision is tried before its event goes to the
	// dead-letter queue (default 3); Backoff the first wait, doubling (default 2s).
	Attempts int
	Backoff  time.Duration
	// Poll is how often the engine looks for work when nothing signals it (default 30s).
	Poll time.Duration
	Now  func() time.Time
	// Holder says whether a session holds the event's conversation
	// (docs/CONVERSATIONS.md): "waiting" while it may still answer, "answered"
	// once it did, "" when the runtime answers. A watcher's wake for a waiting
	// event is kept back until the holder answers it (a digest) or passes it
	// (the wake). Nil: never held.
	Holder func(ctx context.Context, m event.Message) string
}

// Service runs every subscriber's watchers over its scoped feed and manages
// watchers, models, outcomes and the dead-letter queue.
type Service struct {
	cfg Config
	st  *store.Store
	log *slog.Logger

	mu   sync.Mutex
	sets map[string]*Set // compiled, by subscriber; dropped on change
	kick chan struct{}
}

// New builds the service.
func New(cfg Config) *Service {
	if cfg.Attempts <= 0 {
		cfg.Attempts = 3
	}
	if cfg.Backoff <= 0 {
		cfg.Backoff = 2 * time.Second
	}
	if cfg.Poll <= 0 {
		cfg.Poll = 30 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Service{cfg: cfg, st: cfg.Store, log: cfg.Logger, sets: map[string]*Set{}, kick: make(chan struct{}, 1)}
}

// Broker returns the service's broker.
func (s *Service) Broker() *Broker { return s.cfg.Broker }

// Grant returns a subscriber's grant (scope, budget, context files).
func (s *Service) Grant(sub string) (Grant, bool) {
	if s.cfg.Broker == nil {
		return Grant{}, false
	}
	return s.cfg.Broker.Grant(sub)
}

func (s *Service) set(ctx context.Context, sub string) (*Set, error) {
	s.mu.Lock()
	set := s.sets[sub]
	s.mu.Unlock()
	if set != nil {
		return set, nil
	}
	set, err := LoadSet(ctx, s.st, sub)
	if err != nil {
		return nil, err
	}
	// A stored watcher that fails today's checks is off in this set; record
	// that in the store so the subscriber sees it.
	s.persistDisabled(ctx, sub, set.Broken())
	s.mu.Lock()
	s.sets[sub] = set
	s.mu.Unlock()
	return set, nil
}

func (s *Service) changed(sub string) {
	s.mu.Lock()
	delete(s.sets, sub)
	s.mu.Unlock()
	s.Kick()
}

// DisabledBy is the actor recorded when the engine disables a watcher.
const DisabledBy = "switchboard"

// persistDisabled writes a new version of each watcher with enabled set to
// false and the reason as its note, unless it changed since. GET /watchers
// then shows it disabled, by switchboard, and why.
func (s *Service) persistDisabled(ctx context.Context, sub string, ds []Disabled) {
	for _, d := range ds {
		cur, err := s.current(ctx, sub, store.WatchKindWatcher, d.Name)
		if err != nil || cur.Deleted || cur.Version != d.Version {
			continue
		}
		var spec map[string]any
		if err := json.Unmarshal(cur.Spec, &spec); err != nil {
			continue
		}
		spec["enabled"] = false
		b, _ := json.Marshal(spec)
		if _, err := s.st.PutWatchObject(ctx, sub, store.WatchKindWatcher, d.Name, b, false, DisabledBy, "disable", d.Reason, d.Version); err != nil {
			if !errors.Is(err, store.ErrWatchVersion) {
				s.log.Warn("watch: disable", "subscriber", sub, "watcher", d.Name, "err", err)
			}
			continue
		}
		s.log.Warn("watch: watcher disabled", "subscriber", sub, "watcher", d.Name, "reason", d.Reason)
	}
}

// Kick asks the engine to look for work now.
func (s *Service) Kick() {
	select {
	case s.kick <- struct{}{}:
	default:
	}
}

// Run processes every subscriber's feed until ctx ends.
func (s *Service) Run(ctx context.Context) {
	for {
		changed := s.st.FeedChanged()
		busy := false
		subs, err := s.st.WatchSubscribers(ctx)
		if err != nil {
			s.log.Warn("watch: subscribers", "err", err)
		}
		for _, sub := range subs {
			n, err := s.Step(ctx, sub, 200)
			if err != nil && ctx.Err() == nil {
				s.log.Warn("watch: step", "subscriber", sub, "err", err)
			}
			if n > 0 {
				busy = true
			}
		}
		s.releaseHeld(ctx)
		if busy {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
		case <-s.kick:
		case <-time.After(s.cfg.Poll):
		}
	}
}

// Step decides up to limit feed entries for one subscriber and advances its
// engine cursor past them. It returns how many entries it read. A subscriber
// with no grant (not in the subscribers file) is skipped: its watchers have
// no scope to run in.
func (s *Service) Step(ctx context.Context, sub string, limit int) (int, error) {
	g, ok := s.Grant(sub)
	if !ok || g.Scope == nil {
		return 0, nil
	}
	set, err := s.set(ctx, sub)
	if err != nil {
		return 0, err
	}
	pos, ok, err := s.st.WatchCursor(ctx, sub, engineCursor)
	if err != nil {
		return 0, err
	}
	if !ok {
		// A new subscriber starts at the head: watchers decide what arrives from now.
		head, err := s.st.FeedHead(ctx)
		if err != nil {
			return 0, err
		}
		return 0, s.st.SetWatchCursor(ctx, sub, engineCursor, head)
	}
	page, err := s.st.FeedWith(ctx, pos, limit, g.Scope, store.FeedOpts{KeepRaw: true})
	if err != nil {
		return 0, err
	}
	for _, e := range page.Entries {
		if err := s.decideLive(ctx, sub, set, e); err != nil {
			return 0, err // the cursor stays: this page is read again
		}
	}
	if page.Next != pos {
		if err := s.st.SetWatchCursor(ctx, sub, engineCursor, page.Next); err != nil {
			return 0, err
		}
	}
	return len(page.Entries), nil
}

// decideLive decides one entry, retrying a failing judge with backoff and
// filing the event in the dead-letter queue when it keeps failing. An event
// is decided once per subscriber, whichever account it was seen through first.
func (s *Service) decideLive(ctx context.Context, sub string, set *Set, e store.FeedEntry) error {
	done, err := s.st.HasLiveOutcome(ctx, sub, e.ID)
	if err != nil || done {
		return err
	}
	view := ViewOf(e, s.cfg.Now())
	var d Decision
	var lastErr error
	var disabled []Disabled
	defer func() {
		if len(disabled) > 0 {
			s.persistDisabled(context.WithoutCancel(ctx), sub, disabled)
			s.changed(sub)
		}
	}()
	wait := s.cfg.Backoff
	for attempt := 1; attempt <= s.cfg.Attempts; attempt++ {
		d, lastErr = set.Decide(ctx, view, Options{Judge: s.judge(), Subscriber: sub, Now: s.cfg.Now()})
		disabled = append(disabled, d.Disabled...)
		if lastErr == nil {
			break
		}
		if attempt < s.cfg.Attempts {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(wait):
			}
			wait *= 2
		}
	}
	if lastErr != nil {
		id, err := s.st.AddDeadLetter(ctx, store.DeadLetter{Subscriber: sub, Seq: e.Seq, EventID: e.ID, AccountID: e.AccountID, ChatID: e.ChatID, Watcher: d.Watcher, Error: lastErr.Error(), Attempts: s.cfg.Attempts})
		if err != nil {
			return err
		}
		s.log.Warn("watch: dead-lettered", "subscriber", sub, "event", e.ID, "err", lastErr)
		// Never lost: it goes to the digest, and a replay decides it again.
		d = Decision{Outcome: Digest, Watcher: d.Watcher, WatcherVersion: d.WatcherVersion, Model: d.Model, ModelVersion: d.ModelVersion,
			Reason: fmt.Sprintf("dead-lettered (#%d): %s", id, clip(lastErr.Error(), 120)), Summary: Summarize(view)}
	}
	if d.Outcome == Wake && s.cfg.Holder != nil && s.cfg.Holder(ctx, e.Event) == "waiting" {
		o, err := s.outcome(sub, "live", e, view, d)
		if err != nil {
			return err
		}
		s.log.Info("watch: wake kept back, a session holds the conversation", "subscriber", sub, "event", e.ID)
		return s.st.HoldOutcome(ctx, o)
	}
	_, _, err = s.record(ctx, sub, "live", e, view, d)
	return err
}

// releaseHeld records the wakes kept back for events a session held, once
// it has answered (a digest) or passed them (the wake).
func (s *Service) releaseHeld(ctx context.Context) {
	if s.cfg.Holder == nil {
		return
	}
	held, err := s.st.HeldOutcomes(ctx)
	if err != nil {
		s.log.Warn("watch: held wakes", "err", err)
		return
	}
	for _, o := range held {
		m, ok, err := s.st.MessageByID(ctx, o.EventID)
		if err != nil {
			continue
		}
		state := ""
		if ok {
			state = s.cfg.Holder(ctx, m)
		}
		if state == "waiting" {
			continue
		}
		if state == "answered" {
			o.Outcome, o.Reason = Digest, joinNote(o.Reason, "answered by the session that held the conversation")
		} else {
			o.Reason = joinNote(o.Reason, "passed back by the session that held the conversation")
		}
		if _, _, err := s.st.RecordOutcome(ctx, o); err != nil {
			s.log.Warn("watch: held wake", "event", o.EventID, "err", err)
			continue
		}
		if err := s.st.DropHeldOutcome(ctx, o.Subscriber, o.EventID); err != nil {
			s.log.Warn("watch: held wake", "event", o.EventID, "err", err)
		}
	}
}

// testJudge replaces the broker in tests.
var testJudge Judge

func (s *Service) judge() Judge {
	if testJudge != nil {
		return testJudge
	}
	if s.cfg.Broker == nil {
		return nil
	}
	return s.cfg.Broker
}

func (s *Service) record(ctx context.Context, sub, source string, e store.FeedEntry, view map[string]any, d Decision) (int64, bool, error) {
	o, err := s.outcome(sub, source, e, view, d)
	if err != nil {
		return 0, false, err
	}
	return s.st.RecordOutcome(ctx, o)
}

func (s *Service) outcome(sub, source string, e store.FeedEntry, view map[string]any, d Decision) (store.Outcome, error) {
	o := store.Outcome{
		Subscriber: sub, Source: source, Seq: e.Seq, EventID: e.ID, AccountID: e.AccountID, ChatID: e.ChatID,
		Watcher: d.Watcher, WatcherVersion: d.WatcherVersion, Model: d.Model, ModelVersion: d.ModelVersion,
		Outcome: d.Outcome, Reason: d.Reason, P: d.P, Summary: d.Summary, Lane: d.Lane, Subagent: d.Subagent, SubagentModel: d.SubagentModel, CostUSD: d.CostUSD, LatencyMS: d.LatencyMS,
	}
	if d.Outcome != Drop {
		delete(view, "event") // the canonical event is one /message call away
		b, _ := json.Marshal(view)
		o.View = b
	}
	return o, nil
}

// ---- objects ----

// ErrInvalid wraps a spec that does not pass its checks.
var ErrInvalid = errors.New("invalid")

// PutWatcher writes a new version of a subscriber's watcher. expect is the
// version the writer read (-1: any).
func (s *Service) PutWatcher(ctx context.Context, sub, actor, name string, spec []byte, note string, expect int) (int, error) {
	if !store.ValidWatchName(name) {
		return 0, fmt.Errorf("%w: name: 1-64 letters, digits, '.', '_' or '-'", ErrInvalid)
	}
	models, err := s.liveNames(ctx, sub, store.WatchKindModel)
	if err != nil {
		return 0, err
	}
	w, err := ParseWatcher(spec, models)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	ws, err := s.liveNames(ctx, sub, store.WatchKindWatcher)
	if err != nil {
		return 0, err
	}
	if !ws[name] && len(ws) >= MaxWatchers {
		return 0, fmt.Errorf("%w: at most %d watchers", ErrInvalid, MaxWatchers)
	}
	clean, _ := json.Marshal(w)
	action := "update"
	if !ws[name] {
		action = "create"
	}
	v, err := s.st.PutWatchObject(ctx, sub, store.WatchKindWatcher, name, clean, false, actor, action, note, expect)
	if err == nil {
		s.changed(sub)
	}
	return v, err
}

// PutModel writes a new version of a subscriber's decision model.
func (s *Service) PutModel(ctx context.Context, sub, actor, name string, spec []byte, note string, expect int) (int, error) {
	if !store.ValidWatchName(name) {
		return 0, fmt.Errorf("%w: name: 1-64 letters, digits, '.', '_' or '-'", ErrInvalid)
	}
	g, _ := s.Grant(sub)
	m, err := ParseModel(spec, g.AllowsFile)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	ms, err := s.liveNames(ctx, sub, store.WatchKindModel)
	if err != nil {
		return 0, err
	}
	clean, _ := json.Marshal(m)
	action := "update"
	if !ms[name] {
		action = "create"
	}
	v, err := s.st.PutWatchObject(ctx, sub, store.WatchKindModel, name, clean, false, actor, action, note, expect)
	if err == nil {
		s.changed(sub)
	}
	return v, err
}

// Delete marks an object deleted (a version of its own; rollback restores it).
// A model a live watcher decides with cannot be deleted.
func (s *Service) Delete(ctx context.Context, sub, actor, kind, name, note string, expect int) (int, error) {
	cur, err := s.current(ctx, sub, kind, name)
	if err != nil {
		return 0, err
	}
	if cur.Deleted {
		return 0, fmt.Errorf("%w: %s %s is already deleted", ErrInvalid, kind, name)
	}
	if kind == store.WatchKindModel {
		ws, err := s.st.WatchObjects(ctx, sub, store.WatchKindWatcher, false)
		if err != nil {
			return 0, err
		}
		for _, w := range ws {
			var spec Watcher
			if json.Unmarshal(w.Spec, &spec) == nil && spec.Action == "decide:"+name {
				return 0, fmt.Errorf("%w: watcher %s decides with model %s", ErrInvalid, w.Name, name)
			}
		}
	}
	v, err := s.st.PutWatchObject(ctx, sub, kind, name, cur.Spec, true, actor, "delete", note, expect)
	if err == nil {
		s.changed(sub)
	}
	return v, err
}

// Rollback makes an old version current again, as a new version.
func (s *Service) Rollback(ctx context.Context, sub, actor, kind, name string, to int, note string) (int, error) {
	old, err := s.st.WatchVersion(ctx, sub, kind, name, to)
	if err != nil {
		return 0, err
	}
	if !old.Deleted {
		// Check it again against today's models and allow lists.
		switch kind {
		case store.WatchKindWatcher:
			models, err := s.liveNames(ctx, sub, store.WatchKindModel)
			if err != nil {
				return 0, err
			}
			if _, err := ParseWatcher(old.Spec, models); err != nil {
				return 0, fmt.Errorf("%w: version %d: %v", ErrInvalid, to, err)
			}
		case store.WatchKindModel:
			g, _ := s.Grant(sub)
			if _, err := ParseModel(old.Spec, g.AllowsFile); err != nil {
				return 0, fmt.Errorf("%w: version %d: %v", ErrInvalid, to, err)
			}
		}
	}
	if note == "" {
		note = fmt.Sprintf("rollback to v%d", to)
	}
	v, err := s.st.PutWatchObject(ctx, sub, kind, name, old.Spec, old.Deleted, actor, "rollback", note, -1)
	if err == nil {
		s.changed(sub)
	}
	return v, err
}

func (s *Service) current(ctx context.Context, sub, kind, name string) (store.WatchObject, error) {
	all, err := s.st.WatchObjects(ctx, sub, kind, true)
	if err != nil {
		return store.WatchObject{}, err
	}
	for _, o := range all {
		if o.Name == name {
			return o, nil
		}
	}
	return store.WatchObject{}, store.ErrWatchNotFound
}

func (s *Service) liveNames(ctx context.Context, sub, kind string) (map[string]bool, error) {
	all, err := s.st.WatchObjects(ctx, sub, kind, false)
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, o := range all {
		out[o.Name] = true
	}
	return out, nil
}

// SetContext stores the subscriber's note about its current work.
func (s *Service) SetContext(ctx context.Context, sub, actor, text string) error {
	if len(text) > MaxContextNote {
		return fmt.Errorf("%w: at most %d characters", ErrInvalid, MaxContextNote)
	}
	if err := s.st.SetWatchContext(ctx, sub, text); err != nil {
		return err
	}
	return s.st.WatchAudit(ctx, sub, actor, "context", "me", "update", 0, clip(text, 200))
}

// ---- dry run ----

// DryRunResult is what a draft watcher set would have decided.
type DryRunResult struct {
	Since      string                    `json:"since"`
	FromSeq    int64                     `json:"from_seq"`
	ToSeq      int64                     `json:"to_seq"`
	Events     int                       `json:"events"`
	Truncated  bool                      `json:"truncated,omitempty"`
	Counts     map[string]int            `json:"counts"`
	ByWatcher  map[string]map[string]int `json:"by_watcher"`
	Samples    map[string][]Sample       `json:"samples"`
	ModelCalls int                       `json:"model_calls"`
	// Compared counts events that also have a live decision; Changed lists
	// those whose outcome would differ.
	Compared int      `json:"compared"`
	Changed  []Change `json:"changed"`
	Order    []string `json:"order"`
	// Missing lists IDs (DryRunOptions.IDs) not found in the subscriber's scope.
	Missing []string `json:"missing,omitempty"`
}

// Sample is one decided event in a dry run.
type Sample struct {
	EventID string   `json:"event_id"`
	At      string   `json:"at"`
	Watcher string   `json:"watcher,omitempty"`
	Reason  string   `json:"reason,omitempty"`
	P       *float64 `json:"p,omitempty"`
	Summary string   `json:"summary"`
	// Where a wake would go, as on a live outcome: the watcher's lane, subagent and subagent model.
	Lane          string `json:"lane,omitempty"`
	Subagent      string `json:"subagent,omitempty"`
	SubagentModel string `json:"subagent_model,omitempty"`
}

// Change is an event the draft decides differently from the live engine.
type Change struct {
	EventID    string `json:"event_id"`
	Was        string `json:"was"`
	WasWatcher string `json:"was_watcher,omitempty"`
	Now        string `json:"now"`
	NowWatcher string `json:"now_watcher,omitempty"`
	Summary    string `json:"summary"`
}

// DryRunOptions steer a dry run.
type DryRunOptions struct {
	Since time.Time
	// MaxEvents caps the events replayed (default 20000).
	MaxEvents int
	// ModelCalls runs up to this many model decisions for real (they count
	// against the budget); the rest stay pending. Default 0.
	ModelCalls int
	// Samples per outcome (default 10).
	Samples int
	// IDs, when set, replays only these events (at most 200; Since and
	// MaxEvents are ignored). Events missing or out of scope are listed in
	// the result's Missing. It makes a judged replay of chosen events cheap:
	// no scan of the feed, and model calls only for them.
	IDs []string
}

// Draft builds the set a dry run evaluates: the subscriber's live watchers and
// models with the given ones put over them by name (a draft with "deleted":
// true in place of a spec removes one). Drafts are checked like writes.
func (s *Service) Draft(ctx context.Context, sub string, watchers map[string]json.RawMessage, models map[string]json.RawMessage, replace bool) (*Set, error) {
	g, _ := s.Grant(sub)
	modelSpecs := map[string]ModelRef{}
	if !replace {
		ms, err := s.st.WatchObjects(ctx, sub, store.WatchKindModel, false)
		if err != nil {
			return nil, err
		}
		for _, o := range ms {
			m, err := ParseModel(o.Spec, nil)
			if err != nil {
				return nil, err
			}
			modelSpecs[o.Name] = ModelRef{Name: o.Name, Version: o.Version, Spec: m}
		}
	}
	for name, raw := range models {
		if !store.ValidWatchName(name) {
			return nil, fmt.Errorf("%w: model name %q", ErrInvalid, name)
		}
		if isDeletion(raw) {
			delete(modelSpecs, name)
			continue
		}
		m, err := ParseModel(raw, g.AllowsFile)
		if err != nil {
			return nil, fmt.Errorf("%w: model %s: %v", ErrInvalid, name, err)
		}
		modelSpecs[name] = ModelRef{Name: name, Version: 0, Spec: m}
	}
	names := map[string]bool{}
	for n := range modelSpecs {
		names[n] = true
	}
	ws := map[string]NamedWatcher{}
	if !replace {
		live, err := s.st.WatchObjects(ctx, sub, store.WatchKindWatcher, false)
		if err != nil {
			return nil, err
		}
		for _, o := range live {
			w, err := ParseWatcher(o.Spec, nil)
			if err != nil {
				// As in LoadSet: a stored watcher that fails today's checks is off.
				var loose Watcher
				if json.Unmarshal(o.Spec, &loose) != nil {
					return nil, err
				}
				ws[o.Name] = NamedWatcher{Name: o.Name, Version: o.Version, Spec: loose, broken: err.Error()}
				continue
			}
			ws[o.Name] = NamedWatcher{Name: o.Name, Version: o.Version, Spec: w}
		}
	}
	for name, raw := range watchers {
		if !store.ValidWatchName(name) {
			return nil, fmt.Errorf("%w: watcher name %q", ErrInvalid, name)
		}
		if isDeletion(raw) {
			delete(ws, name)
			continue
		}
		w, err := ParseWatcher(raw, names)
		if err != nil {
			return nil, fmt.Errorf("%w: watcher %s: %v", ErrInvalid, name, err)
		}
		ws[name] = NamedWatcher{Name: name, Version: 0, Spec: w}
	}
	if len(ws) > MaxWatchers {
		return nil, fmt.Errorf("%w: at most %d watchers", ErrInvalid, MaxWatchers)
	}
	list := make([]NamedWatcher, 0, len(ws))
	for _, w := range ws {
		list = append(list, w)
	}
	mlist := make([]ModelRef, 0, len(modelSpecs))
	for _, m := range modelSpecs {
		mlist = append(mlist, m)
	}
	return NewSet(list, mlist)
}

func isDeletion(raw json.RawMessage) bool {
	var d struct {
		Deleted bool `json:"deleted"`
	}
	return json.Unmarshal(raw, &d) == nil && d.Deleted && len(raw) < 32
}

// limitedJudge runs at most n model calls, then leaves decisions pending.
type limitedJudge struct {
	j    Judge
	left int
	used int
}

var errPendingModel = errors.New("pending")

func (l *limitedJudge) Judge(ctx context.Context, sub string, m ModelRef, view map[string]any) (float64, float64, error) {
	if l.left <= 0 {
		return 0, 0, errPendingModel
	}
	l.left--
	l.used++
	return l.j.Judge(ctx, sub, m, view)
}

// DryRun replays the subscriber's scoped feed since a time through set,
// records nothing, and compares with the live decisions it finds.
func (s *Service) DryRun(ctx context.Context, sub string, set *Set, o DryRunOptions) (DryRunResult, error) {
	g, ok := s.Grant(sub)
	if !ok || g.Scope == nil {
		return DryRunResult{}, fmt.Errorf("%s has no scope", sub)
	}
	if o.MaxEvents <= 0 || o.MaxEvents > 50000 {
		o.MaxEvents = 20000
	}
	if o.Samples <= 0 || o.Samples > 50 {
		o.Samples = 10
	}
	from, err := s.st.FeedSeqAt(ctx, o.Since)
	if err != nil {
		return DryRunResult{}, err
	}
	res := DryRunResult{Since: o.Since.UTC().Format(time.RFC3339), FromSeq: from, Counts: map[string]int{}, ByWatcher: map[string]map[string]int{}, Samples: map[string][]Sample{}, Changed: []Change{}, Order: set.Watchers()}
	var lj *limitedJudge
	var judge Judge
	if o.ModelCalls > 0 && s.judge() != nil {
		lj = &limitedJudge{j: s.judge(), left: min(o.ModelCalls, 50)}
		judge = lj
	}
	seen := map[string]bool{}
	now := s.cfg.Now()
	process := func(entries []store.FeedEntry) error {
		var ids []string
		var decided []struct {
			e store.FeedEntry
			d Decision
			v map[string]any
		}
		for _, e := range entries {
			if seen[e.ID] {
				continue
			}
			seen[e.ID] = true
			if res.Events >= o.MaxEvents {
				res.Truncated = true
				break
			}
			res.Events++
			v := ViewOf(e, now)
			d, err := set.Decide(ctx, v, Options{Judge: judge, Subscriber: sub, Now: now})
			if err != nil {
				if errors.Is(err, errPendingModel) {
					d.Pending, d.Outcome = true, "decide:"+d.Model
				} else {
					d.Outcome, d.Reason = "error", err.Error()
				}
			}
			ids = append(ids, e.ID)
			decided = append(decided, struct {
				e store.FeedEntry
				d Decision
				v map[string]any
			}{e, d, v})
		}
		live := map[string]store.Outcome{}
		for _, id := range ids {
			os, err := s.st.Outcomes(ctx, store.OutcomeQuery{Subscriber: sub, EventID: id, Limit: 1})
			if err != nil {
				return err
			}
			for _, x := range os {
				if x.Source == "live" {
					live[id] = x
				}
			}
		}
		for _, x := range decided {
			out := x.d.Outcome
			if x.d.Pending {
				out = "pending_model"
			}
			res.Counts[out]++
			w := x.d.Watcher
			if w == "" {
				w = "(no match)"
			}
			if res.ByWatcher[w] == nil {
				res.ByWatcher[w] = map[string]int{}
			}
			res.ByWatcher[w][out]++
			if len(res.Samples[out]) < o.Samples {
				sum := x.d.Summary
				if sum == "" {
					sum = Summarize(x.v)
				}
				at, _ := x.v["at"].(string)
				res.Samples[out] = append(res.Samples[out], Sample{EventID: x.e.ID, At: at, Watcher: x.d.Watcher, Reason: x.d.Reason, P: x.d.P, Summary: sum,
					Lane: x.d.Lane, Subagent: x.d.Subagent, SubagentModel: x.d.SubagentModel})
			}
			if l, ok := live[x.e.ID]; ok {
				res.Compared++
				if !x.d.Pending && l.Outcome != out && len(res.Changed) < 100 {
					res.Changed = append(res.Changed, Change{EventID: x.e.ID, Was: l.Outcome, WasWatcher: l.Watcher, Now: out, NowWatcher: x.d.Watcher, Summary: Summarize(x.v)})
				}
			}
		}
		return nil
	}
	if len(o.IDs) > 0 {
		if len(o.IDs) > 200 {
			return DryRunResult{}, fmt.Errorf("%w: at most 200 ids", ErrInvalid)
		}
		var entries []store.FeedEntry
		for _, id := range o.IDs {
			e, ok, err := s.entryInScope(ctx, id, g.Scope)
			if err != nil {
				return res, err
			}
			if !ok {
				res.Missing = append(res.Missing, id)
				continue
			}
			entries = append(entries, e)
		}
		res.Since, res.FromSeq = "", 0
		o.MaxEvents = len(entries)
		if err := process(entries); err != nil {
			return res, err
		}
		if lj != nil {
			res.ModelCalls = lj.used
		}
		return res, nil
	}
	after := from
	for res.Events < o.MaxEvents {
		page, err := s.st.FeedWith(ctx, after, store.MaxFeedLimit, g.Scope, store.FeedOpts{KeepRaw: true})
		if err != nil {
			return res, err
		}
		if err := process(page.Entries); err != nil {
			return res, err
		}
		res.ToSeq = page.Next
		if page.Next == after || page.Next >= page.Head || len(page.Entries) == 0 && page.Next >= page.Head {
			break
		}
		after = page.Next
	}
	if lj != nil {
		res.ModelCalls = lj.used
	}
	return res, nil
}

// ---- decide on request ----

// DecideEvent runs one model over one in-scope event for the subscriber (POST
// /decide/<model>) and records the outcome.
func (s *Service) DecideEvent(ctx context.Context, sub, model, eventID string) (store.Outcome, error) {
	g, ok := s.Grant(sub)
	if !ok || g.Scope == nil {
		return store.Outcome{}, fmt.Errorf("%w: %s has no scope", ErrInvalid, sub)
	}
	set, err := s.set(ctx, sub)
	if err != nil {
		return store.Outcome{}, err
	}
	m, ok := set.models[model]
	if !ok {
		return store.Outcome{}, store.ErrWatchNotFound
	}
	e, ok, err := s.entryInScope(ctx, eventID, g.Scope)
	if err != nil {
		return store.Outcome{}, err
	}
	if !ok {
		return store.Outcome{}, store.ErrWatchNotFound // out of scope looks the same as missing
	}
	one, err := NewSet([]NamedWatcher{{Name: "decide", Spec: Watcher{Match: "true", Action: "decide:" + model}}}, []ModelRef{m})
	if err != nil {
		return store.Outcome{}, err
	}
	view := ViewOf(e, s.cfg.Now())
	d, err := one.Decide(ctx, view, Options{Judge: s.judge(), Subscriber: sub, Now: s.cfg.Now()})
	if err != nil {
		return store.Outcome{}, err
	}
	d.Watcher, d.WatcherVersion = "", 0
	id, _, err := s.record(ctx, sub, "decide", e, view, d)
	if err != nil {
		return store.Outcome{}, err
	}
	out, err := s.st.Outcomes(ctx, store.OutcomeQuery{Subscriber: sub, After: id - 1, Limit: 1})
	if err != nil || len(out) == 0 {
		return store.Outcome{}, err
	}
	return out[0], nil
}

// entryInScope finds an event as the scope sees it: its own account when that
// is in scope, else a sighting through an account in scope.
func (s *Service) entryInScope(ctx context.Context, eventID string, scope *store.Scope) (store.FeedEntry, bool, error) {
	m, ok, err := s.st.MessageByID(ctx, eventID)
	if err != nil || !ok {
		return store.FeedEntry{}, false, err
	}
	ms, err := s.st.ScopeMessages(ctx, []event.Message{m}, scope)
	if err != nil || len(ms) == 0 {
		return store.FeedEntry{}, false, err
	}
	v := ms[0]
	return store.FeedEntry{ID: v.ID, AccountID: v.AccountID, ChatID: v.ChatID, Event: v}, true, nil
}

// ---- dead letters ----

// ReplayResult is one dead letter's replay.
type ReplayResult struct {
	ID        int64  `json:"id"`
	EventID   string `json:"event_id"`
	OutcomeID int64  `json:"outcome_id,omitempty"`
	Outcome   string `json:"outcome,omitempty"`
	Error     string `json:"error,omitempty"`
}

// ReplayDeadLetters decides dead-lettered events again with today's watchers
// (ids, or every pending one when ids is empty), records each outcome as a
// replay, and marks the letter done. A letter that fails again stays, with its
// attempt counted.
func (s *Service) ReplayDeadLetters(ctx context.Context, sub, actor string, ids []int64) ([]ReplayResult, error) {
	g, ok := s.Grant(sub)
	if !ok || g.Scope == nil {
		return nil, fmt.Errorf("%w: %s has no scope", ErrInvalid, sub)
	}
	set, err := s.set(ctx, sub)
	if err != nil {
		return nil, err
	}
	pending, err := s.st.DeadLetters(ctx, sub, false, 500)
	if err != nil {
		return nil, err
	}
	want := map[int64]bool{}
	for _, id := range ids {
		want[id] = true
	}
	out := []ReplayResult{}
	for _, dl := range pending {
		if len(ids) > 0 && !want[dl.ID] {
			continue
		}
		r := ReplayResult{ID: dl.ID, EventID: dl.EventID}
		e, ok, err := s.st.FeedRow(ctx, dl.Seq)
		if err == nil && (!ok || e.ID != dl.EventID) {
			e, ok, err = s.entryInScope(ctx, dl.EventID, g.Scope)
		}
		if err != nil {
			return out, err
		}
		if !ok {
			r.Error = "the event is no longer in scope"
			_ = s.st.DeadLetterFailed(ctx, dl.ID, r.Error)
			out = append(out, r)
			continue
		}
		view := ViewOf(e, s.cfg.Now())
		d, derr := set.Decide(ctx, view, Options{Judge: s.judge(), Subscriber: sub, Now: s.cfg.Now()})
		if len(d.Disabled) > 0 {
			s.persistDisabled(ctx, sub, d.Disabled)
			s.changed(sub)
		}
		if derr != nil {
			r.Error = derr.Error()
			_ = s.st.DeadLetterFailed(ctx, dl.ID, r.Error)
			out = append(out, r)
			continue
		}
		d.Reason = joinNote(d.Reason, fmt.Sprintf("replayed from dead letter #%d", dl.ID))
		oid, _, err := s.record(ctx, sub, "replay", e, view, d)
		if err != nil {
			return out, err
		}
		if err := s.st.DeadLetterReplayed(ctx, dl.ID, oid); err != nil {
			return out, err
		}
		r.OutcomeID, r.Outcome = oid, d.Outcome
		out = append(out, r)
	}
	detail, _ := json.Marshal(out)
	_ = s.st.WatchAudit(ctx, sub, actor, "dlq", "replay", "replay", 0, clip(string(detail), 1000))
	return out, nil
}

// Status is a subscriber's engine position and budget use.
type Status struct {
	Subscriber  string           `json:"subscriber"`
	Watchers    []string         `json:"watchers"`
	EngineSeq   int64            `json:"engine_seq"`
	FeedHead    int64            `json:"feed_head"`
	DeadLetters int              `json:"dead_letters"`
	Usage       *Usage           `json:"usage,omitempty"`
	Cursors     map[string]int64 `json:"outcome_cursors,omitempty"`
}

// StatusOf reports a subscriber's state.
func (s *Service) StatusOf(ctx context.Context, sub string) (Status, error) {
	st := Status{Subscriber: sub}
	set, err := s.set(ctx, sub)
	if err != nil {
		return st, err
	}
	st.Watchers = set.Watchers()
	cur, err := s.st.WatchCursors(ctx, sub)
	if err != nil {
		return st, err
	}
	st.EngineSeq = cur[sub][engineCursor]
	st.Cursors = map[string]int64{}
	for k, v := range cur[sub] {
		if k != engineCursor {
			st.Cursors[k] = v
		}
	}
	if st.FeedHead, err = s.st.FeedHead(ctx); err != nil {
		return st, err
	}
	dl, err := s.st.DeadLetters(ctx, sub, false, 500)
	if err != nil {
		return st, err
	}
	st.DeadLetters = len(dl)
	if s.cfg.Broker != nil {
		u, err := s.cfg.Broker.UsageOf(ctx, sub)
		if err != nil {
			return st, err
		}
		st.Usage = &u
	}
	return st, nil
}

// OutcomeCursorName is the stored name of a reader's outcome cursor.
func OutcomeCursorName(name string) string { return "out." + name }

// Sorted returns watcher objects in evaluation order.
func Sorted(objs []store.WatchObject) []store.WatchObject {
	sort.SliceStable(objs, func(i, j int) bool {
		var a, b Watcher
		_ = json.Unmarshal(objs[i].Spec, &a)
		_ = json.Unmarshal(objs[j].Spec, &b)
		if a.Priority != b.Priority {
			return a.Priority < b.Priority
		}
		return objs[i].Name < objs[j].Name
	})
	return objs
}
