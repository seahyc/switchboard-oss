// Package larktask implements the switchboard Connector for Lark Tasks.
//
// Design:
//   - The account is a Lark user (account_id "larktask:<open_id>"), signed in with
//     the Lark connector's user session (Config.Token), like Lark Mail.
//   - A task is a chat ("larktask:<task guid>", chat type "task"). Each new
//     version of the task is a system message carrying what changed (completion,
//     due and start times, assignees and followers, custom fields such as a status,
//     title, description); each comment is a text message from its author.
//   - Sources: the tasklists named in Config.Tasklists, and the user's own open
//     tasks (Config.MyTasks: tasks assigned to them, including by colleagues).
//   - Changes: each tick asks Lark for the tasks related to the user that changed
//     since a cursor (list_related_task, ordered by update time; one call), and reads
//     those of the sources in full (custom fields are only in the full task).
//   - Comments do not change a task's update time, so each open task's comments are
//     listed every CommentInterval (default: every tick).
//   - The sources are listed every ListInterval, to see tasks deleted or moved out
//     of a tasklist; each open task is also read in full every WarmInterval.
//   - The first listing of a source remembers what is there without emitting it
//     (Backfill is the history path); a task first seen later is emitted as created,
//     with its comments. State is in a private file, so a restart replays nothing.
//   - Read-only: Send and React are unsupported. Writing to tasks is left to
//     programs with their own narrow credential.
package larktask

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// Defaults for Config's zero values.
const (
	DefaultPollInterval = 20 * time.Second
	MinPollInterval     = 5 * time.Second
	DefaultWarmInterval = 30 * time.Minute
	DefaultListInterval = 2 * time.Minute
	DefaultHotWindow    = 30 * time.Minute
	DefaultMaxReads     = 80
	callLogEvery        = 10 * time.Minute
	keepClosed          = 30 * 24 * time.Hour
	maxBackoff          = 10 * time.Minute
	fieldTTL            = time.Hour
)

// Config configures the Lark Tasks connector.
type Config struct {
	Token     func(context.Context) (string, error) // Lark user access token; required unless API is set
	Tasklists []string                              // tasklist guids to watch
	MyTasks   bool                                  // also watch the user's own open tasks
	// AgentApps: app ids (Lark task agents) whose tasks are watched too: a task
	// assigned to one is work given to that app's bot (see AgentEvent).
	AgentApps []string
	StatePath string // default ~/.switchboard/larktask-state.json

	PollInterval    time.Duration // changes (one call) every tick (default 20s, at least 5s)
	CommentInterval time.Duration // each open task's comments (default PollInterval)
	ListInterval    time.Duration // source listings: deletions, tasks moved away (default 2m)
	WarmInterval    time.Duration // full read of each open task, a safety net (default 30m)
	HotWindow       time.Duration // a task changed within it is read first (default 30m)
	MaxReads        int           // task reads and comment listings per tick (default 80)

	BaseURL    string // default DefaultBaseURL
	HTTPClient *http.Client
	Logger     *slog.Logger
	API        API              // nil: Lark
	Now        func() time.Time // nil: time.Now
}

// Connector is the Lark Tasks implementation of connectors.Connector.
type Connector struct {
	cfg   Config
	api   API
	log   *slog.Logger
	now   func() time.Time
	state *stateStore

	mu        sync.Mutex
	self      string
	connected bool
	lastErr   error
	fields    map[string]fieldCache
	lastList  time.Time
	calls     *atomic.Int64 // Lark requests (live API only)
	callsAt   time.Time
	callsWere int64
	// agentQ holds task agent events (AgentEvent) for the next tick; wake ends
	// the wait between ticks early.
	agentQ []agentEvent
	wake   chan struct{}
}

// agentEvent is one task agent event as the app's connection received it.
type agentEvent struct {
	id, task string
	raw      json.RawMessage
	at       time.Time
}

// maxAgentQueue bounds the events held between ticks.
const maxAgentQueue = 500

type fieldCache struct {
	at    time.Time
	names map[string]string
}

var (
	_ connectors.Connector            = (*Connector)(nil)
	_ connectors.ChatMetadataProvider = (*Connector)(nil)
)

// New validates cfg and builds the connector.
func New(cfg Config) (*Connector, error) {
	if cfg.API == nil && cfg.Token == nil {
		return nil, errors.New("larktask: Config.Token is required")
	}
	var lists []string
	for _, l := range cfg.Tasklists {
		if l = strings.TrimSpace(l); l != "" {
			lists = append(lists, l)
		}
	}
	cfg.Tasklists = lists
	if len(cfg.Tasklists) == 0 && !cfg.MyTasks && len(cfg.AgentApps) == 0 {
		return nil, errors.New("larktask: name at least one tasklist, or watch my tasks")
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	cfg.PollInterval = max(cfg.PollInterval, MinPollInterval)
	if cfg.WarmInterval <= 0 {
		cfg.WarmInterval = DefaultWarmInterval
	}
	if cfg.ListInterval <= 0 {
		cfg.ListInterval = DefaultListInterval
	}
	if cfg.CommentInterval <= 0 {
		cfg.CommentInterval = cfg.PollInterval
	}
	if cfg.HotWindow <= 0 {
		cfg.HotWindow = DefaultHotWindow
	}
	if cfg.MaxReads <= 0 {
		cfg.MaxReads = DefaultMaxReads
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	var calls *atomic.Int64
	if cfg.API == nil {
		base := strings.TrimRight(cfg.BaseURL, "/")
		if base == "" {
			base = DefaultBaseURL
		}
		client := cfg.HTTPClient
		if client == nil {
			client = &http.Client{Timeout: 30 * time.Second}
		}
		calls = &atomic.Int64{}
		cfg.API = liveAPI{base: base, http: client, token: cfg.Token, calls: calls}
	}
	st, err := newStateStore(cfg.StatePath)
	if err != nil {
		return nil, err
	}
	c := &Connector{cfg: cfg, api: cfg.API, log: cfg.Logger, now: cfg.Now, state: st, fields: map[string]fieldCache{}, calls: calls, wake: make(chan struct{}, 1)}
	if c.now == nil {
		c.now = time.Now
	}
	return c, nil
}

// Name implements connectors.Connector.
func (c *Connector) Name() string { return event.PlatformLarkTask }

// Connect polls until ctx ends. Errors back off exponentially; they never end the loop.
func (c *Connector) Connect(ctx context.Context, out chan<- event.Message) error {
	backoff := c.cfg.PollInterval
	for {
		err := c.ensureSelf(ctx)
		if err == nil {
			err = c.Tick(ctx, out)
		}
		c.mu.Lock()
		c.connected, c.lastErr = err == nil, err
		c.mu.Unlock()
		wait := c.cfg.PollInterval
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			backoff = min(backoff*2, maxBackoff)
			wait = backoff
			c.log.Warn("larktask: poll failed; backing off", "err", err, "wait", wait)
		} else {
			backoff = c.cfg.PollInterval
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		case <-c.wake:
		}
	}
}

// AgentEvent takes Lark's task agent event for a task assigned to an app in
// Config.AgentApps (the app's connection receives it). The next tick, started
// now, archives it (Raw.Type "agent") and reads the task and its comments.
// Events another client of the app took are not lost work: the task feed sees
// the same tasks on its own, a tick later.
func (c *Connector) AgentEvent(id, taskGUID string, raw json.RawMessage) {
	if id == "" || taskGUID == "" {
		return
	}
	c.mu.Lock()
	if len(c.agentQ) < maxAgentQueue {
		c.agentQ = append(c.agentQ, agentEvent{id: id, task: taskGUID, raw: raw, at: c.now().UTC()})
	}
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Connector) ensureSelf(ctx context.Context) error {
	c.mu.Lock()
	known := c.self != ""
	c.mu.Unlock()
	if known {
		return nil
	}
	self, err := c.api.Self(ctx)
	if err != nil {
		return fmt.Errorf("larktask: who am I: %w", err)
	}
	c.mu.Lock()
	c.self = self
	c.state.forSelf(self)
	c.mu.Unlock()
	return nil
}

// fingerprint is what a tasklist listing says about a task.
func fingerprint(t Task) string {
	ids := make([]string, 0, len(t.Members))
	for _, m := range t.Members {
		ids = append(ids, m.Role+":"+m.ID)
	}
	sort.Strings(ids)
	return strings.Join([]string{t.Summary, t.CompletedAt, timePoint(t.Due), timePoint(t.Start), strconv.Itoa(t.SubtaskCount), strings.Join(ids, ",")}, "|")
}

// seen is one task in this tick's listings.
type seen struct {
	listed    *Task // from a tasklist listing (summary)
	full      *Task // from my_tasks (full)
	updated   *Task // changed since the cursor (full, no custom fields)
	listing   bool  // the sources were listed this tick
	bootstrap bool  // first seen in a source's first listing
	agent     bool  // a task agent event came for it
}

// Tick runs one poll. Exported for tests and for an on-demand poll.
func (c *Connector) Tick(ctx context.Context, out chan<- event.Message) error {
	now := c.now().UTC()
	seenNow := map[string]*seen{}
	var bootstrapped []string
	get := func(g string) *seen {
		s := seenNow[g]
		if s == nil {
			s = &seen{}
			seenNow[g] = s
		}
		return s
	}
	c.mu.Lock()
	boot := map[string]bool{}
	for k, v := range c.state.sf.Bootstrapped {
		boot[k] = v
	}
	c.mu.Unlock()
	c.mu.Lock()
	listNow := c.lastList.IsZero() || now.Sub(c.lastList) >= c.cfg.ListInterval
	for _, l := range c.cfg.Tasklists {
		listNow = listNow || !boot["tasklist:"+l]
	}
	listNow = listNow || (c.cfg.MyTasks && !boot["my_tasks"])
	c.mu.Unlock()
	for _, l := range c.cfg.Tasklists {
		if !listNow {
			break
		}
		ts, err := c.api.TasklistTasks(ctx, l)
		if err != nil {
			return fmt.Errorf("list tasklist: %w", err)
		}
		src := "tasklist:" + l
		for i := range ts {
			s := get(ts[i].GUID)
			s.listed = &ts[i]
			s.bootstrap = s.bootstrap || !boot[src]
		}
		if !boot[src] {
			bootstrapped = append(bootstrapped, src)
		}
	}
	if c.cfg.MyTasks && listNow {
		ts, err := c.api.MyTasks(ctx)
		if err != nil {
			return fmt.Errorf("list my tasks: %w", err)
		}
		for i := range ts {
			s := get(ts[i].GUID)
			s.full = &ts[i]
			s.bootstrap = s.bootstrap || !boot["my_tasks"]
		}
		if !boot["my_tasks"] {
			bootstrapped = append(bootstrapped, "my_tasks")
		}
	}

	// What changed since the cursor (a first run starts from now: Backfill is the history path).
	c.mu.Lock()
	since := c.state.sf.Cursor
	self := c.self
	agents := c.agentQ
	c.agentQ = nil
	c.mu.Unlock()
	for _, a := range agents {
		c.emit(ctx, out, agentMessage(self, a))
		get(a.task).agent = true
	}
	if since == "" {
		since = strconv.FormatInt(now.Add(-c.cfg.PollInterval).UnixMicro(), 10)
	}
	changedNow, cursor, err := c.api.Updated(ctx, since)
	if err != nil {
		return fmt.Errorf("list changed tasks: %w", err)
	}
	for i := range changedNow {
		t := &changedNow[i]
		c.mu.Lock()
		_, known := c.state.sf.Tasks[t.GUID]
		c.mu.Unlock()
		if known || c.inSources(*t, self) {
			get(t.GUID).updated = t
		}
	}

	c.mu.Lock()
	guids := map[string]bool{}
	for g := range seenNow {
		guids[g] = true
	}
	for g, t := range c.state.sf.Tasks {
		if t.Open && !t.Gone {
			guids[g] = true
		}
	}
	c.mu.Unlock()

	// Order: tasks whose listing changed first, then hot ones, then the rest; ties by guid.
	type job struct {
		guid           string
		read, comments bool
		rank           int
	}
	var jobs []job
	for g := range guids {
		s := get(g)
		s.listing = listNow
		c.mu.Lock()
		st := c.state.task(g)
		if st.Fields == nil && s.bootstrap {
			st.Quiet = true
		}
		hot := now.Sub(st.Activity) < c.cfg.HotWindow
		// Ticks are not exact: a quarter of a tick early counts as due.
		due := func(last time.Time, every time.Duration) bool {
			return now.Add(c.cfg.PollInterval/4).Sub(last) >= every
		}
		changed := st.Fields == nil ||
			(s.listed != nil && fingerprint(*s.listed) != st.Listed) ||
			(s.full != nil && s.full.UpdatedAt != st.UpdatedAt) ||
			(s.updated != nil && s.updated.UpdatedAt != st.UpdatedAt) ||
			(listNow && s.listed == nil && s.full == nil && st.Open) ||
			s.agent
		read := changed || (st.Open && due(st.LastRead, c.cfg.WarmInterval))
		comments := st.Fields == nil || changed || due(st.LastComments, c.cfg.CommentInterval)
		c.mu.Unlock()
		rank := 2
		switch {
		case changed:
			rank = 0
		case hot:
			rank = 1
		}
		if read || comments {
			jobs = append(jobs, job{guid: g, read: read, comments: comments, rank: rank})
		}
	}
	sort.Slice(jobs, func(i, j int) bool {
		if jobs[i].rank != jobs[j].rank {
			return jobs[i].rank < jobs[j].rank
		}
		return jobs[i].guid < jobs[j].guid
	})

	budget := c.cfg.MaxReads
	var firstErr error
	for _, j := range jobs {
		if budget <= 0 {
			break
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s := seenNow[j.guid]
		if s == nil {
			s = &seen{}
		}
		var t Task
		var ok bool
		if j.read {
			budget--
			var err error
			t, ok, err = c.readTask(ctx, out, self, j.guid, s, now)
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				if !retryable(err) {
					continue
				}
				break
			}
		} else {
			c.mu.Lock()
			st := c.state.task(j.guid)
			t, ok = Task{GUID: j.guid, Summary: st.Summary, URL: st.URL}, st.Open && !st.Gone
			c.mu.Unlock()
		}
		if !ok || !j.comments || budget <= 0 {
			continue
		}
		budget--
		if err := c.readComments(ctx, out, self, t, now); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			if retryable(err) {
				break
			}
		}
	}

	c.mu.Lock()
	if firstErr == nil {
		for _, src := range bootstrapped {
			c.state.sf.Bootstrapped[src] = true
		}
		c.state.sf.Cursor = cursor
		if listNow {
			c.lastList = now
		}
	}
	c.logCalls(now)
	c.state.prune(now, keepClosed)
	err = c.state.save()
	c.mu.Unlock()
	if err != nil {
		return fmt.Errorf("larktask: save state: %w", err)
	}
	return firstErr
}

// readTask reads one task in full and emits what changed. ok: the task is open and watched.
func (c *Connector) readTask(ctx context.Context, out chan<- event.Message, self, guid string, s *seen, now time.Time) (Task, bool, error) {
	t, err := c.api.Task(ctx, guid)
	c.mu.Lock()
	st := c.state.task(guid)
	c.mu.Unlock()
	if errors.Is(err, ErrGone) {
		c.mu.Lock()
		was := st.Fields != nil && !st.Gone
		st.Gone, st.Open, st.LastRead = true, false, now
		summary := st.Summary
		c.mu.Unlock()
		if was {
			c.emit(ctx, out, taskEvent(self, Task{GUID: guid, Summary: summary}, "deleted", nil, nil, event.SourceLive, now))
		}
		return Task{}, false, nil
	}
	if err != nil {
		return Task{}, false, err
	}
	names := c.optionNamer(ctx)
	f := fields(t, names)
	c.mu.Lock()
	prev := st.Fields
	c.mu.Unlock()
	prev = resolveOptions(prev, t, names) // only this read writes st.Fields
	c.mu.Lock()
	quiet := st.Quiet && prev == nil
	var changes []Change
	if prev != nil {
		changes = diff(prev, f)
	}
	st.Fields, st.UpdatedAt, st.Summary, st.URL, st.LastRead, st.Gone = f, t.UpdatedAt, t.Summary, t.URL, now, false
	if s.listed != nil {
		st.Listed = fingerprint(*s.listed)
	}
	// Open: not completed, and in a source (by this tick's listings, or by the task itself between listings).
	open := millis(t.CompletedAt).IsZero() && (s.listed != nil || s.full != nil || (!s.listing && c.inSources(t, self)) || c.agentTask(t))
	st.Open = open
	emitIt := !quiet && (prev == nil || len(changes) > 0)
	if emitIt {
		st.Activity = now
	}
	c.mu.Unlock()
	if emitIt {
		kind := changeKind(prev, changes)
		c.emit(ctx, out, taskEvent(self, t, kind, changes, f, event.SourceLive, now))
	}
	return t, open || emitIt, nil
}

// readComments lists a task's comments and emits the new and edited ones.
func (c *Connector) readComments(ctx context.Context, out chan<- event.Message, self string, t Task, now time.Time) error {
	cs, err := c.api.Comments(ctx, t.GUID)
	if errors.Is(err, ErrGone) {
		return nil
	}
	if err != nil {
		return err
	}
	c.mu.Lock()
	st := c.state.task(t.GUID)
	quiet := st.Quiet
	var emit []event.Message
	for _, cm := range cs {
		prev, known := st.Comments[cm.ID]
		st.Comments[cm.ID] = cm.UpdatedAt
		if quiet {
			continue
		}
		switch {
		case !known:
			emit = append(emit, commentEvent(self, t, cm, false, event.SourceLive, now))
		case prev != cm.UpdatedAt:
			emit = append(emit, commentEvent(self, t, cm, true, event.SourceLive, now))
		}
	}
	st.Quiet = false
	st.LastComments = now
	if len(emit) > 0 {
		st.Activity = now
	}
	c.mu.Unlock()
	for _, m := range emit {
		c.emit(ctx, out, m)
	}
	return nil
}

func (c *Connector) emit(ctx context.Context, out chan<- event.Message, m event.Message) {
	select {
	case out <- m:
	case <-ctx.Done():
	}
}

// optionNamer resolves custom field options to their names, reading a field's
// definition when an option is unknown (at most once an hour per field).
func (c *Connector) optionNamer(ctx context.Context) optionNames {
	return func(field, option string) string {
		c.mu.Lock()
		fc, ok := c.fields[field]
		c.mu.Unlock()
		if name, found := fc.names[option]; ok && found {
			return name
		}
		if ok && c.now().Sub(fc.at) < fieldTTL {
			return option
		}
		def, err := c.api.CustomField(ctx, field)
		fc = fieldCache{at: c.now(), names: map[string]string{}}
		if err == nil {
			for _, o := range def.Options() {
				fc.names[o.GUID] = o.Name
			}
		} else {
			c.log.Warn("larktask: custom field unreadable", "err", err)
		}
		c.mu.Lock()
		c.fields[field] = fc
		c.mu.Unlock()
		if name, found := fc.names[option]; found {
			return name
		}
		return option
	}
}

// Backfill emits the current version and the comments of a task (chatID
// "larktask:<guid>"), or of every task the connector knows (chatID "").
func (c *Connector) Backfill(ctx context.Context, chatID string, _ time.Time, out chan<- event.Message) error {
	if err := c.ensureSelf(ctx); err != nil {
		return err
	}
	var guids []string
	if chatID != "" {
		g := ChatGUID(chatID)
		if g == "" {
			return fmt.Errorf("larktask backfill: not a task chat: %q", chatID)
		}
		guids = []string{g}
	} else {
		c.mu.Lock()
		for g, t := range c.state.sf.Tasks {
			if !t.Gone {
				guids = append(guids, g)
			}
		}
		c.mu.Unlock()
		sort.Strings(guids)
	}
	c.mu.Lock()
	self := c.self
	c.mu.Unlock()
	now := c.now().UTC()
	for _, g := range guids {
		t, err := c.api.Task(ctx, g)
		if errors.Is(err, ErrGone) {
			continue
		}
		if err != nil {
			return err
		}
		c.emit(ctx, out, taskEvent(self, t, "snapshot", nil, fields(t, c.optionNamer(ctx)), event.SourceBackfill, now))
		cs, err := c.api.Comments(ctx, g)
		if err != nil && !errors.Is(err, ErrGone) {
			return err
		}
		for _, cm := range cs {
			c.emit(ctx, out, commentEvent(self, t, cm, false, event.SourceBackfill, now))
		}
	}
	return nil
}

// ChatMetadata names each task chat after its title.
func (c *Connector) ChatMetadata(_ context.Context) ([]connectors.ChatMeta, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []connectors.ChatMeta
	for g, t := range c.state.sf.Tasks {
		if t.Summary == "" {
			continue
		}
		out = append(out, connectors.ChatMeta{ChatID: chatID(g), Title: t.Summary, Archived: !t.Open})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ChatID < out[j].ChatID })
	return out, nil
}

// Send is unsupported: the connector only reads.
func (c *Connector) Send(context.Context, connectors.SendRequest) (string, error) {
	return "", errors.New("send not supported on larktask (read-only connector)")
}

// React is unsupported.
func (c *Connector) React(context.Context, string, string, string) error {
	return errors.New("react not supported on larktask (read-only connector)")
}

// Login reports the status; sign-in is the Lark connector's.
func (c *Connector) Login(ctx context.Context) (connectors.LoginStatus, error) { return c.Status(ctx) }

// Status reports whether the last poll worked.
func (c *Connector) Status(context.Context) (connectors.LoginStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.connected:
		return connectors.LoginStatus{Connected: true, Detail: "larktask: polling"}, nil
	case c.lastErr != nil:
		return connectors.LoginStatus{NeedsAuth: !retryable(c.lastErr), Detail: "larktask: " + c.lastErr.Error()}, nil
	}
	return connectors.LoginStatus{Detail: "larktask: starting"}, nil
}

// agentTask: the task is assigned to an app in Config.AgentApps. It is watched
// wherever it lives (no listing names it, so a listing never drops it).
func (c *Connector) agentTask(t Task) bool {
	for _, m := range t.Members {
		if m.Role == "assignee" && m.Type == "app" && slices.Contains(c.cfg.AgentApps, m.ID) {
			return true
		}
	}
	return false
}

// inSources: the task is in a watched tasklist, or (MyTasks) assigned to the user.
func (c *Connector) inSources(t Task, self string) bool {
	for _, l := range t.Tasklists {
		for _, w := range c.cfg.Tasklists {
			if l.TasklistGUID == w {
				return true
			}
		}
	}
	if c.agentTask(t) {
		return true
	}
	if c.cfg.MyTasks {
		for _, m := range t.Members {
			if m.Role == "assignee" && m.ID == self {
				return true
			}
		}
	}
	return false
}

// logCalls logs the Lark request rate every callLogEvery. Call with c.mu held.
func (c *Connector) logCalls(now time.Time) {
	if c.calls == nil {
		return
	}
	if c.callsAt.IsZero() {
		c.callsAt, c.callsWere = now, c.calls.Load()
		return
	}
	if d := now.Sub(c.callsAt); d >= callLogEvery {
		n := c.calls.Load()
		c.log.Info("larktask: lark calls", "per_minute", float64(n-c.callsWere)/d.Minutes(), "open_tasks", c.openTasks())
		c.callsAt, c.callsWere = now, n
	}
}

func (c *Connector) openTasks() int {
	n := 0
	for _, t := range c.state.sf.Tasks {
		if t.Open && !t.Gone {
			n++
		}
	}
	return n
}
