// Package gitlab archives what happens in GitLab merge requests: comments,
// system notes, pushes of new commits, and merges, closes and reopens, so a
// subscriber's watchers (docs/WATCHERS.md) decide what wakes it.
//
// Design:
//   - The connector acts as a GitLab user (the token's owner, the "bot"). An MR
//     is followed when the bot is one of its reviewers or assignees, when the bot
//     is @mentioned in its description or in a comment, or when it is on the
//     configured watch list (Config.WatchMRs, FollowMR). A followed MR stays
//     followed until it is merged or closed, then for 7 days more so late
//     comments still arrive, then it is dropped. At most 500 are followed.
//   - An MR is a chat "gitlab:<project id>:mr:<iid>" (chat type "doc"); the
//     account is "gitlab:<bot username>" (GET /user).
//   - Polling (every PollInterval): one list call per configured project, for the
//     MRs updated since that project's cursor. Only MRs whose updated_at moved
//     are looked at, and only then are their notes and versions read.
//   - Cursors move only past events the archive has stored (connectors.EmitStored);
//     a store failure holds them for connectors.StoreTries ticks.
//   - Read-only: Send and React are refused. The owner's GitLab broker writes.
//
// Call budget (per tick, for P configured projects):
//
//	P list calls (GET /projects/<p>/merge_requests?updated_after=…, one page of 100)
//	+ per MR updated since the last tick:
//	    1 notes call   (followed MRs; unfollowed ones only when user_notes_count > 0)
//	  + 1 versions call (only when the MR's head sha differs from the one last seen)
//	+ 1 GET /user at start and after an auth failure; 1 MR call per watch-list entry
//	  the first time it is seen
//	Idle steady state is therefore P calls per tick. A tick makes at most
//	maxCallsPerTick calls; the rest wait for the next tick (cursors stay put).
//	A 429 stops the tick and pauses polling for the Retry-After (or a backoff
//	doubling from 30s up to 10 minutes).
package gitlab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/privatefs"
)

// Defaults and limits.
const (
	DefaultPollInterval = 60 * time.Second
	firstLookback       = time.Hour
	endedKeep           = 7 * 24 * time.Hour
	maxFollowed         = 500
	maxCallsPerTick     = 60
	maxNotePages        = 5
	pageSize            = 100
	userCheckEvery      = 30 * time.Second
	backoffStart        = 30 * time.Second
	backoffMax          = 10 * time.Minute
)

// Config configures the connector.
type Config struct {
	API       Caller // default: HTTPCaller on URL
	TokenFile string // private file holding a GitLab personal access token (read_api)
	URL       string // the GitLab instance, e.g. https://gitlab.example.com; required
	Projects  []string
	// WatchMRs are MRs followed whatever their reviewers say: "<project>:<iid>", the
	// project an id or a path ("group/app:42").
	WatchMRs     []string
	StatePath    string // default ~/.switchboard/gitlab-state.json
	PollInterval time.Duration
	Logger       *slog.Logger
	Now          func() time.Time
}

// Follow is one MR the bot follows.
type Follow struct {
	ProjectID int        `json:"project_id"`
	IID       int        `json:"iid"`
	Path      string     `json:"path,omitempty"`
	Title     string     `json:"title,omitempty"`
	URL       string     `json:"url,omitempty"`
	State     string     `json:"state"`         // opened | merged | closed | locked, as last seen
	Via       string     `json:"via,omitempty"` // reviewer | assignee | description | mention | watch
	Since     time.Time  `json:"since"`
	UpdatedAt time.Time  `json:"updated_at"`      // the MR's updated_at last processed
	NotesAt   time.Time  `json:"notes_at"`        // created_at of the last note emitted
	NotesID   int64      `json:"notes_id"`        // and its id
	Version   int64      `json:"version"`         // the newest version id seen
	Head      string     `json:"head,omitempty"`  // and its head commit
	Ended     *time.Time `json:"ended,omitempty"` // when it was merged or closed
}

type stateFile struct {
	Follows    map[string]*Follow   `json:"follows"`
	Cursors    map[string]time.Time `json:"cursors"`               // by project ref: newest updated_at processed
	Seen       map[string]time.Time `json:"seen,omitempty"`        // unfollowed MRs looked at: key -> updated_at
	ProjectIDs map[string]int       `json:"project_ids,omitempty"` // configured ref -> project id
}

type pendingFollow struct {
	ref string // project id or path
	iid int
	via string
}

// Connector is the GitLab implementation of connectors.Connector.
type Connector struct {
	cfg Config
	api Caller
	log *slog.Logger
	now func() time.Time

	tickMu    sync.Mutex // one Tick at a time
	callsLeft int

	mu           sync.Mutex
	state        stateFile
	user         userJSON
	token        string
	pending      []pendingFollow
	retry        connectors.StoreRetry
	connected    bool
	needsAuth    bool
	authDetail   string
	lastErr      error
	checkedAt    time.Time
	backoffUntil time.Time
	backoff      time.Duration
	wake         chan struct{}
}

var _ connectors.Connector = (*Connector)(nil)

// DefaultStatePath is where the connector keeps its follows and cursors.
func DefaultStatePath() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".switchboard", "gitlab-state.json")
}

// New validates cfg and loads the saved state.
func New(cfg Config) (*Connector, error) {
	if strings.TrimSpace(cfg.TokenFile) == "" {
		return nil, errors.New("gitlab: a token file is required")
	}
	// No default: the token is sent to this host, so it must be named.
	if strings.TrimSpace(cfg.URL) == "" {
		return nil, errors.New("gitlab: an instance URL is required (-gitlab-url)")
	}
	if cfg.StatePath == "" {
		cfg.StatePath = DefaultStatePath()
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	api := cfg.API
	if api == nil {
		api = HTTPCaller{BaseURL: cfg.URL}
	}
	c := &Connector{cfg: cfg, api: api, log: cfg.Logger, now: cfg.Now, wake: make(chan struct{}, 1)}
	b, err := privatefs.ReadSecret(cfg.StatePath)
	switch {
	case os.IsNotExist(err):
	case err != nil:
		return nil, fmt.Errorf("gitlab: read state: %w", err)
	default:
		if err := json.Unmarshal(b, &c.state); err != nil {
			return nil, fmt.Errorf("gitlab: parse state: %w", err)
		}
	}
	if c.state.Follows == nil {
		c.state.Follows = map[string]*Follow{}
	}
	if c.state.Cursors == nil {
		c.state.Cursors = map[string]time.Time{}
	}
	if c.state.Seen == nil {
		c.state.Seen = map[string]time.Time{}
	}
	if c.state.ProjectIDs == nil {
		c.state.ProjectIDs = map[string]int{}
	}
	for _, w := range cfg.WatchMRs {
		i := strings.LastIndex(w, ":")
		if i <= 0 {
			return nil, fmt.Errorf("gitlab: watch %q is not <project>:<iid>", w)
		}
		iid, err := strconv.Atoi(strings.TrimSpace(w[i+1:]))
		if err != nil || iid <= 0 {
			return nil, fmt.Errorf("gitlab: watch %q is not <project>:<iid>", w)
		}
		ref := strings.TrimSpace(w[:i])
		if pid, err := strconv.Atoi(ref); err == nil {
			if _, ok := c.state.Follows[followKey(pid, iid)]; ok {
				continue
			}
		}
		c.pending = append(c.pending, pendingFollow{ref: ref, iid: iid, via: "watch"})
	}
	return c, nil
}

func followKey(project, iid int) string { return fmt.Sprintf("%d:%d", project, iid) }

// Name implements connectors.Connector.
func (c *Connector) Name() string { return event.PlatformGitLab }

// Username is the bot's GitLab username ("" until known).
func (c *Connector) Username() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.user.Username
}

// AccountID is the bot's account, "gitlab:<username>".
func (c *Connector) AccountID() string { return event.PlatformGitLab + ":" + c.Username() }

func (c *Connector) isSelf(username string) bool {
	me := c.Username()
	return me != "" && strings.EqualFold(me, username)
}

// FollowMR makes the bot follow an MR (by project id and iid); it reports false
// when it already does. The next tick reads it.
func (c *Connector) FollowMR(projectID, iid int) bool {
	c.mu.Lock()
	if _, ok := c.state.Follows[followKey(projectID, iid)]; ok {
		c.mu.Unlock()
		return false
	}
	c.pending = append(c.pending, pendingFollow{ref: strconv.Itoa(projectID), iid: iid, via: "watch"})
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
	return true
}

// Follows lists the followed MRs, by "<project id>:<iid>".
func (c *Connector) Follows() map[string]Follow {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]Follow, len(c.state.Follows))
	for k, v := range c.state.Follows {
		out[k] = *v
	}
	return out
}

// Connect polls until ctx ends.
func (c *Connector) Connect(ctx context.Context, out chan<- event.Message) error {
	c.mu.Lock()
	c.connected = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.connected = false
		c.mu.Unlock()
	}()
	for {
		err := c.Tick(ctx, out)
		c.mu.Lock()
		c.lastErr = err
		c.mu.Unlock()
		if err != nil && ctx.Err() == nil {
			c.log.Warn("gitlab: tick failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.wake:
		case <-time.After(c.cfg.PollInterval):
		}
	}
}

// ---- API access ----

// loadToken reads the token file (private mode required). The token is never logged.
func (c *Connector) loadToken() error {
	b, err := privatefs.ReadSecret(c.cfg.TokenFile)
	if err != nil {
		c.mu.Lock()
		c.needsAuth, c.authDetail = true, "token file unreadable: "+err.Error()
		c.mu.Unlock()
		return fmt.Errorf("gitlab: token file: %w", err)
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		c.mu.Lock()
		c.needsAuth, c.authDetail = true, "token file is empty"
		c.mu.Unlock()
		return errors.New("gitlab: token file is empty")
	}
	c.mu.Lock()
	c.token = tok
	c.mu.Unlock()
	return nil
}

// call makes one API call and decodes a 2xx answer into into (nil: ignore).
func (c *Connector) call(ctx context.Context, path string, q url.Values, into any) error {
	c.mu.Lock()
	tok := c.token
	c.mu.Unlock()
	resp, err := c.api.Call(ctx, tok, "GET", path, q, nil)
	if err != nil {
		return err
	}
	switch {
	case resp.Status >= 200 && resp.Status < 300:
		c.mu.Lock()
		c.backoff = 0
		c.mu.Unlock()
		if into == nil {
			return nil
		}
		return json.Unmarshal(resp.Body, into)
	case resp.Status == 401 || resp.Status == 403:
		c.mu.Lock()
		c.needsAuth, c.authDetail = true, fmt.Sprintf("GitLab refused the token (HTTP %d on %s)", resp.Status, routeOf(path))
		c.mu.Unlock()
		return fmt.Errorf("%s: %w", routeOf(path), errAuth)
	case resp.Status == 429:
		wait := resp.RetryAfter
		c.mu.Lock()
		if wait <= 0 {
			if c.backoff == 0 {
				c.backoff = backoffStart
			} else {
				c.backoff = min(c.backoff*2, backoffMax)
			}
			wait = c.backoff
		}
		c.backoffUntil = c.now().Add(wait)
		c.mu.Unlock()
		return fmt.Errorf("%s: %w (retry in %s)", routeOf(path), errRateLimited, wait)
	case resp.Status == 404:
		return fmt.Errorf("%s: %w", routeOf(path), errNotFound)
	}
	return fmt.Errorf("gitlab: %s: HTTP %d", routeOf(path), resp.Status)
}

func routeOf(path string) string { return strings.SplitN(path, "?", 2)[0] }

// tcall is call within a tick's budget.
func (c *Connector) tcall(ctx context.Context, path string, q url.Values, into any) error {
	if c.callsLeft <= 0 {
		return errBudget
	}
	c.callsLeft--
	return c.call(ctx, path, q, into)
}

// probe checks the token with GET /user and learns the bot's username.
func (c *Connector) probe(ctx context.Context) error {
	if err := c.loadToken(); err != nil {
		return err
	}
	var u userJSON
	if err := c.call(ctx, "/user", nil, &u); err != nil {
		return err
	}
	if u.Username == "" {
		return errors.New("gitlab: GET /user returned no username")
	}
	c.mu.Lock()
	c.user = u
	c.needsAuth, c.authDetail = false, ""
	c.checkedAt = c.now()
	c.mu.Unlock()
	return nil
}

// ---- polling ----

// Tick polls once: watch-list MRs, then each configured project (and the projects
// of followed MRs outside them). Exported for tests.
func (c *Connector) Tick(ctx context.Context, out chan<- event.Message) error {
	c.tickMu.Lock()
	defer c.tickMu.Unlock()
	now := c.now().UTC()
	c.mu.Lock()
	until := c.backoffUntil
	c.mu.Unlock()
	if now.Before(until) {
		return fmt.Errorf("%w: paused until %s", errRateLimited, until.UTC().Format(time.RFC3339))
	}
	c.callsLeft = maxCallsPerTick
	if err := c.loadToken(); err != nil {
		return err
	}
	if c.Username() == "" || c.needsAuthNow() {
		if err := c.probe(ctx); err != nil {
			return err
		}
	}
	var firstErr error
	note := func(err error) bool { // true: stop the tick
		if err == nil || errors.Is(err, errBudget) {
			return false
		}
		if errors.Is(err, errRateLimited) || ctx.Err() != nil {
			firstErr = err
			return true
		}
		if firstErr == nil {
			firstErr = err
		}
		return false
	}
	stop := note(c.pollPending(ctx, out, now))
	for _, ref := range c.cfg.Projects {
		if stop {
			break
		}
		stop = note(c.pollProject(ctx, out, ref, nil, now))
	}
	if !stop {
		for _, ref := range c.outsideProjects() {
			if stop = note(c.pollProject(ctx, out, ref.ref, ref.iids, now)); stop {
				break
			}
		}
	}
	c.prune(now)
	if err := c.saveState(); err != nil {
		c.log.Warn("gitlab: save state", "err", err)
	}
	return firstErr
}

func (c *Connector) needsAuthNow() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.needsAuth
}

type outsideProject struct {
	ref  string
	iids []int
}

// outsideProjects lists the projects of followed MRs that no configured project
// list covers (a watched MR in another project), with the MRs to ask for.
func (c *Connector) outsideProjects() []outsideProject {
	c.mu.Lock()
	defer c.mu.Unlock()
	covered := map[int]bool{}
	for _, ref := range c.cfg.Projects {
		if id, err := strconv.Atoi(ref); err == nil {
			covered[id] = true
		} else if id := c.state.ProjectIDs[ref]; id != 0 {
			covered[id] = true
		}
	}
	by := map[int][]int{}
	for _, f := range c.state.Follows {
		if !covered[f.ProjectID] {
			by[f.ProjectID] = append(by[f.ProjectID], f.IID)
		}
	}
	var out []outsideProject
	for id, iids := range by {
		sort.Ints(iids)
		out = append(out, outsideProject{ref: strconv.Itoa(id), iids: iids})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ref < out[j].ref })
	return out
}

func projectPath(ref string) string { return "/projects/" + url.PathEscape(ref) }

// pollPending reads MRs asked to be followed (the watch list, FollowMR).
func (c *Connector) pollPending(ctx context.Context, out chan<- event.Message, now time.Time) error {
	c.mu.Lock()
	reqs := c.pending
	c.pending = nil
	c.mu.Unlock()
	var firstErr error
	for i, r := range reqs {
		var mr mrJSON
		err := c.tcall(ctx, projectPath(r.ref)+"/merge_requests/"+strconv.Itoa(r.iid), nil, &mr)
		if err == nil {
			err = c.handle(ctx, out, mr, now.Add(-firstLookback), r.via)
		}
		switch {
		case err == nil:
		case errors.Is(err, errNotFound):
			c.log.Warn("gitlab: watched MR not found", "project", r.ref, "iid", r.iid)
		default:
			// Try this one again next tick, and the ones after it.
			c.mu.Lock()
			c.pending = append(reqs[i:], c.pending...)
			c.mu.Unlock()
			if !errors.Is(err, errBudget) && firstErr == nil {
				firstErr = err
			}
			return firstErr
		}
	}
	return firstErr
}

// pollProject reads the MRs of one project updated since its cursor. iids, when set,
// restricts the list to those MRs (a project that is only followed, not configured).
func (c *Connector) pollProject(ctx context.Context, out chan<- event.Message, ref string, iids []int, now time.Time) error {
	cursorKey := ref
	if iids != nil {
		cursorKey = "followed:" + ref
	}
	c.mu.Lock()
	cur, ok := c.state.Cursors[cursorKey]
	if !ok {
		cur = now.Add(-firstLookback)
		c.state.Cursors[cursorKey] = cur
	}
	c.mu.Unlock()
	lower := cur
	q := url.Values{}
	q.Set("state", "all")
	q.Set("updated_after", lower.Add(-time.Second).UTC().Format("2006-01-02T15:04:05.000Z"))
	q.Set("order_by", "updated_at")
	q.Set("sort", "asc")
	q.Set("per_page", strconv.Itoa(pageSize))
	for _, i := range iids {
		q.Add("iids[]", strconv.Itoa(i))
	}
	var mrs []mrJSON
	if err := c.tcall(ctx, projectPath(ref)+"/merge_requests", q, &mrs); err != nil {
		return err
	}
	sort.SliceStable(mrs, func(i, j int) bool { return mrs[i].UpdatedAt.Before(mrs[j].UpdatedAt) })
	for _, mr := range mrs {
		if iids == nil && mr.ProjectID != 0 {
			c.mu.Lock()
			if _, err := strconv.Atoi(ref); err != nil {
				c.state.ProjectIDs[ref] = mr.ProjectID
			}
			c.mu.Unlock()
		}
		if err := c.handle(ctx, out, mr, lower, ""); err != nil {
			return err
		}
		if mr.UpdatedAt.After(cur) {
			cur = mr.UpdatedAt
			c.mu.Lock()
			c.state.Cursors[cursorKey] = cur
			c.mu.Unlock()
		}
	}
	return nil
}

// handle decides whether mr is followed, reads what is new in it, emits that, and
// only then records it as read. lower bounds how far back a new follow reaches.
func (c *Connector) handle(ctx context.Context, out chan<- event.Message, mr mrJSON, lower time.Time, forceVia string) error {
	key := followKey(mr.ProjectID, mr.IID)
	c.mu.Lock()
	cur := c.state.Follows[key]
	var f Follow
	if cur != nil {
		f = *cur
	}
	seen := c.state.Seen[key]
	nFollows := len(c.state.Follows)
	c.mu.Unlock()
	followed := cur != nil

	if followed && !mr.UpdatedAt.After(f.UpdatedAt) {
		return nil
	}
	if !followed && forceVia == "" && !seen.IsZero() && !mr.UpdatedAt.After(seen) {
		return nil
	}

	var notes []noteJSON
	var notesRead bool
	readNotes := func(after time.Time, afterID int64) error {
		ns, err := c.readNotes(ctx, c.tcall, mr, after, afterID)
		notes, notesRead = ns, true
		return err
	}
	isNew := !followed
	if isNew {
		via := forceVia
		if via == "" {
			via = c.qualifies(mr)
		}
		if via == "" && mr.UserNotes > 0 {
			// A mention in a comment makes the bot follow: look at what is new.
			if err := readNotes(lower, 0); err != nil {
				return err
			}
			for _, n := range notes {
				if !n.System {
					if _, hit := mentions(n.Body, c.Username()); hit {
						via = "mention"
						break
					}
				}
			}
		}
		if via == "" {
			c.mu.Lock()
			c.state.Seen[key] = mr.UpdatedAt
			c.mu.Unlock()
			return nil
		}
		if nFollows >= maxFollowed {
			c.log.Warn("gitlab: follow limit reached", "mr", key)
			c.mu.Lock()
			c.state.Seen[key] = mr.UpdatedAt
			c.mu.Unlock()
			return nil
		}
		f = Follow{ProjectID: mr.ProjectID, IID: mr.IID, Via: via, Since: c.now().UTC(), NotesAt: lower, State: ""}
	}
	if !notesRead {
		if err := readNotes(f.NotesAt, f.NotesID); err != nil {
			return err
		}
	}

	var msgs []event.Message
	next := f
	for _, n := range notes {
		msgs = append(msgs, c.noteMessage(mr, n))
		next.NotesAt, next.NotesID = n.CreatedAt, n.ID
	}

	if next.Head == "" || mr.SHA == "" || mr.SHA != next.Head {
		var vs []versionJSON
		q := url.Values{"per_page": {strconv.Itoa(pageSize)}}
		if err := c.tcall(ctx, projectPath(strconv.Itoa(mr.ProjectID))+"/merge_requests/"+strconv.Itoa(mr.IID)+"/versions", q, &vs); err != nil {
			return err
		}
		sort.Slice(vs, func(i, j int) bool { return vs[i].ID < vs[j].ID })
		prev := next.Head
		for _, v := range vs {
			if v.ID <= next.Version {
				prev = v.head()
				continue
			}
			if !isNew || v.CreatedAt.After(lower) {
				msgs = append(msgs, c.pushMessage(mr, v, prev))
			}
			prev, next.Version, next.Head = v.head(), v.ID, v.head()
		}
	}

	// State: a change from the one last seen is an event; a first sight is a baseline
	// (unless the MR ended inside the window being read).
	by := userJSON{}
	if mr.Author != nil {
		by = *mr.Author
	}
	endedAt := mr.UpdatedAt
	state := mr.State
	if state == "" {
		state = "opened"
	}
	switch state {
	case "merged":
		if mr.MergedAt != nil {
			endedAt = *mr.MergedAt
		}
		if mr.MergedBy != nil {
			by = *mr.MergedBy
		}
	case "closed":
		if mr.ClosedAt != nil {
			endedAt = *mr.ClosedAt
		}
		if mr.ClosedBy != nil {
			by = *mr.ClosedBy
		}
	}
	emitState := ""
	switch {
	case isNew:
		if (state == "merged" || state == "closed") && endedAt.After(lower) {
			emitState = state
		}
	case state != f.State && f.State != "":
		switch {
		case state == "merged" || state == "closed":
			emitState = state
		case state == "opened" && (f.State == "closed" || f.State == "merged"):
			emitState = "reopened"
			at := mr.UpdatedAt
			for _, n := range notes {
				if n.System && strings.EqualFold(strings.TrimSpace(n.Body), "reopened") {
					by, at = n.Author, n.CreatedAt
				}
			}
			endedAt = at
		}
	}
	if emitState != "" {
		msgs = append(msgs, c.stateMessage(mr, emitState, endedAt, by))
	}
	next.State = state
	switch state {
	case "merged", "closed":
		if next.Ended == nil {
			t := endedAt
			next.Ended = &t
		}
	default:
		next.Ended = nil
	}
	next.Path, next.Title, next.URL, next.UpdatedAt = mr.projectPath(), mr.Title, mr.WebURL, mr.UpdatedAt
	next.ProjectID, next.IID = mr.ProjectID, mr.IID

	if len(msgs) > 0 {
		sort.SliceStable(msgs, func(i, j int) bool { return msgs[i].TS.Before(msgs[j].TS) })
		err := c.retry.Settle(c.log, "gitlab", msgs[0].ID, connectors.EmitStored(ctx, out, msgs))
		if err != nil {
			return err
		}
	}
	c.mu.Lock()
	c.state.Follows[key] = &next
	delete(c.state.Seen, key)
	c.mu.Unlock()
	return nil
}

// qualifies says why the bot follows an MR from what the list shows ("" when it does not).
func (c *Connector) qualifies(mr mrJSON) string {
	me := c.Username()
	for _, u := range mr.Reviewers {
		if strings.EqualFold(u.Username, me) {
			return "reviewer"
		}
	}
	as := mr.Assignees
	if mr.Assignee != nil {
		as = append(as, *mr.Assignee)
	}
	for _, u := range as {
		if strings.EqualFold(u.Username, me) {
			return "assignee"
		}
	}
	if _, hit := mentions(mr.Description, me); hit {
		return "description"
	}
	return ""
}

type getFunc func(ctx context.Context, path string, q url.Values, into any) error

// readNotes returns the notes after (after, afterID), oldest first, within the tick's budget.
func (c *Connector) readNotes(ctx context.Context, get getFunc, mr mrJSON, after time.Time, afterID int64) ([]noteJSON, error) {
	var out []noteJSON
	for page := 1; page <= maxNotePages; page++ {
		q := url.Values{}
		q.Set("sort", "asc")
		q.Set("order_by", "created_at")
		q.Set("per_page", strconv.Itoa(pageSize))
		q.Set("updated_after", after.Add(-time.Second).UTC().Format("2006-01-02T15:04:05.000Z"))
		if page > 1 {
			q.Set("page", strconv.Itoa(page))
		}
		var ns []noteJSON
		if err := get(ctx, projectPath(strconv.Itoa(mr.ProjectID))+"/merge_requests/"+strconv.Itoa(mr.IID)+"/notes", q, &ns); err != nil {
			return nil, err
		}
		for _, n := range ns {
			if n.CreatedAt.Before(after) || n.CreatedAt.Equal(after) && n.ID <= afterID {
				continue
			}
			out = append(out, n)
		}
		if len(ns) < pageSize {
			break
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].ID < out[j].ID
		}
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out, nil
}

// prune drops MRs that ended more than 7 days ago and stale "looked at" marks.
func (c *Connector) prune(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, f := range c.state.Follows {
		if f.Ended != nil && now.Sub(*f.Ended) > endedKeep {
			delete(c.state.Follows, k)
		}
	}
	// A "looked at" mark only matters near the cursors, which never go back.
	oldest := now.Add(-2 * time.Hour)
	for _, t := range c.state.Cursors {
		if t.Before(oldest) {
			oldest = t
		}
	}
	oldest = oldest.Add(-2 * time.Hour)
	for k, t := range c.state.Seen {
		if t.Before(oldest) {
			delete(c.state.Seen, k)
		}
	}
}

func (c *Connector) saveState() error {
	c.mu.Lock()
	b, err := json.MarshalIndent(c.state, "", " ")
	c.mu.Unlock()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(c.cfg.StatePath), 0o700); err != nil {
		return err
	}
	return privatefs.WriteFile(c.cfg.StatePath, b)
}

// ---- Backfill ----

// Backfill emits the notes and versions created after since, for one MR chat
// ("gitlab:<project>:mr:<iid>") or for every followed MR when chatID is "".
// It moves no cursor: events already archived are skipped by their ids.
func (c *Connector) Backfill(ctx context.Context, chatID string, since time.Time, out chan<- event.Message) error {
	if err := c.probeIfNeeded(ctx); err != nil {
		return err
	}
	type target struct{ project, iid int }
	var targets []target
	if chatID != "" {
		p, i, ok := ParseChat(chatID)
		if !ok {
			return fmt.Errorf("gitlab: %q is not a gitlab MR chat", chatID)
		}
		targets = append(targets, target{p, i})
	} else {
		for _, f := range c.Follows() {
			targets = append(targets, target{f.ProjectID, f.IID})
		}
		sort.Slice(targets, func(i, j int) bool {
			if targets[i].project != targets[j].project {
				return targets[i].project < targets[j].project
			}
			return targets[i].iid < targets[j].iid
		})
	}
	for _, t := range targets {
		var mr mrJSON
		if err := c.call(ctx, projectPath(strconv.Itoa(t.project))+"/merge_requests/"+strconv.Itoa(t.iid), nil, &mr); err != nil {
			if errors.Is(err, errNotFound) {
				continue
			}
			return err
		}
		var msgs []event.Message
		notes, err := c.readNotes(ctx, c.call, mr, since, 0)
		if err != nil {
			return err
		}
		for _, n := range notes {
			msgs = append(msgs, c.noteMessage(mr, n))
		}
		var vs []versionJSON
		if err := c.call(ctx, projectPath(strconv.Itoa(mr.ProjectID))+"/merge_requests/"+strconv.Itoa(mr.IID)+"/versions", url.Values{"per_page": {strconv.Itoa(pageSize)}}, &vs); err != nil {
			return err
		}
		sort.Slice(vs, func(i, j int) bool { return vs[i].ID < vs[j].ID })
		prev := ""
		for _, v := range vs {
			if v.CreatedAt.After(since) {
				msgs = append(msgs, c.pushMessage(mr, v, prev))
			}
			prev = v.head()
		}
		for i := range msgs {
			msgs[i].Source = event.SourceBackfill
		}
		sort.SliceStable(msgs, func(i, j int) bool { return msgs[i].TS.Before(msgs[j].TS) })
		if err := connectors.EmitStored(ctx, out, msgs); err != nil {
			return err
		}
	}
	return nil
}

// ---- the rest of connectors.Connector ----

// Send implements connectors.Connector: refused, writes happen elsewhere.
func (c *Connector) Send(context.Context, connectors.SendRequest) (string, error) {
	return "", errors.New("gitlab: read-only connector")
}

// React implements connectors.Connector: refused, writes happen elsewhere.
func (c *Connector) React(context.Context, string, string, string) error {
	return errors.New("gitlab: read-only connector")
}

// Login implements connectors.Connector: it checks the token.
func (c *Connector) Login(ctx context.Context) (connectors.LoginStatus, error) {
	return c.check(ctx, true)
}

// Status implements connectors.Connector.
func (c *Connector) Status(ctx context.Context) (connectors.LoginStatus, error) {
	return c.check(ctx, false)
}

func (c *Connector) probeIfNeeded(ctx context.Context) error {
	if c.Username() != "" && !c.needsAuthNow() {
		return nil
	}
	return c.probe(ctx)
}

func (c *Connector) check(ctx context.Context, force bool) (connectors.LoginStatus, error) {
	c.mu.Lock()
	fresh := !force && c.user.Username != "" && !c.needsAuth && c.now().Sub(c.checkedAt) < userCheckEvery
	c.mu.Unlock()
	if !fresh {
		if err := c.probe(ctx); err != nil {
			c.mu.Lock()
			defer c.mu.Unlock()
			detail := err.Error()
			if c.authDetail != "" {
				detail = c.authDetail
			}
			if c.needsAuth {
				return connectors.LoginStatus{NeedsAuth: true, Detail: detail}, nil
			}
			return connectors.LoginStatus{Detail: "GitLab unreachable: " + detail}, nil
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	detail := c.user.Username
	if c.lastErr != nil {
		detail += "; last error: " + c.lastErr.Error()
	}
	return connectors.LoginStatus{Connected: true, Detail: detail}, nil
}
