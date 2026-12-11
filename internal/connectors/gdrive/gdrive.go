// Package gdrive implements the switchboard Connector for Google Drive comments.
//
// Design:
//   - Several Google accounts behind the one "gdrive" platform, as in Gmail: each
//     event carries the account that saw it (account_id "gdrive:<address>"), and
//     the account is part of every chat and message id.
//   - A file is a chat, a comment thread a thread in it, and each comment and
//     reply a message (mapping.go). Mentions are the addresses tagged in the text.
//   - Drive has no feed of comments: adding one does not show in the changes feed,
//     and the Drive Activity API answers per file, not per account. So each
//     account keeps a watch set of the files it is working on and polls their
//     comments (comments.list since the last poll). The changes feed
//     (changes.list from a persisted page token) adds files as they are edited or
//     shared; a file is polled every PollInterval while it was active within
//     HotWindow, every WarmInterval while active within ActiveWindow, and dropped
//     after that until it changes again. Files named in Config.Files are always hot.
//   - A file's first listing remembers the comments already there without
//     emitting them (Backfill is the history path); later ones emit what is new,
//     edited (a changed text) or deleted. The page token, the watch set and that
//     memory are kept in a private state file, so a restart replays nothing.
//   - Quota and server errors back off exponentially per account; a cursor Drive
//     no longer accepts is replaced with a fresh one, and every watched file is
//     listed in full once to cover the gap.
//   - Authors are verified with the Drive Activity API (authors.go): a sender
//     is a Google account ("people/<id>") Google recorded, never a display name.
//   - Read-only: Send and React are unsupported. Capture is pure (no model calls).
package gdrive

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	driveapi "google.golang.org/api/drive/v3"
	activityapi "google.golang.org/api/driveactivity/v2"
	"google.golang.org/api/option"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// Defaults for Config's zero values.
const (
	DefaultPollInterval = 10 * time.Second
	MinPollInterval     = 5 * time.Second
	DefaultWarmInterval = 2 * time.Minute
	DefaultHotWindow    = 2 * time.Hour
	DefaultActiveWindow = 14 * 24 * time.Hour
	DefaultFullEvery    = 10 * time.Minute
	DefaultMaxFiles     = 40

	// cursorOverlap reaches back before the previous poll: Drive indexes comment
	// changes a little late.
	cursorOverlap = 2 * time.Minute
	// discoverOverlap: a file first seen through a change also yields the
	// comments made shortly before that change (a share prompted by an @mention
	// lands just after the comment).
	discoverOverlap = 5 * time.Minute
	// bootstrapFiles caps the first run's watch set (files.list, newest first).
	bootstrapFiles = 200
	permsTTL       = 30 * time.Minute
	unreachableFor = time.Hour
	maxBackoff     = 5 * time.Minute
	authBackoff    = 10 * time.Minute
)

// Config configures the Drive connector.
type Config struct {
	CredentialsFile string   // private credential file (creds.go); required
	Accounts        []string // allow-list of account addresses; required
	StatePath       string   // cursors and watch set (default ~/.switchboard/gdrive-state.json)
	Files           []string // file ids every account always watches (optional)

	PollInterval time.Duration // hot files and the changes feed (default 10s, at least 5s)
	WarmInterval time.Duration // files active within ActiveWindow (default 2m)
	HotWindow    time.Duration // default 2h
	ActiveWindow time.Duration // default 14 days
	FullEvery    time.Duration // a full listing of a polled file, in case a change filter missed one (default 10m)
	MaxFiles     int           // files polled per account per tick (default 40)
	VerifyWindow time.Duration // how long a new post waits for its author's verification (default 30s; negative: no wait; authors.go)
	ReresolveFor time.Duration // how long an unverified post is looked up again (default 30m)

	Logger *slog.Logger

	// NewAPI builds an account's Drive client; nil uses the Google API. Tests set it.
	NewAPI func(ctx context.Context, account string, ts oauth2.TokenSource) (API, error)
	// Now is the clock; nil uses time.Now.
	Now func() time.Time
}

// account is one connected Google account.
type account struct {
	addr string
	api  API

	// Guarded by the connector's lock.
	dirty        map[string]bool      // files the changes feed reported since their last poll
	perms        map[string]permEntry // file -> sharing list, for authors' addresses
	unreachable  map[string]time.Time // pinned files the account cannot read, until when
	lookupWarned time.Time            // when a failed author lookup was last logged
}

type permEntry struct {
	at    time.Time
	list  []Permission
	error bool
}

// Connector is the Google Drive implementation of connectors.Connector.
type Connector struct {
	cfg    Config
	log    *slog.Logger
	state  *stateStore
	now    func() time.Time
	pinned map[string]bool

	mu        sync.Mutex // guards the state maps and connected
	accounts  map[string]*account
	order     []string
	connected bool
}

// New builds the connector for every allowed account in the credential file.
func New(ctx context.Context, cfg Config) (*Connector, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.CredentialsFile == "" {
		return nil, fmt.Errorf("gdrive: a credentials file is required")
	}
	allow := map[string]bool{}
	for _, a := range cfg.Accounts {
		if a = strings.ToLower(strings.TrimSpace(a)); a != "" {
			allow[a] = true
		}
	}
	if len(allow) == 0 {
		return nil, fmt.Errorf("gdrive: an explicit account allow-list is required")
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	cfg.PollInterval = max(cfg.PollInterval, MinPollInterval)
	if cfg.WarmInterval <= 0 {
		cfg.WarmInterval = DefaultWarmInterval
	}
	if cfg.HotWindow <= 0 {
		cfg.HotWindow = DefaultHotWindow
	}
	if cfg.ActiveWindow <= 0 {
		cfg.ActiveWindow = DefaultActiveWindow
	}
	if cfg.FullEvery <= 0 {
		cfg.FullEvery = DefaultFullEvery
	}
	if cfg.MaxFiles <= 0 {
		cfg.MaxFiles = DefaultMaxFiles
	}
	if cfg.NewAPI == nil {
		cfg.NewAPI = func(ctx context.Context, _ string, ts oauth2.TokenSource) (API, error) {
			svc, err := driveapi.NewService(ctx, option.WithTokenSource(ts))
			if err != nil {
				return nil, err
			}
			act, err := activityapi.NewService(ctx, option.WithTokenSource(ts))
			if err != nil {
				return nil, err
			}
			return liveAPI{svc: svc, act: act}, nil
		}
	}
	creds, err := loadCredentials(cfg.CredentialsFile)
	if err != nil {
		return nil, err
	}
	state, err := newStateStore(cfg.StatePath)
	if err != nil {
		return nil, err
	}
	c := &Connector{cfg: cfg, log: cfg.Logger, state: state, now: cfg.Now, pinned: map[string]bool{}, accounts: map[string]*account{}}
	if c.now == nil {
		c.now = time.Now
	}
	for _, f := range cfg.Files {
		if f = strings.TrimSpace(f); f != "" {
			c.pinned[f] = true
		}
	}
	for _, cr := range creds {
		if !allow[cr.Email] {
			continue
		}
		if !cr.hasDriveReadScope() {
			c.log.Warn("gdrive: account lacks a drive or drive.readonly scope; skipping (re-consent needed)", "account", cr.Email)
			continue
		}
		conf := &oauth2.Config{ClientID: cr.ClientID, ClientSecret: cr.ClientSecret, Endpoint: google.Endpoint}
		conf.Endpoint.TokenURL = cr.TokenURI
		api, err := cfg.NewAPI(ctx, cr.Email, conf.TokenSource(ctx, &oauth2.Token{RefreshToken: cr.RefreshToken}))
		if err != nil {
			c.log.Warn("gdrive: building the Drive client failed; skipping account", "account", cr.Email, "err", err)
			continue
		}
		c.accounts[cr.Email] = newAccount(cr.Email, api)
		c.order = append(c.order, cr.Email)
	}
	if len(c.accounts) == 0 {
		return nil, fmt.Errorf("gdrive: no usable accounts (allowed, with a drive scope) in the credentials file")
	}
	return c, nil
}

func newAccount(addr string, api API) *account {
	return &account{addr: addr, api: api, dirty: map[string]bool{}, perms: map[string]permEntry{}, unreachable: map[string]time.Time{}}
}

// save writes the state file (the lock is held only to encode it).
func (c *Connector) save() error {
	c.mu.Lock()
	b, err := c.state.marshal()
	c.mu.Unlock()
	if err != nil {
		return err
	}
	return c.state.write(b)
}

// Name implements connectors.Connector.
func (c *Connector) Name() string { return event.PlatformGDrive }

// Accounts lists the connected account addresses.
func (c *Connector) Accounts() []string { return append([]string(nil), c.order...) }

func (c *Connector) emit(ctx context.Context, out chan<- event.Message, msgs []event.Message) {
	for _, m := range msgs {
		select {
		case out <- m:
		case <-ctx.Done():
			return
		}
	}
}

// Connect polls every account until ctx is cancelled. One account's failure
// (a revoked grant, a quota) slows only its own loop.
func (c *Connector) Connect(ctx context.Context, out chan<- event.Message) error {
	c.mu.Lock()
	c.connected = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.connected = false
		c.mu.Unlock()
	}()
	var wg sync.WaitGroup
	for _, addr := range c.order {
		acc := c.accounts[addr]
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.run(ctx, acc, out)
		}()
	}
	wg.Wait()
	return ctx.Err()
}

func (c *Connector) run(ctx context.Context, acc *account, out chan<- event.Message) {
	var backoff time.Duration
	wait := time.Duration(0)
	for {
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		err := c.Tick(ctx, acc.addr, out)
		switch {
		case err == nil:
			backoff = 0
			wait = c.cfg.PollInterval
		case ctx.Err() != nil:
			return
		case isAuthFailure(err):
			c.log.Error("gdrive: the account's grant is revoked or lacks a drive scope; retrying later", "account", acc.addr, "err", err)
			wait = authBackoff
		default:
			backoff = nextBackoff(backoff, c.cfg.PollInterval)
			wait = backoff
			c.log.Warn("gdrive: poll failed; backing off", "account", acc.addr, "rate_limited", isRateLimited(err), "wait", wait, "err", err)
		}
	}
}

// nextBackoff doubles the wait from the poll interval, up to maxBackoff.
func nextBackoff(prev, base time.Duration) time.Duration {
	if prev <= 0 {
		return max(base, MinPollInterval)
	}
	return min(prev*2, maxBackoff)
}

// Tick runs one poll of an account: the changes feed, then the comments of the
// files that are due. It is what the poll loop calls every PollInterval.
func (c *Connector) Tick(ctx context.Context, addr string, out chan<- event.Message) error {
	acc := c.accounts[addr]
	if acc == nil {
		return fmt.Errorf("gdrive: unknown account %q", addr)
	}
	now := c.now().UTC()
	acts, err := c.pollChanges(ctx, acc, now)
	if err != nil {
		return err
	}
	c.emit(ctx, out, acts)
	for _, id := range c.dueFiles(acc, now) {
		msgs, err := c.pollFile(ctx, acc, id, now)
		if err != nil {
			if isRateLimited(err) || isAuthFailure(err) || ctx.Err() != nil {
				_ = c.save()
				return err
			}
			if isGone(err) {
				c.forget(acc, id, now)
				continue
			}
			c.log.Warn("gdrive: listing comments failed", "account", acc.addr, "file", id, "err", err)
			continue
		}
		c.emit(ctx, out, msgs)
	}
	c.prune(acc, now)
	return c.save()
}

// pollChanges reads the changes feed from the stored page token. The first run
// stores a token and watches the files modified within ActiveWindow.
func (c *Connector) pollChanges(ctx context.Context, acc *account, now time.Time) ([]event.Message, error) {
	c.mu.Lock()
	st := c.state.account(acc.addr)
	token := st.PageToken
	c.mu.Unlock()
	if token == "" {
		start, err := acc.api.StartPageToken(ctx)
		if err != nil {
			return nil, err
		}
		recent, err := acc.api.RecentFiles(ctx, now.Add(-c.cfg.ActiveWindow), bootstrapFiles)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, f := range recent {
			if f.Trashed || !watchedMIME[f.MimeType] {
				continue
			}
			if _, ok := st.Files[f.ID]; !ok {
				st.Files[f.ID] = &fileState{Name: f.Name, MimeType: f.MimeType, Activity: f.Modified, Since: now}
			}
		}
		st.PageToken = start
		st.LastChanges = now
		return nil, nil
	}
	var changes []Change
	next := ""
	for page := token; page != ""; {
		p, err := acc.api.Changes(ctx, page)
		if err != nil {
			if !isBadPageToken(err) {
				return nil, err
			}
			// The cursor is gone: start again from now, and list every watched
			// file in full once to cover what happened meanwhile.
			start, serr := acc.api.StartPageToken(ctx)
			if serr != nil {
				return nil, serr
			}
			c.log.Warn("gdrive: changes cursor rejected; starting from a new one", "account", acc.addr, "err", err)
			c.mu.Lock()
			st.PageToken = start
			for _, fs := range st.Files {
				fs.LastFull = time.Time{}
			}
			c.mu.Unlock()
			return nil, nil
		}
		changes = append(changes, p.Changes...)
		if p.NewStartToken != "" {
			next = p.NewStartToken
			break
		}
		page = p.NextPageToken
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	acts := activity(acc.addr, st, changes, st.LastChanges, now)
	st.LastChanges = now
	for _, ch := range changes {
		if ch.Removed || ch.File == nil || ch.File.Trashed {
			delete(st.Files, ch.FileID)
			delete(acc.dirty, ch.FileID)
			continue
		}
		if !watchedMIME[ch.File.MimeType] {
			continue
		}
		at := ch.Time
		if at.IsZero() {
			at = now
		}
		fs := st.Files[ch.FileID]
		if fs == nil {
			fs = &fileState{Since: at.Add(-discoverOverlap)}
			st.Files[ch.FileID] = fs
		}
		fs.Name, fs.MimeType = ch.File.Name, ch.File.MimeType
		if at.After(fs.Activity) {
			fs.Activity = at
		}
		acc.dirty[ch.FileID] = true
	}
	if next != "" {
		st.PageToken = next
	}
	return acts, nil
}

// dueFiles picks the files to poll now: reported changed, pinned or hot every
// tick, warm ones every WarmInterval; oldest poll first, at most MaxFiles.
func (c *Connector) dueFiles(acc *account, now time.Time) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.state.account(acc.addr)
	for id := range c.pinned {
		if until, ok := acc.unreachable[id]; ok && now.Before(until) {
			continue
		}
		if st.Files[id] == nil {
			st.Files[id] = &fileState{Activity: now, Since: now}
		}
	}
	type cand struct {
		id   string
		rank int // 0 changed, 1 pinned or hot, 2 warm
		last time.Time
	}
	var due []cand
	for id, fs := range st.Files {
		if until, ok := acc.unreachable[id]; ok && now.Before(until) {
			continue
		}
		age := now.Sub(fs.Activity)
		switch {
		case acc.dirty[id]:
			due = append(due, cand{id, 0, fs.Cursor})
		case c.pinned[id] || age < c.cfg.HotWindow:
			due = append(due, cand{id, 1, fs.Cursor})
		case age < c.cfg.ActiveWindow && now.Sub(fs.Cursor) >= c.cfg.WarmInterval:
			due = append(due, cand{id, 2, fs.Cursor})
		}
	}
	sort.Slice(due, func(i, j int) bool {
		if due[i].rank != due[j].rank {
			return due[i].rank < due[j].rank
		}
		return due[i].last.Before(due[j].last)
	})
	out := make([]string, 0, min(len(due), c.cfg.MaxFiles))
	for _, d := range due[:min(len(due), c.cfg.MaxFiles)] {
		out = append(out, d.id)
	}
	return out
}

// pending is a post to emit, decided under the lock and mapped after it.
type pending struct {
	comment Comment
	post    post
	edit    bool
	delete  bool
}

// listed is a post found in a listing.
type listed struct {
	comment Comment
	post    post
}

// pollFile lists a file's comments changed since its last poll (all of them in a
// full listing) and returns the events for what is new, edited or deleted. New
// posts by someone else wait for their author's verification (authors.go).
func (c *Connector) pollFile(ctx context.Context, acc *account, id string, now time.Time) ([]event.Message, error) {
	c.mu.Lock()
	st := c.state.account(acc.addr)
	fs := st.Files[id]
	if fs == nil {
		c.mu.Unlock()
		return nil, nil
	}
	full := fs.Cursor.IsZero() || now.Sub(fs.LastFull) >= c.cfg.FullEvery
	since := time.Time{}
	if !full {
		since = fs.Cursor.Add(-cursorOverlap)
		// Posts held or still looked up must be in the listing.
		if oldest := fs.oldestPending(); !oldest.IsZero() && oldest.Add(-cursorOverlap).Before(since) {
			since = oldest.Add(-cursorOverlap)
		}
	}
	c.mu.Unlock()

	comments, err := acc.api.Comments(ctx, id, since)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	fs = st.Files[id]
	if fs == nil { // removed meanwhile
		c.mu.Unlock()
		return nil, nil
	}
	if fs.Posts == nil {
		fs.Posts = map[string]string{}
	}
	if fs.Held == nil {
		fs.Held = map[string]time.Time{}
	}
	if fs.Unverified == nil {
		fs.Unverified = map[string]time.Time{}
	}
	var todo []pending
	seen := map[string]listed{}
	for _, cm := range comments {
		for _, p := range postsOf(cm) {
			k := p.key(cm.ID)
			seen[k] = listed{cm, p}
			old, known := fs.Posts[k]
			fp := p.fingerprint()
			_, held := fs.Held[k]
			switch {
			case p.deleted:
				if known {
					delete(fs.Posts, k)
					delete(fs.Unverified, k)
					if held {
						delete(fs.Held, k) // never emitted: nothing to delete
					} else {
						todo = append(todo, pending{comment: cm, post: p, delete: true})
					}
				}
			case !known:
				fs.Posts[k] = fp
				if p.created.Before(fs.Since) {
					break
				}
				if p.author.Me || fs.Authors[k] != "" {
					todo = append(todo, pending{comment: cm, post: p})
				} else {
					fs.Held[k] = p.created
				}
			case old != fp:
				fs.Posts[k] = fp
				if !held { // a held post goes out once, with its latest text
					todo = append(todo, pending{comment: cm, post: p, edit: true})
				}
			}
		}
		if cm.Modified.After(fs.Activity) {
			fs.Activity = cm.Modified
		}
	}
	// Which posts to ask the Activity API about: every held one, and the
	// unverified ones at most once a minute.
	ask := map[string]post{}
	postIDs := map[string]string{}
	var oldest time.Time
	want := func(k string) {
		l, ok := seen[k]
		if !ok {
			return
		}
		ask[k] = l.post
		postIDs[k] = l.post.postID(l.comment.ID)
		if oldest.IsZero() || l.post.created.Before(oldest) {
			oldest = l.post.created
		}
	}
	for k := range fs.Held {
		want(k)
	}
	if len(fs.Unverified) > 0 && now.Sub(fs.LastLookup) >= reresolveEvery {
		for k := range fs.Unverified {
			want(k)
		}
		fs.LastLookup = now
	}
	fs.Cursor = now
	if full {
		fs.LastFull = now
	}
	delete(acc.dirty, id)
	c.mu.Unlock()

	c.lookupAuthors(ctx, acc, id, ask, postIDs, oldest)

	c.mu.Lock()
	window, keep := c.verifyWindow(), c.reresolveFor()
	var upgrades []pending
	for k, created := range fs.Held {
		l, ok := seen[k]
		switch {
		case !ok:
			// Not in this listing (deleted meanwhile, or a listing error): give up
			// after the window, as for an unverified one.
			if now.Sub(created) >= keep {
				delete(fs.Held, k)
			}
		case fs.Authors[k] != "":
			delete(fs.Held, k)
			todo = append(todo, pending{comment: l.comment, post: l.post})
		case now.Sub(created) >= window:
			delete(fs.Held, k)
			fs.Unverified[k] = created
			todo = append(todo, pending{comment: l.comment, post: l.post})
		}
	}
	for k, created := range fs.Unverified {
		if fs.Authors[k] != "" {
			if l, ok := seen[k]; ok {
				delete(fs.Unverified, k)
				upgrades = append(upgrades, pending{comment: l.comment, post: l.post, edit: true})
			}
			continue
		}
		if now.Sub(created) >= keep {
			delete(fs.Unverified, k)
		}
	}
	file := fileInfo{ID: id, Name: fs.Name, MimeType: fs.MimeType}
	authors := maps.Clone(fs.Authors)
	c.mu.Unlock()

	if len(todo) == 0 && len(upgrades) == 0 {
		return nil, nil
	}
	who := c.resolver(ctx, acc, id, append(todo, upgrades...), authors, now)
	msgs := make([]event.Message, 0, len(todo)+len(upgrades))
	for _, t := range todo {
		m := mapPost(acc.addr, file, t.comment, t.post, who, event.SourceLive, now)
		switch {
		case t.delete:
			m.Deleted = true
			m.Text = ""
		case t.edit:
			at := t.post.modified
			if at.IsZero() || !at.After(t.post.created) {
				at = now
			}
			m.EditedTS = &at
		}
		msgs = append(msgs, m)
	}
	// A late verification is an edit of the stored post carrying its sender: the
	// store replaces an unverified (name:) sender with it.
	for _, t := range upgrades {
		m := mapPost(acc.addr, file, t.comment, t.post, who, event.SourceLive, now)
		at := now
		m.EditedTS = &at
		msgs = append(msgs, m)
	}
	return msgs, nil
}

// verifyWindow is how long a new post waits for its author; a negative
// VerifyWindow waits for nothing (one lookup, in the tick that finds the post).
func (c *Connector) verifyWindow() time.Duration {
	switch {
	case c.cfg.VerifyWindow < 0:
		return 0
	case c.cfg.VerifyWindow > 0:
		return c.cfg.VerifyWindow
	}
	return DefaultVerifyWindow
}

func (c *Connector) reresolveFor() time.Duration {
	if c.cfg.ReresolveFor > 0 {
		return c.cfg.ReresolveFor
	}
	return DefaultReresolveFor
}

// resolver names each post's sender: the account itself for its own posts, the
// verified Google account from the Activity API (authors), else unverified. The
// sharing list (read only when a post by someone else is about to be emitted, and
// cached for permsTTL) gives only a guessed address for the raw payload.
func (c *Connector) resolver(ctx context.Context, acc *account, fileID string, todo []pending, authors map[string]string, now time.Time) senderOf {
	needed := false
	for _, t := range todo {
		if !t.post.author.Me && t.post.author.DisplayName != "" {
			needed = true
			break
		}
	}
	var list []Permission
	if needed {
		c.mu.Lock()
		e, ok := acc.perms[fileID]
		c.mu.Unlock()
		if !ok || now.Sub(e.at) >= permsTTL {
			got, err := acc.api.Permissions(ctx, fileID)
			e = permEntry{at: now, list: got, error: err != nil}
			if err != nil {
				c.log.Debug("gdrive: sharing list unavailable; no address guesses", "account", acc.addr, "file", fileID, "err", err)
			}
			c.mu.Lock()
			acc.perms[fileID] = e
			c.mu.Unlock()
		}
		list = e.list
	}
	return func(cm Comment, p post) sender {
		if p.author.Me {
			return sender{ID: acc.addr, Verified: true}
		}
		s := sender{EmailGuess: emailByName(list, p.author.DisplayName)}
		if person := authors[p.key(cm.ID)]; person != "" {
			s.ID, s.Verified = person, true
		}
		return s
	}
}

// emailByName is the address of the one person on the sharing list with this
// display name; empty when nobody or several people have it.
func emailByName(list []Permission, name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return ""
	}
	found := ""
	for _, p := range list {
		if p.Deleted || p.Type != "user" || p.Email == "" || !strings.EqualFold(strings.TrimSpace(p.DisplayName), name) {
			continue
		}
		if found != "" && found != p.Email {
			return ""
		}
		found = p.Email
	}
	return found
}

// forget stops watching a file the account can no longer read.
func (c *Connector) forget(acc *account, id string, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.state.account(acc.addr).Files, id)
	delete(acc.dirty, id)
	delete(acc.perms, id)
	if c.pinned[id] {
		acc.unreachable[id] = now.Add(unreachableFor)
	}
	c.log.Info("gdrive: file no longer readable; not watched", "account", acc.addr, "file", id)
}

// prune drops files quiet for longer than ActiveWindow (they come back when they
// change) and stale sharing lists.
func (c *Connector) prune(acc *account, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, fs := range c.state.account(acc.addr).Files {
		if !c.pinned[id] && !acc.dirty[id] && now.Sub(fs.Activity) >= c.cfg.ActiveWindow {
			delete(c.state.account(acc.addr).Files, id)
		}
	}
	for id, e := range acc.perms {
		if now.Sub(e.at) >= permsTTL {
			delete(acc.perms, id)
		}
	}
}

// Backfill emits the comments of one file ("gdrive:<account>:<fileId>"), or of
// every watched file when chatID is empty, created since `since`.
func (c *Connector) Backfill(ctx context.Context, chatID string, since time.Time, out chan<- event.Message) error {
	type target struct{ acc, file string }
	var targets []target
	c.mu.Lock()
	if chatID == "" || chatID == "all" {
		for _, addr := range c.order {
			for id := range c.state.account(addr).Files {
				targets = append(targets, target{addr, id})
			}
		}
	} else {
		addr, file, ok := parseChatID(chatID)
		if !ok || c.accounts[addr] == nil {
			c.mu.Unlock()
			return fmt.Errorf("gdrive backfill: unknown account or malformed chat %q", chatID)
		}
		targets = append(targets, target{addr, file})
	}
	c.mu.Unlock()
	now := c.now().UTC()
	for _, t := range targets {
		acc := c.accounts[t.acc]
		comments, err := acc.api.Comments(ctx, t.file, time.Time{})
		if err != nil {
			if isGone(err) {
				continue
			}
			return err
		}
		c.mu.Lock()
		file := fileInfo{ID: t.file}
		if fs := c.state.account(t.acc).Files[t.file]; fs != nil {
			file.Name, file.MimeType = fs.Name, fs.MimeType
		}
		c.mu.Unlock()
		var todo []pending
		for _, cm := range comments {
			for _, p := range postsOf(cm) {
				if !p.deleted && !p.created.Before(since) {
					todo = append(todo, pending{comment: cm, post: p})
				}
			}
		}
		authors := c.backfillAuthors(ctx, acc, t.file, todo, since)
		who := c.resolver(ctx, acc, t.file, todo, authors, now)
		msgs := make([]event.Message, 0, len(todo))
		for _, p := range todo {
			msgs = append(msgs, mapPost(t.acc, file, p.comment, p.post, who, event.SourceBackfill, now))
		}
		c.emit(ctx, out, msgs)
	}
	return nil
}

// backfillAuthors looks up who wrote the posts of a backfill: the verified
// authors the connector already knows, and the Activity API for the rest.
func (c *Connector) backfillAuthors(ctx context.Context, acc *account, fileID string, todo []pending, since time.Time) map[string]string {
	authors := map[string]string{}
	c.mu.Lock()
	if fs := c.state.account(acc.addr).Files[fileID]; fs != nil {
		maps.Copy(authors, fs.Authors)
	}
	c.mu.Unlock()
	need := false
	for _, t := range todo {
		if !t.post.author.Me && authors[t.post.key(t.comment.ID)] == "" {
			need = true
			break
		}
	}
	if !need {
		return authors
	}
	from := time.Time{}
	if !since.IsZero() {
		from = since.Add(-lookupSlack)
	}
	acts, err := acc.api.CommentAuthors(ctx, fileID, from)
	if err != nil {
		c.log.Warn("gdrive backfill: author lookup failed; senders stay unverified", "account", acc.addr, "file", fileID, "err", err)
		return authors
	}
	found := authorsByPost(acts)
	for _, t := range todo {
		if a, ok := found[t.post.postID(t.comment.ID)]; ok && a.Person != "" {
			authors[t.post.key(t.comment.ID)] = a.Person
		}
	}
	return authors
}

// ChatMetadata names each watched file's chat after the file.
func (c *Connector) ChatMetadata(_ context.Context) ([]connectors.ChatMeta, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []connectors.ChatMeta
	for _, addr := range c.order {
		for id, fs := range c.state.account(addr).Files {
			if fs.Name != "" {
				out = append(out, connectors.ChatMeta{ChatID: chatID(addr, id), Title: fs.Name})
			}
		}
	}
	return out, nil
}

// Send is unsupported: the connector only reads.
func (c *Connector) Send(context.Context, connectors.SendRequest) (string, error) {
	return "", fmt.Errorf("send unsupported on gdrive (read-only)")
}

// React is unsupported: the connector only reads.
func (c *Connector) React(context.Context, string, string, string) error {
	return fmt.Errorf("react unsupported on gdrive (read-only)")
}

// Login checks each account's grant with a cheap call.
func (c *Connector) Login(ctx context.Context) (connectors.LoginStatus, error) {
	ok := 0
	for _, addr := range c.order {
		if _, err := c.accounts[addr].api.Me(ctx); err == nil {
			ok++
		} else {
			c.log.Warn("gdrive login: account check failed", "account", addr, "err", err)
		}
	}
	if ok == 0 {
		return connectors.LoginStatus{NeedsAuth: true, Detail: "gdrive: every account failed (re-consent needed)"}, fmt.Errorf("gdrive: no accounts authenticated")
	}
	return connectors.LoginStatus{Connected: true, Detail: fmt.Sprintf("gdrive: %d/%d account(s) authenticated", ok, len(c.order))}, nil
}

// Status reports the connection state without calling Google.
func (c *Connector) Status(context.Context) (connectors.LoginStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return connectors.LoginStatus{Connected: c.connected, Detail: fmt.Sprintf("gdrive: %d account(s) configured", len(c.order))}, nil
}

var (
	_ connectors.Connector            = (*Connector)(nil)
	_ connectors.ChatMetadataProvider = (*Connector)(nil)
)
