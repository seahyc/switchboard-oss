// Package larkdocs archives what happens in the Lark documents and Bases that the
// Lark app's bot follows: record and field changes in a Base, edits and renames
// of a document, collaborators added, and comments that mention the bot.
//
// Design:
//   - The bot is treated like a person who was given access. When someone shares
//     a document or Base with the bot, Lark sends the bot a direct message with
//     its link (`?from=auth_notice`); any link in a message addressed to the bot,
//     and any comment that mentions it, makes the bot follow that file. Following
//     is Lark's per-file event subscription (POST /drive/v1/files/<token>/subscribe),
//     made as the app, or as the connector's user when Lark refuses the app (Lark
//     lets the app subscribe only where it can manage the file).
//   - Events arrive on the Lark connector's long connection (the app's), which
//     hands them here (Event). Each becomes a system message in the chat
//     "larkdocs:<file token>" (chat type "doc"), with the changed fields named
//     and their old and new values, who made the change, and for a Base record
//     its current fields, so a watcher can match "Status became Verification"
//     without another call.
//   - Following (or failing to follow) a file is itself an event, so the bot
//     learns that it now follows a Base, or that it needs "Can manage" access.
//   - Subscriptions are checked again every ResubscribeEvery. State (followed
//     files) is in a private file.
//   - Read-only: Send and React are unsupported. The bot comments on a record or
//     writes fields with its own narrow tools, never through this connector.
package larkdocs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/privatefs"
)

// Event types the app's connection carries for followed files (enable them in
// the Lark developer console, Events and callbacks).
const (
	EventRecordChanged = "drive.file.bitable_record_changed_v1"
	EventFieldChanged  = "drive.file.bitable_field_changed_v1"
	EventEdited        = "drive.file.edit_v1"
	EventTitleUpdated  = "drive.file.title_updated_v1"
	EventMemberAdded   = "drive.file.permission_member_added_v1"
	EventCommentNotice = "drive.notice.comment_add_v1"
)

// EventTypes lists every event type this connector reads.
var EventTypes = []string{EventRecordChanged, EventFieldChanged, EventEdited, EventTitleUpdated, EventMemberAdded, EventCommentNotice}

// Defaults.
const (
	DefaultResubscribeEvery = 24 * time.Hour
	tickEvery               = 30 * time.Second
	maxQueue                = 1000
	maxRecordsPerEvent      = 20
	maxFollowsPerTick       = 20
	maxFollowed             = 500
	fieldsTTL               = 10 * time.Minute
	maxValue                = 500
)

// Caller makes one Lark Open API call and returns the answer's "data" (Lark
// answers with {code, msg, data}). asUser makes it with the connector's user
// token instead of the app's tenant token. A non-zero code is a *Refused.
type Caller interface {
	Call(ctx context.Context, method, path string, query map[string]string, body any, asUser bool) (json.RawMessage, error)
}

// Refused is Lark's own refusal of a call (a non-zero code).
type Refused struct {
	Code int
	Msg  string
}

func (e *Refused) Error() string { return fmt.Sprintf("lark refused: code=%d msg=%s", e.Code, e.Msg) }

// Lark's answer to a subscription the caller may not make (the app needs to
// manage the file).
const codeSubscribeForbidden = 1069603

// Config configures the connector.
type Config struct {
	API       Caller
	AppID     string // the app whose bot this is; the account is "larkdocs:<app id>"
	StatePath string // default ~/.switchboard/larkdocs-state.json
	// BotOpenID returns the bot's open_id (changes it makes are its own).
	BotOpenID func(context.Context) string
	// BotName returns the bot's own name (the app's name), so a mention of the
	// bot reads as its name rather than its open_id. Optional.
	BotName func(context.Context) string
	// Name returns a person's name for an open_id ("" when unknown).
	Name func(context.Context, string) string
	// WebHost is the tenant's web host for links, e.g. "example.larksuite.com"
	// (learned from shared links when empty).
	WebHost          string
	ResubscribeEvery time.Duration
	Logger           *slog.Logger
	Now              func() time.Time
}

// Follow is one file the bot follows.
type Follow struct {
	Type    string    `json:"type"` // bitable, docx, sheet, doc, file
	Title   string    `json:"title,omitempty"`
	URL     string    `json:"url,omitempty"`
	By      string    `json:"by,omitempty"`  // open_id of who shared it, when known
	Via     string    `json:"via,omitempty"` // app | user
	Status  string    `json:"status"`        // on | refused | error
	Error   string    `json:"error,omitempty"`
	Since   time.Time `json:"since"`
	Checked time.Time `json:"checked"`
}

type stateFile struct {
	Follows map[string]*Follow `json:"follows"`
	WebHost string             `json:"web_host,omitempty"`
}

type queued struct {
	typ  string
	body []byte
	at   time.Time
}

type followReq struct {
	token, typ, by, via string
}

type fieldInfo struct {
	name    string
	typ     int
	options map[string]string // option id -> name
}

type tableInfo struct {
	at     time.Time
	name   string
	fields map[string]fieldInfo
}

// Connector is the Lark documents implementation of connectors.Connector.
type Connector struct {
	cfg Config
	log *slog.Logger
	now func() time.Time

	mu        sync.Mutex
	state     stateFile
	queue     []queued
	follows   []followReq
	tables    map[string]tableInfo // "<base>/<table>"
	unstored  []event.Message      // messages that failed to store, tried again next tick (StoreRetry)
	retry     connectors.StoreRetry
	connected bool
	lastErr   error
	wake      chan struct{}
}

var _ connectors.Connector = (*Connector)(nil)

// DefaultStatePath is where the connector keeps the files it follows.
func DefaultStatePath() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".switchboard", "larkdocs-state.json")
}

// New validates cfg and loads the saved state.
func New(cfg Config) (*Connector, error) {
	if cfg.API == nil {
		return nil, errors.New("larkdocs: an API caller is required")
	}
	if strings.TrimSpace(cfg.AppID) == "" {
		return nil, errors.New("larkdocs: the app id is required")
	}
	if cfg.StatePath == "" {
		cfg.StatePath = DefaultStatePath()
	}
	if cfg.ResubscribeEvery <= 0 {
		cfg.ResubscribeEvery = DefaultResubscribeEvery
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	c := &Connector{cfg: cfg, log: cfg.Logger, now: cfg.Now, tables: map[string]tableInfo{}, wake: make(chan struct{}, 1)}
	b, err := privatefs.ReadSecret(cfg.StatePath)
	switch {
	case os.IsNotExist(err):
	case err != nil:
		return nil, fmt.Errorf("larkdocs: read state: %w", err)
	default:
		if err := json.Unmarshal(b, &c.state); err != nil {
			return nil, fmt.Errorf("larkdocs: parse state: %w", err)
		}
	}
	if c.state.Follows == nil {
		c.state.Follows = map[string]*Follow{}
	}
	if c.state.WebHost == "" {
		c.state.WebHost = cfg.WebHost
	}
	return c, nil
}

// Name implements connectors.Connector.
func (c *Connector) Name() string { return event.PlatformLarkDocs }

// AccountID is the bot's account.
func (c *Connector) AccountID() string { return event.PlatformLarkDocs + ":" + c.cfg.AppID }

// Event takes one event the app's connection received (its whole body).
func (c *Connector) Event(eventType string, body []byte) {
	c.mu.Lock()
	if len(c.queue) < maxQueue {
		c.queue = append(c.queue, queued{typ: eventType, body: append([]byte(nil), body...), at: c.now().UTC()})
	}
	c.mu.Unlock()
	c.poke()
}

func (c *Connector) poke() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// linkRE matches links to Lark documents, Bases, sheets and wiki pages.
var linkRE = regexp.MustCompile(`https://([A-Za-z0-9.-]+\.(?:larksuite\.com|feishu\.cn|larkoffice\.com))/(base|docx|sheets|docs|wiki|file)/([A-Za-z0-9]{20,})`)

// typeOfPath is the drive file type of a link's path segment.
var typeOfPath = map[string]string{"base": "bitable", "docx": "docx", "sheets": "sheet", "docs": "doc", "file": "file", "wiki": "wiki"}

// Links returns the followable files linked in text as (type, token) pairs, in
// order and without repeats, and the web host they were on.
func Links(text string) (out [][2]string, host string) {
	seen := map[string]bool{}
	for _, m := range linkRE.FindAllStringSubmatch(text, -1) {
		if host == "" {
			host = m[1]
		}
		t := typeOfPath[m[2]]
		if t == "" || seen[m[3]] {
			continue
		}
		seen[m[3]] = true
		out = append(out, [2]string{t, m[3]})
	}
	return out, host
}

// FollowLinks follows the files linked in a message addressed to the bot (a
// share notice, or someone sending the bot a link). by is the sender's open_id.
func (c *Connector) FollowLinks(text, by string) int {
	links, host := Links(text)
	if len(links) == 0 {
		return 0
	}
	c.mu.Lock()
	if c.state.WebHost == "" && host != "" {
		c.state.WebHost = host
	}
	n := 0
	for _, l := range links {
		if f := c.state.Follows[l[1]]; f != nil && f.Status == "on" {
			continue
		}
		c.follows = append(c.follows, followReq{token: l[1], typ: l[0], by: by, via: "link"})
		n++
	}
	c.mu.Unlock()
	if n > 0 {
		c.poke()
	}
	return n
}

// Follows lists the files followed, by token.
func (c *Connector) Follows() map[string]Follow {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]Follow, len(c.state.Follows))
	for k, v := range c.state.Follows {
		out[k] = *v
	}
	return out
}

// Connect handles queued events and follow requests until ctx ends.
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
			c.log.Warn("larkdocs: tick failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.wake:
		case <-time.After(tickEvery):
		}
	}
}

// Tick follows what was asked, checks old subscriptions, and turns queued
// events into messages. Exported for tests.
func (c *Connector) Tick(ctx context.Context, out chan<- event.Message) error {
	c.mu.Lock()
	reqs := c.follows
	c.follows = nil
	evs := c.queue
	c.queue = nil
	now := c.now().UTC()
	for tok, f := range c.state.Follows {
		if f.Status == "on" && now.Sub(f.Checked) >= c.cfg.ResubscribeEvery {
			reqs = append(reqs, followReq{token: tok, typ: f.Type, by: f.By, via: "recheck"})
		}
	}
	c.mu.Unlock()

	c.mu.Lock()
	msgs := c.unstored
	c.unstored = nil
	c.mu.Unlock()
	if len(reqs) > maxFollowsPerTick {
		c.mu.Lock()
		c.follows = append(c.follows, reqs[maxFollowsPerTick:]...)
		c.mu.Unlock()
		reqs = reqs[:maxFollowsPerTick]
	}
	for _, r := range reqs {
		if m, ok := c.follow(ctx, r); ok {
			msgs = append(msgs, m)
		}
	}
	for _, q := range evs {
		msgs = append(msgs, c.toMessages(ctx, q)...)
	}
	if err := c.saveState(); err != nil {
		c.log.Warn("larkdocs: save state", "err", err)
	}
	if len(msgs) == 0 {
		return nil
	}
	// Lark does not send these events again, so messages that failed to store are kept and sent again next tick,
	// until StoreRetry gives them up (a constraint error would otherwise hold them forever).
	err := c.retry.Settle(c.log, "larkdocs", msgs[0].ID, connectors.EmitStored(ctx, out, msgs))
	if err != nil {
		c.mu.Lock()
		c.unstored = append(msgs, c.unstored...)
		c.mu.Unlock()
	}
	return err
}

// follow subscribes to one file's events and returns the event that says so,
// when the bot's standing on the file changed.
func (c *Connector) follow(ctx context.Context, r followReq) (event.Message, bool) {
	token, typ := r.token, r.typ
	if typ == "wiki" {
		t, ty, err := c.wikiNode(ctx, token)
		if err != nil {
			c.log.Warn("larkdocs: wiki node", "err", err)
			return event.Message{}, false
		}
		token, typ = t, ty
	}
	if typ != "bitable" && typ != "docx" && typ != "sheet" && typ != "doc" && typ != "file" {
		return event.Message{}, false
	}
	now := c.now().UTC()
	via := "app"
	err := c.subscribe(ctx, token, typ, false)
	var ref *Refused
	if errors.As(err, &ref) {
		// The app may subscribe only where it can manage the file; the user may
		// where they can (the events still come to the app).
		if uerr := c.subscribe(ctx, token, typ, true); uerr == nil {
			err, via = nil, "user"
		}
	}
	title, link := c.meta(ctx, token, typ)
	c.mu.Lock()
	f := c.state.Follows[token]
	prev := ""
	if f == nil {
		if len(c.state.Follows) >= maxFollowed {
			c.mu.Unlock()
			c.log.Warn("larkdocs: follow limit reached", "token", token)
			return event.Message{}, false
		}
		f = &Follow{Type: typ, By: r.by, Since: now}
		c.state.Follows[token] = f
	} else {
		prev = f.Status
	}
	if title != "" {
		f.Title = title
	}
	if link != "" {
		f.URL = link
	}
	f.Checked = now
	switch {
	case err == nil:
		f.Status, f.Via, f.Error = "on", via, ""
	case errors.As(err, &ref):
		f.Status, f.Error = "refused", err.Error()
	default:
		f.Status, f.Error = "error", err.Error()
	}
	snapshot := *f
	c.mu.Unlock()
	c.log.Info("larkdocs: follow", "token", token, "type", typ, "status", snapshot.Status, "via", snapshot.Via, "err", snapshot.Error)
	if snapshot.Status == prev || snapshot.Status == "error" && prev != "" {
		return event.Message{}, false
	}
	return c.followMessage(ctx, token, snapshot, r.via, now), true
}

func (c *Connector) subscribe(ctx context.Context, token, typ string, asUser bool) error {
	_, err := c.cfg.API.Call(ctx, "POST", "/open-apis/drive/v1/files/"+token+"/subscribe", map[string]string{"file_type": typ}, nil, asUser)
	return err
}

func (c *Connector) wikiNode(ctx context.Context, token string) (string, string, error) {
	data, err := c.cfg.API.Call(ctx, "GET", "/open-apis/wiki/v2/spaces/get_node", map[string]string{"token": token}, nil, false)
	if err != nil {
		return "", "", err
	}
	var r struct {
		Node struct {
			ObjToken string `json:"obj_token"`
			ObjType  string `json:"obj_type"`
		} `json:"node"`
	}
	if err := json.Unmarshal(data, &r); err != nil || r.Node.ObjToken == "" {
		return "", "", fmt.Errorf("larkdocs: wiki node %s unreadable", token)
	}
	return r.Node.ObjToken, r.Node.ObjType, nil
}

// meta is a file's title and web link (best effort).
func (c *Connector) meta(ctx context.Context, token, typ string) (string, string) {
	body := map[string]any{"request_docs": []map[string]string{{"doc_token": token, "doc_type": typ}}, "with_url": true}
	data, err := c.cfg.API.Call(ctx, "POST", "/open-apis/drive/v1/metas/batch_query", nil, body, false)
	if err != nil {
		return "", ""
	}
	var r struct {
		Metas []struct {
			Title string `json:"title"`
			URL   string `json:"url"`
		} `json:"metas"`
	}
	if json.Unmarshal(data, &r) != nil || len(r.Metas) == 0 {
		return "", ""
	}
	return r.Metas[0].Title, r.Metas[0].URL
}

// table returns a Base table's name and fields (cached).
func (c *Connector) table(ctx context.Context, base, table string) tableInfo {
	key := base + "/" + table
	c.mu.Lock()
	t, ok := c.tables[key]
	c.mu.Unlock()
	if ok && c.now().Sub(t.at) < fieldsTTL {
		return t
	}
	t = tableInfo{at: c.now(), fields: map[string]fieldInfo{}}
	data, err := c.cfg.API.Call(ctx, "GET", "/open-apis/bitable/v1/apps/"+base+"/tables/"+table+"/fields", map[string]string{"page_size": "100"}, nil, false)
	if err == nil {
		var r struct {
			Items []struct {
				ID       string `json:"field_id"`
				Name     string `json:"field_name"`
				Type     int    `json:"type"`
				Property struct {
					Options []struct {
						ID   string `json:"id"`
						Name string `json:"name"`
					} `json:"options"`
				} `json:"property"`
			} `json:"items"`
		}
		if json.Unmarshal(data, &r) == nil {
			for _, it := range r.Items {
				fi := fieldInfo{name: it.Name, typ: it.Type}
				if len(it.Property.Options) > 0 {
					fi.options = map[string]string{}
					for _, o := range it.Property.Options {
						fi.options[o.ID] = o.Name
					}
				}
				t.fields[it.ID] = fi
			}
		}
	}
	if data, err := c.cfg.API.Call(ctx, "GET", "/open-apis/bitable/v1/apps/"+base+"/tables", map[string]string{"page_size": "100"}, nil, false); err == nil {
		var r struct {
			Items []struct {
				ID   string `json:"table_id"`
				Name string `json:"name"`
			} `json:"items"`
		}
		if json.Unmarshal(data, &r) == nil {
			for _, it := range r.Items {
				if it.ID == table {
					t.name = it.Name
				}
			}
		}
	}
	c.mu.Lock()
	c.tables[key] = t
	c.mu.Unlock()
	return t
}

// record returns a Base record's current fields, flattened to text.
func (c *Connector) record(ctx context.Context, base, table, record string) map[string]string {
	data, err := c.cfg.API.Call(ctx, "GET", "/open-apis/bitable/v1/apps/"+base+"/tables/"+table+"/records/"+record, nil, nil, false)
	if err != nil {
		return nil
	}
	var r struct {
		Record struct {
			Fields map[string]json.RawMessage `json:"fields"`
		} `json:"record"`
	}
	if json.Unmarshal(data, &r) != nil {
		return nil
	}
	out := map[string]string{}
	for k, v := range r.Record.Fields {
		out[k] = clip(flatten(v, nil), maxValue)
	}
	return out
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

func (c *Connector) webHost() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state.WebHost
}

// Backfill implements connectors.Connector: Lark keeps no history of these
// events, so there is nothing to fetch.
func (c *Connector) Backfill(context.Context, string, time.Time, chan<- event.Message) error {
	return nil
}

// Send implements connectors.Connector (unsupported).
func (c *Connector) Send(context.Context, connectors.SendRequest) (string, error) {
	return "", errors.New("larkdocs: read-only connector")
}

// React implements connectors.Connector (unsupported).
func (c *Connector) React(context.Context, string, string, string) error {
	return errors.New("larkdocs: read-only connector")
}

// Login implements connectors.Connector.
func (c *Connector) Login(ctx context.Context) (connectors.LoginStatus, error) { return c.Status(ctx) }

// Status implements connectors.Connector.
func (c *Connector) Status(context.Context) (connectors.LoginStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	on, other := 0, 0
	for _, f := range c.state.Follows {
		if f.Status == "on" {
			on++
		} else {
			other++
		}
	}
	detail := fmt.Sprintf("following %d files (%d not followable)", on, other)
	if c.lastErr != nil {
		detail += "; last error: " + c.lastErr.Error()
	}
	return connectors.LoginStatus{Connected: c.connected, Detail: detail}, nil
}

// sortedKeys returns m's keys in order.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
