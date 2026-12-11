// Package granola implements a read-only switchboard Connector for Granola meeting
// notes, through Granola's public API (https://public-api.granola.ai, a personal API
// key created in the Granola app under Connect -> Personal API keys).
//
// Design:
//   - Each note is a chat of type "meeting", "granola:<note id>". It holds one message
//     with the note's summary ("granola:<note id>:summary") and one message per
//     speaker turn of its transcript ("granola:<note id>:t<n>"), so a meeting is
//     searchable and replayable like any conversation.
//   - The account is the key's owner, "granola:<owner email>", configured (-granola-owner):
//     the key also lists notes colleagues shared with its owner, so a note's own owner
//     is not the account. Only notes the configured owner owns speak as self; a shared
//     note's summary and its "me" turns are the colleague's. Without an owner the
//     connector does not start.
//   - Polling asks for notes updated after the last one seen (with an overlap), so a
//     note recorded while the recording machine was offline arrives when it is
//     summarised, whenever that is. A note is fetched again only when its updated_at
//     changed; ids are stable, so a refetched note replaces its earlier events (the
//     summary, and the turns when the transcript changed, are sent as edits).
//   - The key lives in a 0600 file, read per request and never logged. The state file
//     (cursor and the updated_at of each note seen) is private too.
//   - Read-only: Send and React are unsupported.
package granola

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/privatefs"
)

// Defaults for Config's zero values.
const (
	DefaultBaseURL      = "https://public-api.granola.ai"
	DefaultPollInterval = 10 * time.Minute
	MinPollInterval     = time.Minute
	DefaultLookback     = 30 * 24 * time.Hour
	overlap             = 6 * time.Hour // re-ask a little before the cursor: clocks and late summaries
	pageSize            = 30
	maxPagesPerTick     = 40
	maxNotesPerTick     = 60
	maxBackoff          = time.Hour
	maxSeen             = 5000
	// requestGap keeps well under the API's sustained 5 requests a second.
	requestGap = 300 * time.Millisecond
)

// Config configures the connector.
type Config struct {
	BaseURL   string // default DefaultBaseURL
	TokenFile string // file holding the personal API key
	// Owner is the email of the key's owner (required): the account, and the
	// only note owner whose words are self.
	Owner        string
	StatePath    string // default ~/.switchboard/granola-state.json
	PollInterval time.Duration
	// Lookback is how far back the first run (no cursor yet) and Backfill reach.
	Lookback   time.Duration
	HTTPClient *http.Client
	Logger     *slog.Logger
}

type stateFile struct {
	Owner  string            `json:"owner,omitempty"`  // the key owner's email
	Cursor string            `json:"cursor,omitempty"` // newest updated_at handled, RFC 3339
	Seen   map[string]string `json:"seen,omitempty"`   // note id -> updated_at handled
	Titles map[string]string `json:"titles,omitempty"` // note id -> chat title
	// Transcripts: note id -> signature of the transcript sent (see transcriptSig).
	Transcripts map[string]string `json:"transcripts,omitempty"`
}

// Connector is the Granola implementation of connectors.Connector.
type Connector struct {
	cfg  Config
	http *http.Client
	log  *slog.Logger

	mu        sync.Mutex
	retry     connectors.StoreRetry
	state     stateFile
	connected bool
	lastErr   error
	lastCall  time.Time
}

var (
	_ connectors.Connector            = (*Connector)(nil)
	_ connectors.ChatMetadataProvider = (*Connector)(nil)
)

// DefaultStatePath is where the connector keeps its cursor.
func DefaultStatePath() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".switchboard", "granola-state.json")
}

// New validates cfg and loads the saved state.
func New(cfg Config) (*Connector, error) {
	cfg.BaseURL = strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	if u, err := url.Parse(cfg.BaseURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("granola: bad base URL %q", cfg.BaseURL)
	}
	if cfg.TokenFile == "" {
		return nil, errors.New("granola: token file is required")
	}
	cfg.Owner = strings.TrimSpace(cfg.Owner)
	if cfg.Owner == "" || !strings.Contains(cfg.Owner, "@") {
		// Shared notes are listed too: without knowing whose key it is, a
		// colleague's note would be filed as the owner's own words.
		return nil, errors.New("granola: the key owner's email is required (-granola-owner)")
	}
	if cfg.StatePath == "" {
		cfg.StatePath = DefaultStatePath()
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	cfg.PollInterval = max(cfg.PollInterval, MinPollInterval)
	if cfg.Lookback <= 0 {
		cfg.Lookback = DefaultLookback
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	c := &Connector{cfg: cfg, http: client, log: cfg.Logger}
	b, err := privatefs.ReadSecret(cfg.StatePath)
	switch {
	case os.IsNotExist(err):
	case err != nil:
		return nil, fmt.Errorf("granola: read state: %w", err)
	default:
		if err := json.Unmarshal(b, &c.state); err != nil {
			return nil, fmt.Errorf("granola: parse state: %w", err)
		}
	}
	c.state.Owner = cfg.Owner
	return c, nil
}

// Name implements connectors.Connector.
func (c *Connector) Name() string { return event.PlatformGranola }

// Connect polls until ctx ends. Errors back off; they never end the loop.
func (c *Connector) Connect(ctx context.Context, out chan<- event.Message) error {
	backoff := c.cfg.PollInterval
	for {
		err := c.Tick(ctx, out)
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
			c.log.Warn("granola: poll failed; backing off", "err", err, "wait", wait)
		} else {
			backoff = c.cfg.PollInterval
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
}

// errAuth marks a refused key: Status reports it as needing setup.
var errAuth = errors.New("API key refused")

// errTooLarge is Granola's TRANSCRIPT_TOO_LARGE: page the transcript instead.
var errTooLarge = errors.New("transcript too large")

// errGone is a note the key can no longer read (or that has no summary any more).
var errGone = errors.New("note not found")

func (c *Connector) get(ctx context.Context, path string, into any) error {
	c.mu.Lock()
	wait := requestGap - time.Since(c.lastCall)
	c.mu.Unlock()
	if wait > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	tok, err := os.ReadFile(c.cfg.TokenFile)
	if err != nil {
		return fmt.Errorf("read token file: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.cfg.BaseURL+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(tok)))
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	c.mu.Lock()
	c.lastCall = time.Now()
	c.mu.Unlock()
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return err
	}
	route := strings.SplitN(path, "?", 2)[0]
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden:
		return fmt.Errorf("%s: HTTP %d: %w", route, resp.StatusCode, errAuth)
	case http.StatusRequestEntityTooLarge:
		return fmt.Errorf("%s: %w", route, errTooLarge)
	case http.StatusNotFound:
		return fmt.Errorf("%s: %w", route, errGone)
	default:
		return fmt.Errorf("%s: HTTP %d", route, resp.StatusCode)
	}
	return json.Unmarshal(body, into)
}

// listChanged returns the summaries of notes updated after `after`, every page.
func (c *Connector) listChanged(ctx context.Context, after time.Time) ([]NoteSummary, error) {
	var all []NoteSummary
	cursor := ""
	for i := 0; i < maxPagesPerTick; i++ {
		q := url.Values{}
		q.Set("page_size", fmt.Sprint(pageSize))
		q.Set("updated_after", after.UTC().Format(time.RFC3339))
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		var p listPage
		if err := c.get(ctx, "/v1/notes?"+q.Encode(), &p); err != nil {
			return nil, err
		}
		all = append(all, p.Notes...)
		if !p.HasMore || p.Cursor == nil || *p.Cursor == "" || *p.Cursor == cursor {
			break
		}
		cursor = *p.Cursor
	}
	return all, nil
}

// fetch reads one note in full, its transcript included (paged when too large).
func (c *Connector) fetch(ctx context.Context, id string) (Note, error) {
	var n Note
	err := c.get(ctx, "/v1/notes/"+url.PathEscape(id)+"?include=transcript", &n)
	if errors.Is(err, errTooLarge) {
		if err = c.get(ctx, "/v1/notes/"+url.PathEscape(id), &n); err != nil {
			return Note{}, err
		}
		n.Transcript, err = c.transcript(ctx, id)
	}
	return n, err
}

func (c *Connector) transcript(ctx context.Context, id string) ([]TranscriptItem, error) {
	var all []TranscriptItem
	cursor := ""
	for i := 0; i < 200; i++ {
		q := url.Values{}
		q.Set("page_size", "200")
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		var p transcriptPage
		if err := c.get(ctx, "/v1/notes/"+url.PathEscape(id)+"/transcript?"+q.Encode(), &p); err != nil {
			return nil, err
		}
		all = append(all, p.Transcript...)
		if !p.HasMore || p.Cursor == nil || *p.Cursor == "" || *p.Cursor == cursor {
			break
		}
		cursor = *p.Cursor
	}
	return all, nil
}

// Tick takes in every note changed since the cursor (bounded per tick; the rest
// follow on the next one).
func (c *Connector) Tick(ctx context.Context, out chan<- event.Message) error {
	c.mu.Lock()
	after := time.Now().Add(-c.cfg.Lookback)
	if t, err := time.Parse(time.RFC3339, c.state.Cursor); err == nil {
		after = t.Add(-overlap)
	}
	c.mu.Unlock()
	return c.takeIn(ctx, after, event.SourceLive, out, true)
}

// takeIn lists the notes changed after `after` and emits those not yet handled at
// their current updated_at (all of them when !onlyNew), oldest change first, saving
// the state after each note.
func (c *Connector) takeIn(ctx context.Context, after time.Time, source string, out chan<- event.Message, onlyNew bool) error {
	notes, err := c.listChanged(ctx, after)
	if err != nil {
		return err
	}
	sortByUpdated(notes)
	done := 0
	for _, s := range notes {
		if done >= maxNotesPerTick {
			break
		}
		c.mu.Lock()
		seen := c.state.Seen[s.ID]
		c.mu.Unlock()
		if onlyNew && seen == s.UpdatedAt {
			continue
		}
		if s.DeletedAt != nil {
			c.markSeen(s, "", "")
			continue
		}
		n, err := c.fetch(ctx, s.ID)
		if errors.Is(err, errGone) {
			c.markSeen(s, "", "")
			continue
		}
		if err != nil {
			return err
		}
		done++
		msgs, sig := toMessages(n, source, c.cfg.Owner, c.sentSig(n.ID))
		// The note counts as seen, and the cursor moves past it, only once its
		// messages are stored: a restart in between takes it in again.
		if err := c.retry.Settle(c.log, "granola", n.ID+"@"+s.UpdatedAt, connectors.EmitStored(ctx, out, msgs)); err != nil {
			return err
		}
		if err := c.markSeen(s, chatTitle(n), sig); err != nil {
			return err
		}
	}
	return nil
}

// sentSig is the transcript signature last sent for a note ("" if none).
func (c *Connector) sentSig(id string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state.Transcripts[id]
}

func (c *Connector) markSeen(s NoteSummary, title, sig string) error {
	c.mu.Lock()
	if c.state.Seen == nil || len(c.state.Seen) > maxSeen {
		c.state.Seen = map[string]string{}
	}
	if c.state.Titles == nil || len(c.state.Titles) > maxSeen {
		c.state.Titles = map[string]string{}
	}
	if c.state.Transcripts == nil || len(c.state.Transcripts) > maxSeen {
		c.state.Transcripts = map[string]string{}
	}
	c.state.Seen[s.ID] = s.UpdatedAt
	if title != "" {
		c.state.Titles[s.ID] = title
	}
	if sig != "" {
		c.state.Transcripts[s.ID] = sig
	}
	if t, err := time.Parse(time.RFC3339Nano, s.UpdatedAt); err == nil {
		if cur, err := time.Parse(time.RFC3339, c.state.Cursor); err != nil || t.After(cur) {
			c.state.Cursor = t.UTC().Format(time.RFC3339)
		}
	}
	c.mu.Unlock()
	return c.saveState()
}

// saveState writes the state file.
func (c *Connector) saveState() error {
	c.mu.Lock()
	b, err := json.Marshal(c.state)
	c.mu.Unlock()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(c.cfg.StatePath), 0o700); err != nil {
		return err
	}
	return privatefs.WriteFile(c.cfg.StatePath, b)
}

// Backfill re-reads every note changed since `since` (Lookback when zero) and
// emits them again as backfill. A chat id narrows it to that note.
func (c *Connector) Backfill(ctx context.Context, chatID string, since time.Time, out chan<- event.Message) error {
	if id, ok := strings.CutPrefix(chatID, event.PlatformGranola+":"); ok && id != "" {
		n, err := c.fetch(ctx, id)
		if err != nil {
			return err
		}
		msgs, sig := toMessages(n, event.SourceBackfill, c.cfg.Owner, c.sentSig(n.ID))
		// The transcript counts as sent only once its turns are stored: otherwise
		// a turn that failed to store would never be sent again, since later
		// ticks emit only turns that differ from the recorded signature.
		if err := connectors.EmitStored(ctx, out, msgs); err != nil {
			return err
		}
		if sig == "" {
			return nil
		}
		c.mu.Lock()
		if c.state.Transcripts == nil || len(c.state.Transcripts) > maxSeen {
			c.state.Transcripts = map[string]string{}
		}
		c.state.Transcripts[n.ID] = sig
		c.mu.Unlock()
		return c.saveState()
	}
	if since.IsZero() {
		since = time.Now().Add(-c.cfg.Lookback)
	}
	return c.takeIn(ctx, since, event.SourceBackfill, out, false)
}

// ChatMetadata names the meetings seen.
func (c *Connector) ChatMetadata(_ context.Context) ([]connectors.ChatMeta, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]connectors.ChatMeta, 0, len(c.state.Titles))
	for id, title := range c.state.Titles {
		out = append(out, connectors.ChatMeta{ChatID: chatID(id), Title: title})
	}
	return out, nil
}

// Send is unsupported: the connector only reads.
func (c *Connector) Send(context.Context, connectors.SendRequest) (string, error) {
	return "", errors.New("send not supported on granola (read-only connector)")
}

// React is unsupported.
func (c *Connector) React(context.Context, string, string, string) error {
	return errors.New("react not supported on granola (read-only connector)")
}

// Login reports the status; the key is created in the Granola app.
func (c *Connector) Login(ctx context.Context) (connectors.LoginStatus, error) { return c.Status(ctx) }

// Status reports whether the last poll worked.
func (c *Connector) Status(context.Context) (connectors.LoginStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.connected:
		return connectors.LoginStatus{Connected: true, Detail: "granola: polling"}, nil
	case c.lastErr != nil:
		return connectors.LoginStatus{NeedsAuth: errors.Is(c.lastErr, errAuth), Detail: "granola: " + c.lastErr.Error()}, nil
	}
	return connectors.LoginStatus{Detail: "granola: starting"}, nil
}
