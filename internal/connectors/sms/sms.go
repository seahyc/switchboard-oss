// Package sms is a Connector that takes in the owner's text messages: their phone posts each one
// as it arrives (an iPhone Shortcuts automation, say), and a second device may post the ones the
// phone missed.
//
// Design:
//   - It listens on an address of its own that serves one thing, POST /sms. A reverse proxy can
//     put that in public without any path to the rest of the API.
//   - A sending device has a feed name and a token, "sms.<feed>.<random>". The keys file holds only
//     hashes, and is read again when it changes: a removed key stops at its next post.
//   - The token can only add texts. Every accepted post gets the same answer, so it tells nothing
//     about what is stored.
//   - One-time codes are blanked and links cut to their site before a text is stored or logged
//     (codes.go).
//   - A sender is a chat ("sms:<member>:<sender>"). Nobody verifies a sender's name.
//   - Texts are deleted after Config.Keep.
//   - Texts are private: run this in a daemon with its own database and its own system user.
package sms

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/privatefs"
	"github.com/seahyc/switchboard-oss/internal/store"
)

const (
	// DefaultKeep is how long a text is kept.
	DefaultKeep = 365 * 24 * time.Hour

	maxBytes  = 16 << 10
	maxText   = 4000
	maxSender = 128
	// perMinute is far above any real burst: a phone does not post a refused text again.
	perMinute = 120
	// sameText is how far apart the same words count as one text, posted twice or by two devices. Kept
	// short: storing a text twice costs little, losing one that only looks the same costs more.
	sameText = time.Minute
	// maxAge: a second device may bring a text the phone missed days later.
	maxAge      = 30 * 24 * time.Hour
	futureSlack = 5 * time.Minute
	silentAfter = 48 * time.Hour
	storeWait   = 20 * time.Second
)

// Archive is what the connector asks of the message store.
type Archive interface {
	HasText(ctx context.Context, platform, account, text string, from, to time.Time) (bool, error)
	ForgetBefore(ctx context.Context, platform string, cutoff time.Time) (int, error)
}

// Config configures the connector.
type Config struct {
	Addr      string // loopback or private address to listen on
	KeysFile  string // private file, a line per device: <feed>:<member>:sha256=<hash of its token>
	StatePath string // private file remembering when a text last came, for the notice that they stopped
	Keep      time.Duration
	Archive   Archive
	Logger    *slog.Logger
}

type feed struct {
	name, member string
	hash         []byte
}

type state struct {
	// Last is when the first feed in the keys file, the phone, last delivered a text.
	Last time.Time `json:"last"`
	Told bool      `json:"told,omitempty"`
}

// Connector is the text message implementation of connectors.Connector.
type Connector struct {
	cfg Config
	log *slog.Logger
	now func() time.Time

	mu     sync.Mutex // guards the fields below, and lets one text in at a time
	keys   string     // the keys file as last seen
	feeds  []feed
	paused bool
	hits   map[string][]time.Time
	state  state
	out    chan<- event.Message
	err    error
}

var _ connectors.Connector = (*Connector)(nil)

// New checks cfg and loads the saved state.
func New(cfg Config) (*Connector, error) {
	host, _, err := net.SplitHostPort(cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("sms: listen address: %w", err)
	}
	if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback() && !ip.IsPrivate()) {
		return nil, errors.New("sms: the listener must bind to a loopback or private address; put a reverse proxy with TLS in front")
	}
	if cfg.KeysFile == "" || cfg.StatePath == "" || cfg.Archive == nil {
		return nil, errors.New("sms: a keys file, a state file and an archive are required")
	}
	if cfg.Keep == 0 {
		cfg.Keep = DefaultKeep
	}
	if cfg.Keep < 24*time.Hour {
		return nil, errors.New("sms: texts must be kept for at least a day")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	c := &Connector{cfg: cfg, log: cfg.Logger, now: time.Now, hits: map[string][]time.Time{}}
	b, err := privatefs.ReadSecret(cfg.StatePath)
	if err == nil {
		err = json.Unmarshal(b, &c.state)
	}
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("sms: state file: %w", err)
	}
	if c.state.Last.IsZero() {
		c.state.Last = c.now()
	}
	return c, nil
}

// Name implements connectors.Connector.
func (c *Connector) Name() string { return event.PlatformSMS }

// Connect listens for texts until ctx ends, and once an hour deletes old ones and looks whether
// they still come.
func (c *Connector) Connect(ctx context.Context, out chan<- event.Message) error {
	l, err := net.Listen("tcp", c.cfg.Addr)
	for ; err != nil; l, err = net.Listen("tcp", c.cfg.Addr) {
		c.log.Error("sms: cannot listen; trying again", "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
	c.mu.Lock()
	c.out = out
	c.mu.Unlock()
	srv := &http.Server{Handler: c.Handler(), ReadTimeout: 10 * time.Second, WriteTimeout: storeWait + 10*time.Second, IdleTimeout: time.Minute,
		MaxHeaderBytes: 8 << 10, ErrorLog: slog.NewLogLogger(c.log.Handler(), slog.LevelDebug)}
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Serve(l) }()
	defer srv.Close()
	for {
		c.hourly(ctx)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-stopped:
			return fmt.Errorf("sms: %w", err)
		case <-time.After(time.Hour):
		}
	}
}

// Handler serves POST /sms and nothing else.
func (c *Connector) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /sms", c.receive)
	return mux
}

func (c *Connector) receive(w http.ResponseWriter, r *http.Request) {
	// Who is asking comes first, before a byte of the body is read.
	f, paused, status := c.admit(r.Header.Get("Authorization"))
	if status != 0 {
		w.WriteHeader(status)
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
		} else {
			w.WriteHeader(http.StatusBadRequest)
		}
		return
	}
	in, status := parse(raw)
	if status == 0 && !paused {
		status = c.take(r.Context(), f, in)
	}
	if status != 0 {
		w.WriteHeader(status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"ok":true}`)
}

// admit returns the feed a token belongs to, or the status to refuse with.
func (c *Connector) admit(authorization string) (f feed, paused bool, status int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readKeys()
	token, ok := strings.CutPrefix(authorization, "Bearer ")
	hash := sha256.Sum256([]byte(strings.TrimSpace(token)))
	found := false
	for _, k := range c.feeds {
		if subtle.ConstantTimeCompare(k.hash, hash[:]) == 1 {
			f, found = k, true
		}
	}
	if !ok || !found {
		return f, false, http.StatusUnauthorized
	}
	now := c.now()
	recent := c.hits[f.name][:0]
	for _, at := range c.hits[f.name] {
		if now.Sub(at) < time.Minute {
			recent = append(recent, at)
		}
	}
	if len(recent) >= perMinute {
		c.hits[f.name] = recent
		c.log.Warn("sms: too many texts in a minute; refused one", "feed", f.name)
		return f, false, http.StatusTooManyRequests
	}
	c.hits[f.name] = append(recent, now)
	return f, c.paused, 0
}

var keyLine = regexp.MustCompile(`^([a-z0-9][a-z0-9-]{0,47}):([a-z0-9][a-z0-9_-]{0,47}):sha256=([0-9a-f]{64})$`)

// readKeys reads the keys file again when it changed. A file that cannot be read, or has a line that
// makes no sense, lets nobody in. A line "pause" accepts texts and throws them away.
func (c *Connector) readKeys() {
	info, err := os.Stat(c.cfg.KeysFile)
	seen := "missing"
	if err == nil {
		seen = fmt.Sprint(info.Size(), info.ModTime().UnixNano(), info.Mode())
		if seen == c.keys {
			return
		}
	}
	changed := seen != c.keys
	c.keys, c.feeds, c.paused = seen, nil, false
	b, err := privatefs.ReadSecret(c.cfg.KeysFile)
	if err != nil {
		if changed {
			c.log.Error("sms: keys file cannot be read; every text is refused", "err", err)
		}
		c.err = errors.New("the keys file cannot be read")
		return
	}
	var feeds []feed
	paused := false
	for i, line := range strings.Split(string(b), "\n") {
		line, _, _ = strings.Cut(line, "#")
		if line = strings.TrimSpace(line); line == "" {
			continue
		}
		if line == "pause" {
			paused = true
			continue
		}
		m := keyLine.FindStringSubmatch(line)
		if m == nil {
			c.log.Error("sms: keys file has a line that is not <feed>:<member>:sha256=<hash>; every text is refused", "line", i+1)
			c.err = errors.New("the keys file has a bad line")
			return
		}
		hash, _ := hex.DecodeString(m[3])
		feeds = append(feeds, feed{name: m[1], member: m[2], hash: hash})
	}
	c.feeds, c.paused, c.err = feeds, paused, nil
	c.log.Info("sms: keys file loaded", "feeds", len(feeds), "paused", paused)
}

type text struct {
	sender, body string
	at           any
}

// parse reads {"sender", "body", "received_at"}, under any of the names phone automations use.
func parse(raw []byte) (text, int) {
	var in map[string]any
	if json.Unmarshal(raw, &in) != nil {
		return text{}, http.StatusBadRequest
	}
	first := func(names ...string) string {
		for _, n := range names {
			if s, ok := in[n].(string); ok && strings.TrimSpace(s) != "" {
				return s
			}
		}
		return ""
	}
	out := text{sender: strings.Join(strings.Fields(controls.ReplaceAllString(first("sender", "from"), " ")), " "), at: in["received_at"]}
	if r := []rune(out.sender); len(r) > maxSender {
		out.sender = string(r[:maxSender])
	}
	body := strings.NewReplacer("\r\n", "\n", "\r", "\n", "\x00", "").Replace(first("body", "text", "message", "content"))
	out.body = strings.TrimSpace(body)
	// The sender may be missing: an automation cannot always read it.
	if out.body == "" {
		return text{}, http.StatusBadRequest
	}
	if len([]rune(out.body)) > maxText {
		return text{}, http.StatusRequestEntityTooLarge
	}
	return out, 0
}

var controls = regexp.MustCompile(`[\x00-\x1f\x7f]+`)

// take stores one text. It answers 0 only once the text is in the archive.
func (c *Connector) take(ctx context.Context, f feed, in text) int {
	body, sender := BlankCodes(in.body).Text, blankSender(in.sender)
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	at := receivedAt(in.at, now)
	account := event.PlatformSMS + ":" + f.member
	ctx, cancel := context.WithTimeout(ctx, storeWait)
	defer cancel()
	has, err := c.cfg.Archive.HasText(ctx, event.PlatformSMS, account, body, at.Add(-sameText), at.Add(sameText))
	if err == nil && !has {
		from := strings.ToLower(sender)
		if from == "" {
			from = "unknown"
		}
		raw, _ := json.Marshal(map[string]string{"feed": f.name})
		err = c.store(ctx, event.Message{
			AccountID: account, ChatID: account + ":" + from, ChatType: event.ChatDM, Kind: event.KindText,
			Sender: event.Sender{PlatformUserID: from, DisplayName: sender}, TS: at, Text: body, Raw: raw,
		})
	}
	// A sender the owner purged stays out: that text is done with, not failed.
	if err != nil && !errors.Is(err, store.ErrChatPurged) {
		c.log.Error("sms: a text could not be stored", "feed", f.name, "err", err)
		return http.StatusServiceUnavailable
	}
	if len(c.feeds) > 0 && f.name == c.feeds[0].name {
		c.save(state{Last: now})
	}
	return 0
}

// store hands m to the pipeline and waits until it is in the archive.
func (c *Connector) store(ctx context.Context, m event.Message) error {
	if c.out == nil {
		return errors.New("not connected")
	}
	id := make([]byte, 8)
	if _, err := rand.Read(id); err != nil {
		return err
	}
	m.ID, m.Platform = event.PlatformSMS+":"+hex.EncodeToString(id), event.PlatformSMS
	m.Source, m.IngestedAt = event.SourceLive, c.now().UTC()
	return connectors.EmitStored(ctx, c.out, []event.Message{m})
}

// receivedAt is the device's own time when it is one to trust: an epoch number or an ISO 8601
// string, not in the future and at most maxAge old. Anything else becomes now.
func receivedAt(v any, now time.Time) time.Time {
	var at time.Time
	switch v := v.(type) {
	case float64:
		if v > 0 && v < 1e12 {
			v *= 1000
		}
		if v > 0 && v < 1e14 {
			at = time.UnixMilli(int64(v))
		}
	case string:
		for _, layout := range []string{time.RFC3339, "2006-01-02T15:04:05Z0700", "2006-01-02T15:04Z07:00"} {
			if t, err := time.Parse(layout, strings.TrimSpace(v)); err == nil {
				at = t
				break
			}
		}
	}
	if at.After(now.Add(futureSlack)) || at.Before(now.Add(-maxAge)) {
		at = now
	}
	return at.UTC()
}

func (c *Connector) hourly(ctx context.Context) {
	if n, err := c.cfg.Archive.ForgetBefore(ctx, event.PlatformSMS, c.now().Add(-c.cfg.Keep)); err != nil {
		c.log.Error("sms: old texts could not be deleted", "err", err)
	} else if n > 0 {
		c.log.Info("sms: deleted old texts", "texts", n)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readKeys()
	now := c.now()
	if c.paused || len(c.feeds) == 0 {
		if now.Sub(c.state.Last) > time.Hour { // The two days start when the pause ends.
			c.save(state{Last: now})
		}
		return
	}
	if c.state.Told || now.Sub(c.state.Last) < silentAfter {
		return
	}
	// The notice goes to the account's own chat id, as a system message. A text's chat always has a
	// sender after it, so nobody can write there by picking a name.
	account := event.PlatformSMS + ":" + c.feeds[0].member
	ctx, cancel := context.WithTimeout(ctx, storeWait)
	defer cancel()
	err := c.store(ctx, event.Message{
		AccountID: account, ChatID: account, ChatType: event.ChatContext, Kind: event.KindSystem,
		Sender: event.Sender{PlatformUserID: "switchboard", DisplayName: "Switchboard"}, TS: now.UTC(),
		Text: "No text message has reached Switchboard from the phone for 2 days. To fix it, open Shortcuts on the phone, tap Automation, and check that the text message one is there, set to Run Immediately.",
	})
	if err != nil {
		c.log.Error("sms: the notice that texts stopped could not be stored", "err", err)
		return
	}
	c.save(state{Last: c.state.Last, Told: true})
}

func (c *Connector) save(s state) {
	c.state = s
	b, _ := json.Marshal(s)
	if err := privatefs.WriteFile(c.cfg.StatePath, b); err != nil {
		c.log.Error("sms: state file could not be written", "err", err)
	}
}

// Status implements connectors.Connector.
func (c *Connector) Status(context.Context) (connectors.LoginStatus, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.err != nil:
		return connectors.LoginStatus{Detail: c.err.Error()}, nil
	case c.paused:
		return connectors.LoginStatus{Connected: true, Detail: "paused: texts are thrown away"}, nil
	}
	return connectors.LoginStatus{Connected: c.out != nil, Detail: "listening for texts"}, nil
}

// Login implements connectors.Connector: the keys file is all there is.
func (c *Connector) Login(ctx context.Context) (connectors.LoginStatus, error) { return c.Status(ctx) }

// Backfill implements connectors.Connector: the past is not reachable from here.
func (c *Connector) Backfill(context.Context, string, time.Time, chan<- event.Message) error {
	return nil
}

var errReadOnly = errors.New("sms: text messages are read-only")

// Send implements connectors.Connector.
func (c *Connector) Send(context.Context, connectors.SendRequest) (string, error) {
	return "", errReadOnly
}

// React implements connectors.Connector.
func (c *Connector) React(context.Context, string, string, string) error { return errReadOnly }
