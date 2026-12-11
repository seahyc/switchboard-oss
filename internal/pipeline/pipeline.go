// Package pipeline is the single normalize→log→project path shared by both
// live and backfill ingestion. Connectors emit canonical event.Message values
// onto a channel; the pipeline appends each to the event log (the source of
// truth) and updates the SQLite projections idempotently.
//
// Live and backfill differ only by the connector driver feeding the channel —
// the pipeline code is identical. Idempotency (dedupe on the global id) +
// per-chat watermark cursors mean overlap/replay never gaps or duplicates.
//
// The live socket is never blocked on projection: connectors write to a buffered
// channel and the pipeline drains it in its own goroutine.
package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// Sink consumes newly-inserted (non-duplicate) events. It drives the push event
// stream and downstream projectors (e.g. gbrain-feed). Must be fast / async;
// the pipeline calls it inline after a successful insert.
type Sink interface {
	OnIngest(m event.Message)
}

// SinkFunc adapts a function to a Sink.
type SinkFunc func(event.Message)

func (f SinkFunc) OnIngest(m event.Message) { f(m) }

// Pipeline ingests canonical events into the store.
type Pipeline struct {
	store   *store.Store
	selfIDs map[string]bool // ids from WithSelfIDs; seeds self
	// self is the live set of the user's own platform ids: the configured ones
	// plus every id learned from the user's own messages and accounts. It is
	// copy-on-write so the store can read a snapshot without locking.
	self   atomic.Pointer[map[string]bool]
	selfMu sync.Mutex
	sinks  []Sink
	log    *slog.Logger
	// notOwner reports accounts that are not the user's (a bot's own account,
	// another person's mailbox): they never teach self ids, and is_self on their
	// events means "the user sent it", as everywhere else in the archive.
	notOwner atomic.Pointer[func(accountID string) bool]

	clock func() time.Time // overridable for tests
}

// Option configures a Pipeline.
type Option func(*Pipeline)

// WithSelfIDs sets the user's own platform_user_ids (for mentions_self / "@me").
func WithSelfIDs(ids ...string) Option {
	return func(p *Pipeline) {
		for _, id := range ids {
			if id != "" {
				p.selfIDs[id] = true
			}
		}
	}
}

// WithSink registers a downstream consumer of newly-ingested events.
func WithSink(s Sink) Option {
	return func(p *Pipeline) { p.sinks = append(p.sinks, s) }
}

// WithLogger sets the structured logger.
func WithLogger(l *slog.Logger) Option {
	return func(p *Pipeline) { p.log = l }
}

// New builds a Pipeline over the given store.
func New(s *store.Store, opts ...Option) *Pipeline {
	p := &Pipeline{
		store:   s,
		selfIDs: map[string]bool{},
		log:     slog.Default(),
		clock:   time.Now,
	}
	for _, o := range opts {
		o(p)
	}
	initial := make(map[string]bool, len(p.selfIDs))
	for id := range p.selfIDs {
		initial[id] = true
	}
	p.self.Store(&initial)
	return p
}

// SelfIDs returns a snapshot of the user's known platform ids.
func (p *Pipeline) SelfIDs() map[string]bool { return *p.self.Load() }

// addSelf adds ids to the self set and reports which were new.
func (p *Pipeline) addSelf(ids ...string) []string {
	cur := *p.self.Load()
	var missing []string
	for _, id := range ids {
		if id != "" && !cur[id] {
			missing = append(missing, id)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	p.selfMu.Lock()
	defer p.selfMu.Unlock()
	cur = *p.self.Load()
	next := make(map[string]bool, len(cur)+len(missing))
	for id := range cur {
		next[id] = true
	}
	var added []string
	for _, id := range missing {
		if !next[id] {
			next[id] = true
			added = append(added, id)
		}
	}
	p.self.Store(&next)
	return added
}

// accountUserID is the platform user id inside an account id such as
// "lark:ou_123" or "telegram:42": the account that received a message is the user.
func accountUserID(accountID string) string {
	if i := strings.IndexByte(accountID, ':'); i >= 0 {
		return accountID[i+1:]
	}
	return ""
}

// learnSelf records the user's ids visible on m: the receiving account, and the
// sender when the user sent it. Mentions of any of them set mentions_self, so
// platforms where the user has several ids (WhatsApp phone and lid) work without
// configuration.
func (p *Pipeline) learnSelf(m event.Message) []string {
	if p.isNotOwner(m.AccountID) {
		return nil
	}
	ids := []string{accountUserID(m.AccountID)}
	if m.Sender.IsSelf {
		ids = append(ids, m.Sender.PlatformUserID)
	}
	return p.addSelf(ids...)
}

// SeedSelf loads ids the user has sent from before this run, then marks
// stored messages that mention any known self id. Safe to run in the background.
func (p *Pipeline) SeedSelf(ctx context.Context) error {
	ids, err := p.store.SelfSenderIDs(ctx)
	if err != nil {
		return err
	}
	p.addSelf(ids...)
	n, err := p.store.MarkSelfMentions(ctx, p.SelfIDs())
	if n > 0 {
		p.log.Info("marked stored messages that mention the user", "rows", n)
	}
	return err
}

// Ingest normalizes housekeeping fields and appends one event idempotently.
// Returns true if the event was newly inserted (false on idempotent dedupe).
func (p *Pipeline) Ingest(ctx context.Context, m event.Message) (bool, error) {
	m = event.NormalizeMutation(m)
	// Normalize: ensure id + ingested_at are set. The id is the idempotency key.
	if m.ID == "" && m.Platform != "" {
		// Defensive: connectors should call event.MakeID, but never store empty ids.
		p.log.Warn("event missing id", "platform", m.Platform, "chat", m.ChatID)
	}
	if m.IngestedAt.IsZero() {
		m.IngestedAt = p.clock().UTC()
	}
	// Sanitize raw/UI JSON so one malformed field from a connector can never
	// fail json.Marshal in the store and drop the whole message from the firehose.
	sanitizeRaw(&m)
	// Resolve a missing chat_id by joining on the target message. Reactions,
	// edits and deletes (e.g. Lark) often arrive with chat_id empty and only a
	// reply_to/thread pointer to the message they act on.
	if m.ChatID == "" {
		target := m.TargetID
		if target == "" {
			target = m.ReplyTo
		}
		if target != "" {
			if chatID, _, ok, err := p.store.MessageRef(ctx, target); err == nil && ok {
				m.ChatID = chatID
			} else if err != nil {
				p.log.Warn("chat_id resolution failed", "id", m.ID, "target", target, "err", err)
			}
		}
	}
	if p.isNotOwner(m.AccountID) {
		// The account's own "self" is not the user: is_self is whether the user
		// sent it, from the ids the user's own accounts taught.
		m.Sender.IsSelf = m.Sender.PlatformUserID != "" && p.SelfIDs()[m.Sender.PlatformUserID]
	}
	if added := p.learnSelf(m); len(added) > 0 {
		p.log.Info("learned a self id", "platform", m.Platform, "ids", added)
	}
	res, err := p.store.Append(ctx, m, p.SelfIDs())
	if errors.Is(err, store.ErrChatPurged) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if res.Inserted {
		for _, s := range p.sinks {
			s.OnIngest(m)
		}
	}
	return res.Inserted, nil
}

// sanitizeRaw ensures every json.RawMessage field holds valid JSON, so the
// store's json.Marshal(Message) can never fail on connector-supplied bytes.
// Invalid Raw is preserved by re-encoding it as a JSON string (we keep the
// data, just make it valid); invalid UI fields fall back to JSON null / are
// dropped. A nil/empty RawMessage marshals fine as-is, so it's left alone.
func sanitizeRaw(m *event.Message) {
	m.Raw = safeRawPreserve(m.Raw)
	m.UI.Poll = safeRawNull(m.UI.Poll)
	m.UI.Card = safeRawNull(m.UI.Card)
	if len(m.UI.Buttons) > 0 {
		kept := m.UI.Buttons[:0]
		for _, b := range m.UI.Buttons {
			if len(b) == 0 || json.Valid(b) {
				kept = append(kept, b)
			}
		}
		m.UI.Buttons = kept
	}
}

// safeRawPreserve returns r if it's empty or valid JSON; otherwise it wraps the
// raw bytes as a JSON string so the original payload is preserved, not dropped.
func safeRawPreserve(r json.RawMessage) json.RawMessage {
	if len(r) == 0 || json.Valid(r) {
		return r
	}
	return json.RawMessage(strconv.Quote(string(r)))
}

// safeRawNull returns r if empty or valid JSON; otherwise JSON null.
func safeRawNull(r json.RawMessage) json.RawMessage {
	if len(r) == 0 || json.Valid(r) {
		return r
	}
	return json.RawMessage("null")
}

// Run drains in until it is closed or ctx is cancelled, ingesting each event.
// This is the shared spine for both live and backfill drivers.
func (p *Pipeline) Run(ctx context.Context, in <-chan event.Message) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case m, ok := <-in:
			if !ok {
				return nil
			}
			inserted, err := p.Ingest(ctx, m)
			if m.Stored != nil {
				m.Stored(err)
			}
			if err != nil {
				// Never crash the spine on one bad event; log and continue.
				p.log.Error("ingest failed", "id", m.ID, "err", err)
				continue
			}
			if inserted {
				p.log.Debug("ingested", "id", m.ID, "chat", m.ChatID, "source", m.Source)
			}
		}
	}
}

// SetNotOwner installs the test for accounts that are not the user's.
func (p *Pipeline) SetNotOwner(f func(accountID string) bool) { p.notOwner.Store(&f) }

func (p *Pipeline) isNotOwner(accountID string) bool {
	f := p.notOwner.Load()
	return f != nil && accountID != "" && (*f)(accountID)
}
