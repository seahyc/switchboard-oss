package daemon

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// Missing reply parents. A live message that replies to one the archive does
// not hold (its event was lost, or it predates capture) leaves its reader with
// a reply to nothing. The parent healer reads such a parent once from the
// platform, through the connector's MessageFetcher, and ingests it like a
// backfilled message.
//
// It is rate-safe by construction: only live messages queue a check, the queue
// is small and drops when full, each parent is tried at most once per run of
// the daemon, and reads are spaced parentHealGap apart. A parent read this way
// is ingested as a backfill message, so it never queues a check of its own.

const (
	// parentHealQueue is how many checks may wait; more are dropped.
	parentHealQueue = 64
	// parentHealDelay is how long after its reply a parent is checked, so a
	// parent arriving in the same batch (polls list newest first) is stored.
	parentHealDelay = 5 * time.Second
	// parentHealGap is the least time between two platform reads.
	parentHealGap = 2 * time.Second
	// parentHealTimeout bounds one platform read.
	parentHealTimeout = 15 * time.Second
	// parentHealTriedMax bounds the remembered parents.
	parentHealTriedMax = 5000
)

// parentHealPlatforms are the platforms whose missing parents are read.
var parentHealPlatforms = map[string]bool{event.PlatformLark: true}

type healReq struct {
	parentID  string
	chatID    string
	chatType  string
	accountID string
	platform  string
	at        time.Time
}

type parentHealer struct {
	queue chan healReq
	log   *slog.Logger
	now   func() time.Time
	delay time.Duration
	gap   time.Duration

	// has reports whether the archive holds a message.
	has func(ctx context.Context, id string) (bool, error)
	// fetcher is the platform's message reader, or nil when it has none.
	fetcher func(platform string) connectors.MessageFetcher
	// ingest stores a read parent through the pipeline.
	ingest func(ctx context.Context, m event.Message) error

	mu    sync.Mutex
	tried map[string]bool
	last  time.Time // the last platform read
}

func newParentHealer(log *slog.Logger) *parentHealer {
	return &parentHealer{
		queue: make(chan healReq, parentHealQueue),
		log:   log,
		now:   time.Now,
		delay: parentHealDelay,
		gap:   parentHealGap,
		tried: map[string]bool{},
	}
}

// OnIngest implements pipeline.Sink: queue a check of a live reply's parent.
// Never blocks.
func (h *parentHealer) OnIngest(m event.Message) {
	if m.Source != event.SourceLive || m.ReplyTo == "" || m.ChatID == "" || !parentHealPlatforms[m.Platform] {
		return
	}
	switch m.Kind {
	case event.KindReaction, event.KindEdit, event.KindDelete:
		return // these point at the message they act on, not a parent
	}
	req := healReq{
		parentID: m.ReplyTo, chatID: m.ChatID, chatType: m.ChatType,
		accountID: m.AccountID, platform: m.Platform, at: h.now(),
	}
	select {
	case h.queue <- req:
	default:
		h.log.Debug("parent heal: queue full; dropped", "parent", m.ReplyTo)
	}
}

// run works the queue until ctx is done.
func (h *parentHealer) run(ctx context.Context) {
	for {
		var req healReq
		select {
		case <-ctx.Done():
			return
		case req = <-h.queue:
		}
		if wait := req.at.Add(h.delay).Sub(h.now()); wait > 0 && !sleepCtx(ctx, wait) {
			return
		}
		h.ensure(ctx, req)
	}
}

// ensure reads req's parent from the platform and ingests it, unless the
// archive holds it or it was tried before. True when the archive now holds it.
func (h *parentHealer) ensure(ctx context.Context, req healReq) bool {
	if found, err := h.has(ctx, req.parentID); err != nil || found {
		return found
	}
	var f connectors.MessageFetcher
	if h.fetcher != nil && parentHealPlatforms[req.platform] {
		f = h.fetcher(req.platform)
	}
	if f == nil {
		return false
	}
	h.mu.Lock()
	if h.tried[req.parentID] {
		h.mu.Unlock()
		return false
	}
	if len(h.tried) >= parentHealTriedMax {
		h.tried = map[string]bool{}
	}
	h.tried[req.parentID] = true
	// Space reads: claim the next slot, then wait for it outside the lock.
	slot := h.now()
	if next := h.last.Add(h.gap); !h.last.IsZero() && next.After(slot) {
		slot = next
	}
	h.last = slot
	h.mu.Unlock()
	if wait := slot.Sub(h.now()); wait > 0 && !sleepCtx(ctx, wait) {
		return false
	}
	return h.heal(ctx, f, req)
}

func (h *parentHealer) heal(ctx context.Context, f connectors.MessageFetcher, req healReq) bool {
	fctx, cancel := context.WithTimeout(ctx, parentHealTimeout)
	defer cancel()
	msgs, err := f.FetchMessages(fctx, req.chatID, []string{req.parentID})
	if err != nil {
		h.log.Warn("parent heal: read failed", "parent", req.parentID, "chat", req.chatID, "err", err)
		return false
	}
	ok := false
	for _, m := range msgs {
		if m.ID != req.parentID {
			continue
		}
		// The reply's chat is the parent's: its type and the account that saw
		// it are known better here than by the connector.
		if m.ChatID == req.chatID {
			if req.chatType != "" {
				m.ChatType = req.chatType
			}
			if req.accountID != "" {
				m.AccountID = req.accountID
			}
		}
		m.Source = event.SourceBackfill
		if err := h.ingest(ctx, m); err != nil {
			h.log.Warn("parent heal: store failed", "parent", req.parentID, "err", err)
			continue
		}
		ok = true
		h.log.Info("parent heal: stored a missing reply parent", "parent", req.parentID, "chat", req.chatID)
	}
	return ok
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
