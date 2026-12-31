package daemon

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/connectors/lark"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// botThreadBudget bounds the time one inbox read spends finding threads.
const botThreadBudget = 5 * time.Second

// botThreadSpan bounds how far back a thread is read when the archive lacks
// its first message.
const botThreadSpan = 7 * 24 * time.Hour

// withThreads adds to each inbox item that is there for a thread reason (a
// group message that does not mention the bot), and to each mention posted in
// a thread, the thread's earlier messages from the archive
// (connectors.BotInboxItem.Thread), so the reader can judge whether the
// message is meant for the bot and, for a bare "@bot" under an alert, what it
// is asked to act on.
func (d *Daemon) withThreads(ctx context.Context, entries []store.BotInboxEntry) []store.BotInboxEntry {
	ctx, cancel := context.WithTimeout(ctx, botThreadBudget)
	defer cancel()
	names := map[string]string{}
	for i, e := range entries {
		var item connectors.BotInboxItem
		if json.Unmarshal(e.Item, &item) != nil || item.Thread != nil || !wantsThread(item) {
			continue
		}
		thread := d.botThread(ctx, item, names)
		if len(thread) == 0 {
			continue
		}
		item.Thread = thread
		if b, err := json.Marshal(item); err == nil {
			entries[i].Item = b
		}
	}
	return entries
}

func threadReason(r string) bool {
	return r == connectors.ReasonThreadReply || r == connectors.ReasonThreadRoot
}

// wantsThread: a thread reason, or a group mention posted in a thread.
func wantsThread(item connectors.BotInboxItem) bool {
	if threadReason(item.Reason) {
		return true
	}
	return item.Reason == connectors.ReasonMention && (item.ThreadID != "" || item.RootID != "")
}

// threadFillGap is how long one thread's platform read is remembered: inbox
// reads of the same thread within it use the archive alone.
const threadFillGap = 30 * time.Second

// threadFillMax bounds the remembered threads.
const threadFillMax = 2000

type threadFills struct {
	mu sync.Mutex
	at map[string]time.Time
}

// routeFillGap is threadFillGap for a runtime that asks, again and again,
// whether a message is still open.
const routeFillGap = 5 * time.Minute

// claim is true when thread was not read from the platform within gap, and
// marks it read now.
func (f *threadFills) claim(thread string, gap time.Duration, now time.Time) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if last, ok := f.at[thread]; ok && now.Sub(last) < gap {
		return false
	}
	if f.at == nil || len(f.at) >= threadFillMax {
		f.at = map[string]time.Time{}
	}
	f.at[thread] = now
	return true
}

// fillThread stores the thread's messages the archive lacks, read from the
// platform: live events miss some replies (another app's, in a group), and a
// thread without them misleads whoever reads it. Best effort.
func (d *Daemon) fillThread(ctx context.Context, item connectors.BotInboxItem, gap time.Duration) {
	d.readThread(ctx, item, gap)
}

// readThread is fillThread that also answers what the platform listed (nil:
// not read, because it was read less than gap ago or could not be).
func (d *Daemon) readThread(ctx context.Context, item connectors.BotInboxItem, gap time.Duration) []event.Message {
	if item.ThreadID == "" || d.pipe == nil {
		return nil
	}
	f, ok := d.connectors[item.Platform].(connectors.ThreadFetcher)
	if !ok || !d.threadFill.claim(item.Platform+":"+item.ThreadID, gap, time.Now()) {
		return nil
	}
	msgs, err := f.FetchThread(ctx, item.ChatID, item.ThreadID)
	if err != nil {
		d.log.Warn("bot thread: platform read failed", "thread", item.ThreadID, "chat", item.ChatID, "err", err)
		return nil
	}
	stored := 0
	for _, m := range msgs {
		if m.ID == "" || m.ChatID != item.ChatID {
			continue
		}
		// A recall the archive missed is stored too: whoever reads the thread
		// next, a promise's settler included, then sees it.
		if old, found, err := d.store.MessageByID(ctx, m.ID); err != nil || (found && (!m.Deleted || old.Deleted)) {
			continue
		}
		if item.ChatType != "" {
			m.ChatType = item.ChatType
		}
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			d.log.Warn("bot thread: store failed", "id", m.ID, "err", err)
			continue
		}
		stored++
	}
	if stored > 0 {
		d.log.Info("bot thread: stored messages the archive lacked", "thread", item.ThreadID, "stored", stored)
	}
	return msgs
}

// fillThreadOf completes the archive's copy of the thread a message is in, or
// has started since it was archived.
func (d *Daemon) fillThreadOf(ctx context.Context, m event.Message) {
	thread := m.ThreadID
	if thread == "" {
		f, ok := d.connectors[string(m.Platform)].(connectors.MessageFetcher)
		if !ok || !d.threadFill.claim(m.ID, routeFillGap, time.Now()) {
			return
		}
		now, err := f.FetchMessages(ctx, m.ChatID, []string{m.ID})
		if err != nil || len(now) == 0 {
			return
		}
		thread = now[0].ThreadID
	}
	d.fillThread(ctx, connectors.BotInboxItem{Platform: string(m.Platform), ChatID: m.ChatID, ChatType: m.ChatType, ThreadID: thread}, routeFillGap)
}

// messageText is a message's stored text; for a card stored without text (an
// older archive kept only the header title), the card's readable text.
func messageText(m event.Message) string {
	if strings.TrimSpace(m.Text) == "" && len(m.UI.Card) > 0 && m.Platform == event.PlatformLark {
		return lark.CardText(string(m.UI.Card))
	}
	return m.Text
}

// botThread is the thread of item before it: its first message, then the
// latest connectors.BotThreadMax others.
func (d *Daemon) botThread(ctx context.Context, item connectors.BotInboxItem, names map[string]string) []connectors.BotThreadMessage {
	if ctx.Err() != nil || (item.ThreadID == "" && item.RootID == "") {
		return nil
	}
	d.fillThread(ctx, item, threadFillGap)
	before := time.Now()
	if self, ok, err := d.store.MessageByID(ctx, item.ID); err == nil && ok && !self.TS.IsZero() {
		before = self.TS
	} else if ts, err := time.Parse(time.RFC3339, item.TS); err == nil {
		before = ts.Add(time.Second)
	}
	since := before.Add(-botThreadSpan)
	var root *event.Message
	if item.RootID != "" {
		if m, ok, err := d.store.MessageByID(ctx, item.RootID); err == nil && ok && m.ChatID == item.ChatID {
			root = &m
			if !m.TS.IsZero() && m.TS.Before(before) {
				since = m.TS
			}
		}
	}
	msgs, err := d.store.ThreadBefore(ctx, item.ChatID, item.ThreadID, item.RootID, since, before, connectors.BotThreadMax+1)
	if err != nil {
		return nil
	}
	kept := make([]event.Message, 0, len(msgs)+1)
	for _, m := range msgs {
		if m.ID != item.ID && (root == nil || m.ID != root.ID) {
			kept = append(kept, m)
		}
	}
	if len(kept) > connectors.BotThreadMax {
		kept = kept[len(kept)-connectors.BotThreadMax:]
	}
	if root != nil {
		kept = append([]event.Message{*root}, kept...)
	}
	botID := d.botUserID(ctx, item.Platform)
	out := make([]connectors.BotThreadMessage, 0, len(kept))
	for _, m := range kept {
		text, cut := cutText(messageText(m), connectors.BotThreadTextMax)
		t := connectors.BotThreadMessage{
			ID:         m.ID,
			SenderID:   m.Sender.PlatformUserID,
			SenderName: d.threadSenderName(ctx, m, names),
			FromApp:    sentByApp(m, botID),
			Text:       text,
			Truncated:  cut,
		}
		if !m.TS.IsZero() {
			t.TS = m.TS.UTC().Format(time.RFC3339)
		}
		out = append(out, t)
	}
	return out
}

// sentByApp: a Lark app's (bot's) messages carry the app id ("cli_…") as their
// sender when listed from Lark, and the bot's own user id when Switchboard
// archived its own bot send.
func sentByApp(m event.Message, botID string) bool {
	if m.Platform != event.PlatformLark {
		return false
	}
	id := m.Sender.PlatformUserID
	return strings.HasPrefix(id, "cli_") || (botID != "" && id == botID)
}

// botUserID is the platform bot's own user id, or "" when unknown.
func (d *Daemon) botUserID(ctx context.Context, platform string) string {
	bm, err := d.botOf(platform)
	if err != nil {
		return ""
	}
	id, err := bm.BotIdentity(ctx)
	if err != nil {
		return ""
	}
	return id.ID
}

// threadSenderName is the stored sender name, or the Lark directory's, looked
// up once per sender in one inbox read.
func (d *Daemon) threadSenderName(ctx context.Context, m event.Message, names map[string]string) string {
	if m.Sender.DisplayName != "" || m.Sender.PlatformUserID == "" || m.Platform != event.PlatformLark || sentByApp(m, "") {
		return m.Sender.DisplayName
	}
	id := m.Sender.PlatformUserID
	if name, ok := names[id]; ok {
		return name
	}
	name := ""
	for _, lc := range d.larkInstances() {
		nctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		prof, ok, err := lc.Enricher().EnrichOne(nctx, id)
		cancel()
		if err == nil && ok && prof.DisplayName != "" {
			name = prof.DisplayName
			break
		}
	}
	names[id] = name
	return name
}
