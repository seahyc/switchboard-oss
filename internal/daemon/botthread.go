package daemon

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// botThreadBudget bounds the time one inbox read spends finding threads.
const botThreadBudget = 5 * time.Second

// botThreadSpan bounds how far back a thread is read when the archive lacks
// its first message.
const botThreadSpan = 7 * 24 * time.Hour

// withThreads adds to each inbox item that is there for a thread reason (a
// group message that does not mention the bot) the thread's earlier messages
// from the archive (connectors.BotInboxItem.Thread), so the reader can judge
// whether the message is meant for the bot.
func (d *Daemon) withThreads(ctx context.Context, entries []store.BotInboxEntry) []store.BotInboxEntry {
	ctx, cancel := context.WithTimeout(ctx, botThreadBudget)
	defer cancel()
	names := map[string]string{}
	for i, e := range entries {
		var item connectors.BotInboxItem
		if json.Unmarshal(e.Item, &item) != nil || item.Thread != nil || !threadReason(item.Reason) {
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

// botThread is the thread of item before it: its first message, then the
// latest connectors.BotThreadMax others.
func (d *Daemon) botThread(ctx context.Context, item connectors.BotInboxItem, names map[string]string) []connectors.BotThreadMessage {
	if ctx.Err() != nil || (item.ThreadID == "" && item.RootID == "") {
		return nil
	}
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
		text, cut := cutText(m.Text, connectors.BotThreadTextMax)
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
