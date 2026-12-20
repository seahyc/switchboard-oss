package daemon

import (
	"context"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// botParentBudget bounds the time one inbox read spends finding parents, so a
// page of replies to unknown messages never stalls the agent's poll.
const botParentBudget = 8 * time.Second

// withParents adds to each inbox item that replies to a message the message
// it replies to (connectors.BotInboxParent), from the archive. A parent the
// archive lacks is read from the platform once (parentHealer.ensure, rate
// spaced) and stored, so the agent sees what was replied to: for a Lark
// merge_forward, the forwarded messages.
func (d *Daemon) withParents(ctx context.Context, entries []store.BotInboxEntry) []store.BotInboxEntry {
	if d.heal == nil {
		return entries
	}
	ctx, cancel := context.WithTimeout(ctx, botParentBudget)
	defer cancel()
	for i, e := range entries {
		var item connectors.BotInboxItem
		if json.Unmarshal(e.Item, &item) != nil || item.ParentID == "" || item.Parent != nil {
			continue
		}
		parent, ok := d.botParent(ctx, item)
		if !ok {
			continue
		}
		item.Parent = parent
		if b, err := json.Marshal(item); err == nil {
			entries[i].Item = b
		}
	}
	return entries
}

func (d *Daemon) botParent(ctx context.Context, item connectors.BotInboxItem) (*connectors.BotInboxParent, bool) {
	m, found, err := d.store.MessageByID(ctx, item.ParentID)
	if err != nil {
		return nil, false
	}
	if !found && ctx.Err() == nil {
		req := healReq{parentID: item.ParentID, chatID: item.ChatID, chatType: item.ChatType, platform: item.Platform, at: time.Now()}
		if !d.heal.ensure(ctx, req) {
			return nil, false
		}
		if m, found, err = d.store.MessageByID(ctx, item.ParentID); err != nil || !found {
			return nil, false
		}
	}
	if m.ChatID != "" && m.ChatID != item.ChatID {
		return nil, false // a reply's parent is in its own chat; never show another chat's message
	}
	return d.parentOf(ctx, m), true
}

// parentOf is the inbox view of an archived parent message.
func (d *Daemon) parentOf(ctx context.Context, m event.Message) *connectors.BotInboxParent {
	text, cut := cutText(messageText(m), connectors.BotParentTextMax)
	p := &connectors.BotInboxParent{
		ID:         m.ID,
		MsgType:    rawMsgType(m.Raw),
		SenderID:   m.Sender.PlatformUserID,
		SenderName: m.Sender.DisplayName,
		Text:       text,
		Truncated:  cut,
	}
	if !m.TS.IsZero() {
		p.TS = m.TS.UTC().Format(time.RFC3339)
	}
	if p.SenderName == "" && p.SenderID != "" && m.Platform == event.PlatformLark {
		for _, lc := range d.larkInstances() {
			nctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			prof, ok, err := lc.Enricher().EnrichOne(nctx, p.SenderID)
			cancel()
			if err == nil && ok && prof.DisplayName != "" {
				p.SenderName = prof.DisplayName
				break
			}
		}
	}
	return p
}

// rawMsgType is the platform message type in a stored raw payload: a Lark
// listed message ("msg_type") or websocket event ("message.message_type").
func rawMsgType(raw json.RawMessage) string {
	var probe struct {
		MsgType string `json:"msg_type"`
		Message struct {
			MessageType string `json:"message_type"`
		} `json:"message"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &probe) != nil {
		return ""
	}
	if probe.MsgType != "" {
		return probe.MsgType
	}
	return probe.Message.MessageType
}

// cutText cuts s to at most max bytes on a rune boundary; true when cut.
func cutText(s string, max int) (string, bool) {
	if len(s) <= max {
		return s, false
	}
	s = s[:max]
	for len(s) > 0 && !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return strings.TrimRight(s, " \n"), true
}
