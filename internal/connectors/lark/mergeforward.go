package lark

// Lark's "merged and forwarded" messages (msg_type merge_forward). The message
// itself carries only the placeholder "Merged and Forwarded Message"; the
// forwarded messages are read with GET im/v1/messages/{id}, which returns the
// merge_forward item first and then every forwarded message as its own item,
// with upper_message_id pointing at the message it was forwarded in. They are
// rendered into the stored text as a transcript so readers of the archive (and
// the bot) see what was forwarded.

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

const (
	msgTypeMergeForward = "merge_forward"
	// mergeForwardPlaceholder is the text stored when the forwarded messages
	// cannot be read.
	mergeForwardPlaceholder = "[merged and forwarded messages]"
	// mergeForwardTimeout bounds the reads behind one merge_forward message.
	mergeForwardTimeout = 8 * time.Second
	// mergeForwardCacheMax bounds the remembered transcripts, so the poller's
	// overlapping lists and the reconcile sweep don't read a message again.
	mergeForwardCacheMax = 500
	// mergeForwardMaxDepth bounds how deep a forward inside a forward is shown.
	mergeForwardMaxDepth = 3
)

// getMessageItems reads GET im/v1/messages/{id}: for a merge_forward message,
// the message and its forwarded messages. It reads as the app's bot (tenant
// token) first and, when the bot cannot see the chat, as the user.
func (c *Connector) getMessageItems(ctx context.Context, rawID string) ([]*larkim.Message, error) {
	if c.getMessage != nil {
		return c.getMessage(ctx, rawID)
	}
	req := larkim.NewGetMessageReqBuilder().MessageId(rawID).Build()
	resp, err := c.client.Im.Message.Get(ctx, req)
	if err == nil && resp != nil && resp.Success() && resp.Data != nil && len(resp.Data.Items) > 0 {
		return resp.Data.Items, nil
	}
	botErr := err
	if botErr == nil && resp != nil {
		botErr = fmt.Errorf("code=%d msg=%s", resp.Code, resp.Msg)
	}
	opt, uerr := c.userOpt(ctx)
	if uerr != nil {
		return nil, fmt.Errorf("lark get message %s: as bot: %v; no user token: %w", rawID, botErr, uerr)
	}
	resp, err = c.client.Im.Message.Get(ctx, req, opt)
	if err != nil {
		return nil, fmt.Errorf("lark get message %s: %w", rawID, err)
	}
	if !resp.Success() || resp.Data == nil {
		return nil, fmt.Errorf("lark get message %s: as bot: %v; as user: code=%d msg=%s", rawID, botErr, resp.Code, resp.Msg)
	}
	return resp.Data.Items, nil
}

// mergeForwardNestedReads bounds the extra reads for forwards inside a forward.
const mergeForwardNestedReads = 5

// mergeForwardItems is getMessageItems, plus the forwarded messages of a
// forward inside the forward when Lark did not include them (read once each,
// at most mergeForwardNestedReads, to mergeForwardMaxDepth).
func (c *Connector) mergeForwardItems(ctx context.Context, rawID string) ([]*larkim.Message, error) {
	items, err := c.getMessageItems(ctx, rawID)
	if err != nil {
		return nil, err
	}
	reads := 0
	depth := map[string]int{rawID: 0}
	for i := 0; i < len(items); i++ {
		it := items[i]
		if it == nil {
			continue
		}
		id := deref(it.MessageId)
		if up := deref(it.UpperMessageId); up != "" && id != rawID {
			depth[id] = depth[up] + 1
		}
		if id == rawID || deref(it.MsgType) != msgTypeMergeForward || depth[id] >= mergeForwardMaxDepth || reads >= mergeForwardNestedReads {
			continue
		}
		if hasChildren(items, id) {
			continue
		}
		reads++
		nested, err := c.getMessageItems(ctx, id)
		if err != nil {
			c.log.Debug("lark: nested merge_forward not readable", "id", id, "err", err)
			continue
		}
		for _, n := range nested {
			if n == nil || deref(n.MessageId) == id {
				continue
			}
			if deref(n.UpperMessageId) == "" {
				n.UpperMessageId = &id
			}
			items = append(items, n)
		}
	}
	return items, nil
}

func hasChildren(items []*larkim.Message, id string) bool {
	for _, it := range items {
		if it != nil && deref(it.UpperMessageId) == id {
			return true
		}
	}
	return false
}

// expandMergeForward sets m.Text to the transcript of a merge_forward message,
// or to a placeholder when it cannot be read. Other messages are left alone.
func (c *Connector) expandMergeForward(ctx context.Context, m *event.Message, msgType string) {
	if msgType != msgTypeMergeForward || m.Deleted {
		return
	}
	rawID := stripPrefix(m.ID)
	c.mu.Lock()
	text, ok := c.mergeForwards[rawID]
	c.mu.Unlock()
	if ok {
		m.Text = text
		return
	}
	ctx, cancel := context.WithTimeout(ctx, mergeForwardTimeout)
	defer cancel()
	items, err := c.mergeForwardItems(ctx, rawID)
	if err != nil {
		c.log.Warn("lark: merge_forward not readable", "id", m.ID, "err", err)
		if m.Text == "" {
			m.Text = mergeForwardPlaceholder
		}
		return
	}
	text = renderMergeForward(rawID, items, c.senderNames(ctx, items))
	c.mu.Lock()
	if c.mergeForwards == nil || len(c.mergeForwards) >= mergeForwardCacheMax {
		c.mergeForwards = map[string]string{}
	}
	c.mergeForwards[rawID] = text
	c.mu.Unlock()
	m.Text = text
}

// senderNames resolves the senders of forwarded messages to names: first from
// the names Lark gives in the items' mentions (no call), then from the contact
// directory. Best effort: an unresolved sender is left out.
func (c *Connector) senderNames(ctx context.Context, items []*larkim.Message) map[string]string {
	names := map[string]string{}
	for _, it := range items {
		for _, mt := range it.Mentions {
			if mt != nil && deref(mt.Id) != "" && deref(mt.Name) != "" {
				names[deref(mt.Id)] = deref(mt.Name)
			}
		}
	}
	var missing []string
	seen := map[string]bool{}
	for _, it := range items {
		if it.Sender == nil || deref(it.Sender.SenderType) != "user" {
			continue
		}
		id := deref(it.Sender.Id)
		if id == "" || names[id] != "" || seen[id] {
			continue
		}
		seen[id] = true
		missing = append(missing, id)
	}
	if len(missing) == 0 {
		return names
	}
	profs, err := c.Enricher().Enrich(ctx, missing)
	if err != nil {
		c.log.Debug("lark: merge_forward sender names not resolved", "err", err)
	}
	for id, p := range profs {
		if p.DisplayName != "" {
			names[id] = p.DisplayName
		}
	}
	return names
}

// renderMergeForward renders the forwarded messages under rootID as a
// transcript, one message per line: "[time] sender: text". A forward inside
// the forward is shown indented below its own line.
func renderMergeForward(rootID string, items []*larkim.Message, names map[string]string) string {
	children := map[string][]*larkim.Message{}
	for _, it := range items {
		if it == nil {
			continue
		}
		upper := deref(it.UpperMessageId)
		if upper == "" || deref(it.MessageId) == rootID {
			continue
		}
		children[upper] = append(children[upper], it)
	}
	for _, list := range children {
		sort.SliceStable(list, func(i, j int) bool {
			return parseMillis(deref(list[i].CreateTime)).Before(parseMillis(deref(list[j].CreateTime)))
		})
	}
	top := children[rootID]
	if len(top) == 0 {
		return mergeForwardPlaceholder
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Merged and forwarded messages (%d):", len(top))
	var walk func(parent string, depth int)
	walk = func(parent string, depth int) {
		for _, it := range children[parent] {
			indent := strings.Repeat("  ", depth)
			line := forwardedLine(it, names)
			b.WriteString("\n" + indent + strings.ReplaceAll(line, "\n", "\n"+indent+"  "))
			if deref(it.MsgType) == msgTypeMergeForward && depth+1 < mergeForwardMaxDepth {
				walk(deref(it.MessageId), depth+1)
			}
		}
	}
	walk(rootID, 0)
	return b.String()
}

// forwardedLine renders one forwarded message with the content rendering used
// for every other message.
func forwardedLine(it *larkim.Message, names map[string]string) string {
	who := "someone"
	if s := it.Sender; s != nil {
		switch {
		case deref(s.SenderType) == "app":
			who = "a bot"
			if n := names[deref(s.Id)]; n != "" {
				who = n
			}
		case names[deref(s.Id)] != "":
			who = names[deref(s.Id)]
		}
	}
	when := ""
	if ts := parseMillis(deref(it.CreateTime)); !ts.IsZero() {
		when = "[" + ts.Format("2006-01-02 15:04 UTC") + "] "
	}
	return when + who + ": " + forwardedText(it)
}

// forwardedText is a forwarded message's content as text.
func forwardedText(it *larkim.Message) string {
	if it.Deleted != nil && *it.Deleted {
		return "[deleted]"
	}
	msgType := deref(it.MsgType)
	if msgType == msgTypeMergeForward {
		return mergeForwardPlaceholder
	}
	content := ""
	if it.Body != nil {
		content = deref(it.Body.Content)
	}
	parsed := parseContent(msgType, content)
	text := parsed.Text
	for _, mt := range it.Mentions {
		if mt == nil || deref(mt.Key) == "" {
			continue
		}
		name := deref(mt.Name)
		if name == "" {
			name = "someone"
		}
		text = strings.ReplaceAll(text, deref(mt.Key), "@"+name)
		text = strings.ReplaceAll(text, "@@"+name, "@"+name)
	}
	var parts []string
	if t := strings.TrimSpace(text); t != "" {
		parts = append(parts, t)
	}
	for _, a := range parsed.Attachments {
		if a.Name != "" {
			parts = append(parts, "["+a.Type+": "+a.Name+"]")
		} else {
			parts = append(parts, "["+a.Type+"]")
		}
	}
	if len(parts) == 0 {
		return "[" + msgType + " message]"
	}
	return strings.Join(parts, " ")
}

// FetchMessages implements connectors.MessageFetcher: it reads messages of a
// chat by id, mapped like a backfill, with a merge_forward's forwarded
// messages rendered into its text. A message Lark no longer returns is left
// out. The chat type comes from earlier chat listings (group when unknown);
// callers that know it better may overwrite it.
func (c *Connector) FetchMessages(ctx context.Context, chatID string, msgIDs []string) ([]event.Message, error) {
	rawChat := stripPrefix(chatID)
	c.mu.Lock()
	chatType, ok := c.chatTypes[rawChat]
	if !ok {
		if _, dm := c.discovered[rawChat]; dm {
			chatType, ok = event.ChatDM, true
		}
	}
	c.mu.Unlock()
	if !ok {
		chatType = event.ChatGroup
	}
	self := c.tokens.selfOpenID()
	var out []event.Message
	var firstErr error
	for _, id := range msgIDs {
		rawID := stripPrefix(id)
		items, err := c.mergeForwardItems(ctx, rawID)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		var msg *larkim.Message
		for _, it := range items {
			if it != nil && deref(it.MessageId) == rawID {
				msg = it
				break
			}
		}
		if msg == nil {
			continue
		}
		m, ok := mapListedMessage(msg, chatType, self, c.now().UTC())
		if !ok {
			continue
		}
		if deref(msg.MsgType) == msgTypeMergeForward && !m.Deleted {
			m.Text = renderMergeForward(rawID, items, c.senderNames(ctx, items))
		}
		out = append(out, m)
	}
	if len(out) == 0 && firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

var _ connectors.MessageFetcher = (*Connector)(nil)
