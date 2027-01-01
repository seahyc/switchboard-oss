package lark

// The Lark app's own bot. The websocket that captures live events authenticates
// as the app, so every im.message.receive_v1 it gets was delivered to the bot: a
// direct chat with the bot, or a group message the bot may see. Those that
// address the bot (any direct message; a group message that mentions it, or
// that replies in a thread the bot is part of) make the bot account's inbox
// (connectors.BotInboxView, read from the archive), for an agent that answers
// as the bot.
// BotSend and BotReact act with the app's tenant token, so they always appear as
// the bot and never as the user whose token the rest of this connector holds.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// The app reads documents as its bot (connectors.BotDocReader).
var _ connectors.BotDocReader = (*Connector)(nil)

// CompanionAccounts implements connectors.CompanionAccounts: the bot comments
// in the documents its app follows, archived under larkdocs:<app id>.
func (c *Connector) CompanionAccounts(context.Context) []string {
	if c.cfg.AppID == "" {
		return nil
	}
	return []string{event.PlatformLarkDocs + ":" + c.cfg.AppID}
}

// botInfoRetry is how long a failed bot-identity lookup is remembered before
// the next message tries again.
const botInfoRetry = time.Minute

// BotIdentity implements connectors.BotMessenger: the bot's open_id and name,
// fetched once from /bot/v3/info.
func (c *Connector) BotIdentity(ctx context.Context) (connectors.BotIdentity, error) {
	c.mu.Lock()
	known, failedAt := c.bot, c.botFailedAt
	c.mu.Unlock()
	if known.ID != "" {
		return known, nil
	}
	if !failedAt.IsZero() && c.now().Sub(failedAt) < botInfoRetry {
		return connectors.BotIdentity{}, errors.New("lark bot info: unavailable (retrying shortly)")
	}
	id, err := c.fetchBotIdentity(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		c.botFailedAt = c.now()
		return connectors.BotIdentity{}, err
	}
	c.bot = id
	return id, nil
}

func (c *Connector) fetchBotIdentity(ctx context.Context) (connectors.BotIdentity, error) {
	resp, err := c.client.Get(ctx, "/open-apis/bot/v3/info", nil, larkcore.AccessTokenTypeTenant)
	if err != nil {
		return connectors.BotIdentity{}, fmt.Errorf("lark bot info: %w", err)
	}
	id, err := parseBotInfo(resp.RawBody)
	id.AppID = c.cfg.AppID
	return id, err
}

// parseBotInfo reads the /bot/v3/info response.
func parseBotInfo(body []byte) (connectors.BotIdentity, error) {
	var r struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
		Bot  struct {
			OpenID  string `json:"open_id"`
			AppName string `json:"app_name"`
		} `json:"bot"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return connectors.BotIdentity{}, fmt.Errorf("lark bot info: %w", err)
	}
	if r.Code != 0 || r.Bot.OpenID == "" {
		return connectors.BotIdentity{}, fmt.Errorf("lark bot info: code=%d msg=%s", r.Code, r.Msg)
	}
	return connectors.BotIdentity{ID: r.Bot.OpenID, Name: r.Bot.AppName}, nil
}

// followAddressedDocLinks follows the Lark documents linked in a live message
// that addresses the bot (the bot follows a file when it is sent its link;
// docevents.go). It replaced the filing of that message in the retired bot
// inbox table, which did the same. archivedText is the message's stored text,
// which replaces the item's text for a merge_forward (whose own content is
// only a placeholder).
func (c *Connector) followAddressedDocLinks(ctx context.Context, ev *larkim.P2MessageReceiveV1, archivedText string) {
	c.mu.Lock()
	on := c.docLinks != nil
	c.mu.Unlock()
	if !on {
		return
	}
	bot, err := c.BotIdentity(ctx)
	if err != nil {
		// Without the bot's id a group mention cannot be recognised; direct
		// messages still are.
		c.log.Warn("lark bot identity unknown; group mentions are not recognised", "err", err)
	}
	inThread := func(ids []string) (string, bool) { return c.botInThread(ctx, bot.ID, ids) }
	if item, ok := botInboxItemIn(ev, bot.ID, bot.Name, inThread); ok {
		useForwardedText(&item, archivedText)
		c.followDocLinks(item.Text, item.SenderID)
	}
}

// useForwardedText puts a merge_forward's rendered transcript in its inbox item.
func useForwardedText(item *connectors.BotInboxItem, text string) {
	if item.MsgType == msgTypeMergeForward && strings.TrimSpace(text) != "" {
		item.Text = text
	}
}

// botThreadCacheMax bounds the remembered answers of botInThread.
const botThreadCacheMax = 2000

// botInThread reports the first of the given messages (a reply's parent and
// its thread's root) that was sent by this app's bot or mentions it: a reply
// there may continue a conversation with the bot, so it reaches the bot inbox
// without a new @mention, marked with a thread reason for the reader to judge.
// Looked up as the bot (a member of the chat) and cached; a failed lookup
// counts as no, so the reply waits for a mention as before.
func (c *Connector) botInThread(ctx context.Context, botID string, ids []string) (string, bool) {
	ctx, cancel := context.WithTimeout(ctx, botNameTimeout)
	defer cancel()
	for _, id := range ids {
		if id == "" {
			continue
		}
		c.mu.Lock()
		known, ok := c.botThreads[id]
		c.mu.Unlock()
		if !ok {
			msg := c.botMessage(ctx, id)
			if msg == nil {
				continue
			}
			known = messageAddressesBot(msg, c.cfg.AppID, botID)
			c.mu.Lock()
			if c.botThreads == nil || len(c.botThreads) > botThreadCacheMax {
				c.botThreads = map[string]bool{}
			}
			c.botThreads[id] = known
			c.mu.Unlock()
		}
		if known {
			return id, true
		}
	}
	return "", false
}

// botMessage reads one message as the bot; nil when Lark does not give it.
func (c *Connector) botMessage(ctx context.Context, id string) *larkim.Message {
	resp, err := c.client.Im.Message.Get(ctx, larkim.NewGetMessageReqBuilder().MessageId(id).Build())
	if err != nil || resp == nil || !resp.Success() || resp.Data == nil || len(resp.Data.Items) == 0 {
		return nil
	}
	return resp.Data.Items[0]
}

// sentByBot reports whether this app's bot sent the message, by whatever
// program posted it. Cached; a failed lookup counts as no.
func (c *Connector) sentByBot(ctx context.Context, id string) bool {
	if id == "" || c.cfg.AppID == "" {
		return false
	}
	c.mu.Lock()
	known, ok := c.botSent[id]
	c.mu.Unlock()
	if ok {
		return known
	}
	ctx, cancel := context.WithTimeout(ctx, botNameTimeout)
	defer cancel()
	msg := c.botMessage(ctx, id)
	if msg == nil {
		return false
	}
	known = messageFromApp(msg, c.cfg.AppID)
	c.mu.Lock()
	if c.botSent == nil || len(c.botSent) > botThreadCacheMax {
		c.botSent = map[string]bool{}
	}
	c.botSent[id] = known
	c.mu.Unlock()
	return known
}

// messageFromApp: the message was sent by the app itself (its bot).
func messageFromApp(msg *larkim.Message, appID string) bool {
	s := msg.Sender
	return s != nil && deref(s.SenderType) == "app" && appID != "" && deref(s.Id) == appID
}

// markBotThread sets BotThread on a group item that replies to a message the
// bot's own app sent (its parent, or the thread's root when it has no parent),
// or sits in a thread the app has posted in (botthreads.go).
func (c *Connector) markBotThread(ctx context.Context, item *connectors.BotInboxItem, threadID string) {
	if item.ChatType == event.ChatDM {
		return
	}
	target := item.ParentID
	if target == "" {
		target = item.RootID
	}
	if c.sentByBot(ctx, stripPrefix(target)) {
		item.BotThread = true
		return
	}
	_, item.BotThread = c.botPostedInThread(ctx, threadID)
}

// messageAddressesBot: the message was sent by the app (its bot) or mentions
// the bot by open_id.
func messageAddressesBot(msg *larkim.Message, appID, botID string) bool {
	if msg == nil {
		return false
	}
	if messageFromApp(msg, appID) {
		return true
	}
	for _, m := range msg.Mentions {
		if m != nil && botID != "" && deref(m.Id) == botID {
			return true
		}
	}
	return false
}

// botNameTimeout bounds the name lookups of one bot inbox message.
const botNameTimeout = 3 * time.Second

// nameBotInboxItem fills the sender's and the group's names when Lark gives
// them, so whoever reads the inbox (an owner approving a request from someone
// new, say) sees who asked and where. Best effort: a failed lookup leaves
// them empty.
func (c *Connector) nameBotInboxItem(ctx context.Context, item *connectors.BotInboxItem) {
	ctx, cancel := context.WithTimeout(ctx, botNameTimeout)
	defer cancel()
	if item.SenderName == "" && item.SenderID != "" {
		if p, ok, err := c.Enricher().EnrichOne(ctx, item.SenderID); err == nil && ok {
			item.SenderName = p.DisplayName
		}
	}
	if item.ChatType == event.ChatGroup {
		item.ChatName = c.botChatName(ctx, stripPrefix(item.ChatID))
	}
}

// botChatName is a group's name, looked up as the bot (a member of it) and
// cached; empty when Lark does not give it.
func (c *Connector) botChatName(ctx context.Context, rawChatID string) string {
	c.mu.Lock()
	name, ok := c.botChatNames[rawChatID]
	c.mu.Unlock()
	if ok {
		return name
	}
	resp, err := c.client.Im.Chat.Get(ctx, larkim.NewGetChatReqBuilder().ChatId(rawChatID).Build())
	if err != nil || resp == nil || !resp.Success() || resp.Data == nil {
		return ""
	}
	name = deref(resp.Data.Name)
	c.mu.Lock()
	if c.botChatNames == nil {
		c.botChatNames = map[string]string{}
	}
	if len(c.botChatNames) > 1000 {
		c.botChatNames = map[string]string{}
	}
	c.botChatNames[rawChatID] = name
	c.mu.Unlock()
	return name
}

// botChatType is a chat's canonical type ("dm" or "group"), looked up as the
// bot and cached; "group" when Lark does not say, so a tap there never counts
// as one in a direct chat.
func (c *Connector) botChatType(ctx context.Context, rawChatID string) string {
	if rawChatID == "" {
		return event.ChatGroup
	}
	c.mu.Lock()
	kind, ok := c.botChatTypes[rawChatID]
	c.mu.Unlock()
	if ok {
		return kind
	}
	if c.client == nil {
		return event.ChatGroup
	}
	ctx, cancel := context.WithTimeout(ctx, botNameTimeout)
	defer cancel()
	resp, err := c.client.Im.Chat.Get(ctx, larkim.NewGetChatReqBuilder().ChatId(rawChatID).Build())
	if err != nil || resp == nil || !resp.Success() || resp.Data == nil {
		return event.ChatGroup
	}
	kind = chatTypeFor(deref(resp.Data.ChatMode))
	c.mu.Lock()
	if c.botChatTypes == nil || len(c.botChatTypes) > 1000 {
		c.botChatTypes = map[string]string{}
	}
	c.botChatTypes[rawChatID] = kind
	c.mu.Unlock()
	return kind
}

// botInboxItem builds the inbox item for a live message, or false when the
// message does not address the bot: not from a person, or a group message that
// does not mention the bot (botID empty: no group message does).
func botInboxItem(ev *larkim.P2MessageReceiveV1, botID, botName string) (connectors.BotInboxItem, bool) {
	return botInboxItemIn(ev, botID, botName, nil)
}

// botInboxItemIn is botInboxItem where a group reply without a mention also
// reaches the inbox when inThread names its parent or thread root as part of a
// conversation with the bot (sent by its app, or mentioning it). Its reason
// is ReasonThreadReply for the parent, ReasonThreadRoot for the root (also
// when the parent is the root: a reply posted in the thread).
func botInboxItemIn(ev *larkim.P2MessageReceiveV1, botID, botName string, inThread func(ids []string) (string, bool)) (connectors.BotInboxItem, bool) {
	if ev == nil || ev.Event == nil || ev.Event.Message == nil || ev.Event.Sender == nil {
		return connectors.BotInboxItem{}, false
	}
	sender := ev.Event.Sender
	if deref(sender.SenderType) != "user" || sender.SenderId == nil || deref(sender.SenderId.OpenId) == "" {
		return connectors.BotInboxItem{}, false
	}
	msg := ev.Event.Message
	chatType := chatTypeFor(deref(msg.ChatType))
	mentioned, others, via, reason, reasonID := false, 0, "", connectors.ReasonDM, ""
	for _, m := range msg.Mentions {
		if m == nil {
			continue
		}
		if m.Id != nil && botID != "" && deref(m.Id.OpenId) == botID {
			mentioned = true
		} else {
			others++
		}
	}
	if chatType != event.ChatDM && mentioned {
		reason = connectors.ReasonMention
	}
	if chatType != event.ChatDM && !mentioned {
		var ids []string
		for _, id := range []string{deref(msg.ParentId), deref(msg.RootId)} {
			if id != "" && (len(ids) == 0 || ids[0] != id) {
				ids = append(ids, id)
			}
		}
		if botID == "" || len(ids) == 0 || inThread == nil {
			return connectors.BotInboxItem{}, false
		}
		found, ok := inThread(ids)
		if !ok {
			return connectors.BotInboxItem{}, false
		}
		via, reasonID, reason = "thread", canonMsgID(found), connectors.ReasonThreadReply
		if found == deref(msg.RootId) {
			reason = connectors.ReasonThreadRoot
		}
	}
	msgType := deref(msg.MessageType)
	parsed := parseContent(msgType, deref(msg.Content))
	item := connectors.BotInboxItem{
		ID:       canonMsgID(deref(msg.MessageId)),
		Platform: event.PlatformLark,
		ChatID:   canonChatID(deref(msg.ChatId)),
		ChatType: chatType,
		ThreadID: deref(msg.ThreadId),
		SenderID: deref(sender.SenderId.OpenId),
		MsgType:  msgType,
		Text:     readableText(parsed.Text, msg.Mentions, botID, botName),
		TS:       parseMillis(deref(msg.CreateTime)).Format(time.RFC3339),
		Via:      via,
		Reason:   reason,
		ReasonID: reasonID,
	}
	if chatType != event.ChatDM {
		item.OtherMentions = &others
	}
	if root := deref(msg.RootId); root != "" {
		item.RootID = canonMsgID(root)
	}
	if parent := deref(msg.ParentId); parent != "" {
		item.ParentID = canonMsgID(parent)
	}
	for _, a := range parsed.Attachments {
		item.Attachments = append(item.Attachments, connectors.BotAttachment{Type: a.Type, Name: a.Name})
	}
	return item, true
}

// readableText replaces Lark's mention placeholders ("@_user_1") with "@Name"
// and drops the bot's own mention, which only says who the message is for.
func readableText(text string, mentions []*larkim.MentionEvent, botID, botName string) string {
	for _, m := range mentions {
		if m == nil {
			continue
		}
		key, name := deref(m.Key), deref(m.Name)
		isBot := botID != "" && m.Id != nil && deref(m.Id.OpenId) == botID
		with := ""
		if !isBot {
			with = "@" + name
			if name == "" {
				with = "@someone"
			}
		}
		if key != "" {
			// A post's at-element without a name flattens to "@" + key.
			text = strings.ReplaceAll(text, "@"+key, with)
			text = strings.ReplaceAll(text, key, with)
		}
		if isBot && name != "" {
			text = strings.ReplaceAll(text, "@"+name, "")
		}
	}
	if botName != "" {
		text = strings.ReplaceAll(text, "@"+botName, "")
	}
	lines := strings.Split(text, "\n")
	for i, line := range lines {
		lines[i] = strings.Join(strings.Fields(line), " ")
	}
	return strings.TrimSpace(strings.Join(lines, "\n"))
}

// BotSend implements connectors.BotMessenger: sends as the app's bot (tenant
// token), as Markdown in a post message unless Plain is set. Markdown Lark
// refuses is sent again as plain text. In a group, "@Full Name" of a member
// is sent as a real mention.
func (c *Connector) BotSend(ctx context.Context, req connectors.BotSendRequest) (connectors.BotSent, error) {
	if !strings.HasPrefix(req.ChatID, event.PlatformLark+":") {
		return connectors.BotSent{}, fmt.Errorf("lark bot send: chat %q is not a lark chat", req.ChatID)
	}
	if strings.TrimSpace(req.Text) == "" {
		return connectors.BotSent{}, errors.New("lark bot send: empty text")
	}
	if req.Card {
		id, err := c.botSendOnce(ctx, req, "interactive", cardContent(req.Title, req.Text, req.Input, req.Buttons...), dedupeKey(req.Key, "card"))
		if err != nil {
			return connectors.BotSent{}, err
		}
		return connectors.BotSent{SentID: id, Format: "card"}, nil
	}
	req.Text = c.withMentions(ctx, stripPrefix(req.ChatID), req.Text)
	if !req.Plain {
		id, err := c.botSendOnce(ctx, req, "post", postContent(req.Text), dedupeKey(req.Key, "md"))
		if err == nil {
			return connectors.BotSent{SentID: id, Format: "markdown"}, nil
		}
		var refused *larkRefused
		if !errors.As(err, &refused) {
			return connectors.BotSent{}, err
		}
		c.log.Warn("lark bot send: markdown refused, sending plain text", "chat", req.ChatID, "err", err)
	}
	content, _ := json.Marshal(map[string]string{"text": req.Text})
	id, err := c.botSendOnce(ctx, req, "text", string(content), dedupeKey(req.Key, "text"))
	if err != nil {
		return connectors.BotSent{}, err
	}
	return connectors.BotSent{SentID: id, Format: "text"}, nil
}

// larkRefused is Lark's answer that it will not take this content (a 4xx-like
// business error), as opposed to a failure to reach it.
type larkRefused struct {
	code int
	msg  string
}

func (e *larkRefused) Error() string { return fmt.Sprintf("code=%d msg=%s", e.code, e.msg) }

func (c *Connector) botSendOnce(ctx context.Context, req connectors.BotSendRequest, msgType, content, uuid string) (string, error) {
	if req.ReplyTo != "" {
		b := larkim.NewReplyMessageReqBodyBuilder().MsgType(msgType).Content(content).ReplyInThread(req.InThread)
		if uuid != "" {
			b = b.Uuid(uuid)
		}
		resp, err := c.client.Im.Message.Reply(ctx, larkim.NewReplyMessageReqBuilder().
			MessageId(stripPrefix(req.ReplyTo)).Body(b.Build()).Build())
		if err != nil {
			return "", fmt.Errorf("lark bot reply: %w", err)
		}
		if !resp.Success() {
			return "", fmt.Errorf("lark bot reply: %w", &larkRefused{resp.Code, resp.Msg})
		}
		c.noteBotPost(deref(resp.Data.ThreadId), canonMsgID(deref(resp.Data.MessageId)))
		return canonMsgID(deref(resp.Data.MessageId)), nil
	}
	raw := stripPrefix(req.ChatID)
	b := larkim.NewCreateMessageReqBodyBuilder().ReceiveId(raw).MsgType(msgType).Content(content)
	if uuid != "" {
		b = b.Uuid(uuid)
	}
	resp, err := c.client.Im.Message.Create(ctx, larkim.NewCreateMessageReqBuilder().
		ReceiveIdType(larkReceiveIDType(raw)).Body(b.Build()).Build())
	if err != nil {
		return "", fmt.Errorf("lark bot send: %w", err)
	}
	if !resp.Success() {
		return "", fmt.Errorf("lark bot send: %w", &larkRefused{resp.Code, resp.Msg})
	}
	return canonMsgID(deref(resp.Data.MessageId)), nil
}

// postContent is a post message holding one Markdown paragraph.
func postContent(markdown string) string {
	b, _ := json.Marshal(map[string]any{
		"en_us": map[string]any{
			"content": [][]map[string]string{{{"tag": "md", "text": markdown}}},
		},
	})
	return string(b)
}

// cardContent is a card: a header when there is a title, the Markdown (a line
// "---" becomes a divider), then the buttons in one row when there are any. update_multi lets the bot edit it for everyone who
// sees it (BotEdit). A tap reaches the app as card.action.trigger with the
// button's value.
func cardContent(title, markdown string, input *connectors.BotInput, buttons ...connectors.BotButton) string {
	var elements []map[string]any
	for _, part := range strings.Split("\n"+markdown+"\n", "\n---\n") {
		if part = strings.TrimSpace(part); part == "" {
			continue
		}
		if len(elements) > 0 {
			elements = append(elements, map[string]any{"tag": "hr"})
		}
		elements = append(elements, map[string]any{"tag": "markdown", "content": part})
	}
	if len(buttons) > 0 {
		actions := make([]map[string]any, 0, len(buttons))
		for i, btn := range buttons {
			kind := "default"
			if btn.Style == "primary" || btn.Style == "danger" || btn.Style == "text" {
				kind = btn.Style
			}
			value := btn.Value
			if value == nil {
				value = map[string]string{}
			}
			action := map[string]any{
				"tag":   "button",
				"text":  map[string]string{"tag": "plain_text", "content": btn.Text},
				"type":  kind,
				"value": value,
			}
			if input != nil {
				// Each button submits the form, so no tap loses what was typed.
				action["action_type"], action["name"] = "form_submit", fmt.Sprintf("button%d", i)
				action = map[string]any{"tag": "column", "width": "auto", "elements": []any{action}}
			}
			actions = append(actions, action)
		}
		if input != nil {
			if len(elements) > 0 {
				elements = append(elements, map[string]any{"tag": "hr"})
			}
			elements = append(elements, map[string]any{"tag": "form", "name": "form", "elements": []any{
				inputElement(*input),
				map[string]any{"tag": "column_set", "flex_mode": "flow", "horizontal_spacing": "8px", "columns": actions},
			}})
		} else {
			elements = append(elements, map[string]any{"tag": "action", "actions": actions})
		}
	}
	card := map[string]any{
		"config":   map[string]any{"wide_screen_mode": true, "update_multi": true},
		"elements": elements,
	}
	if title != "" {
		// Grey once there is nothing to tap.
		color := "blue"
		if len(buttons) == 0 {
			color = "grey"
		}
		card["header"] = map[string]any{
			"title":    map[string]string{"tag": "plain_text", "content": title},
			"template": color,
		}
	}
	b, _ := json.Marshal(card)
	return string(b)
}

// inputElement is a card's text box: several lines, growing as one types.
func inputElement(in connectors.BotInput) map[string]any {
	el := map[string]any{
		"tag": "input", "name": connectors.BotInputKey, "input_type": "multiline_text", "rows": 2, "auto_resize": true,
		"width": "fill", "max_length": connectors.MaxBotInput,
	}
	if in.Label != "" {
		el["label"], el["label_position"] = map[string]string{"tag": "plain_text", "content": in.Label}, "top"
	}
	if in.Placeholder != "" {
		el["placeholder"] = map[string]string{"tag": "plain_text", "content": in.Placeholder}
	}
	if in.Value != "" {
		el["default_value"] = in.Value
	}
	return el
}

// BotEdit implements connectors.BotMessenger: replaces a card
// the bot sent. Lark lets an app update its cards for 14 days.
func (c *Connector) BotEdit(ctx context.Context, req connectors.BotEditRequest) error {
	if strings.TrimSpace(req.MessageID) == "" || strings.TrimSpace(req.Text) == "" {
		return errors.New("lark bot edit: message and text required")
	}
	body := larkim.NewPatchMessageReqBodyBuilder().Content(cardContent(req.Title, req.Text, req.Input, req.Buttons...)).Build()
	resp, err := c.client.Im.Message.Patch(ctx, larkim.NewPatchMessageReqBuilder().
		MessageId(stripPrefix(req.MessageID)).Body(body).Build())
	if err != nil {
		return fmt.Errorf("lark bot edit: %w", err)
	}
	if !resp.Success() {
		return fmt.Errorf("lark bot edit: %w", &larkRefused{resp.Code, resp.Msg})
	}
	return nil
}

// dedupeKey is Lark's uuid for a send (at most 50 characters): the caller's key
// and the format, hashed, so the Markdown attempt and its plain-text fallback
// are distinct sends.
func dedupeKey(key, format string) string {
	if key == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(key + "\x00" + format))
	return hex.EncodeToString(sum[:])[:40]
}

// BotReact implements connectors.BotMessenger: the bot's reaction (a Lark
// emoji_type such as "Get" or "THUMBSUP") on a message.
func (c *Connector) BotReact(ctx context.Context, msgID, emoji string) error {
	if strings.TrimSpace(emoji) == "" || strings.TrimSpace(msgID) == "" {
		return errors.New("lark bot react: message and emoji required")
	}
	body := larkim.NewCreateMessageReactionReqBodyBuilder().
		ReactionType(larkim.NewEmojiBuilder().EmojiType(emoji).Build()).Build()
	resp, err := c.client.Im.MessageReaction.Create(ctx, larkim.NewCreateMessageReactionReqBuilder().
		MessageId(stripPrefix(msgID)).Body(body).Build())
	if err != nil {
		return fmt.Errorf("lark bot react: %w", err)
	}
	if !resp.Success() {
		return fmt.Errorf("lark bot react: %w", &larkRefused{resp.Code, resp.Msg})
	}
	return nil
}

var _ connectors.BotMessenger = (*Connector)(nil)
