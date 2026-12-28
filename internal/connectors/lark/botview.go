package lark

import (
	"context"
	"encoding/json"
	"time"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// BotInboxItemFromArchive implements connectors.BotInboxView: the bot inbox
// item of an archived message the bot's account saw, rebuilt from its raw
// payload (a websocket event or a listed message, whichever account stored it
// first), or false when it does not address the bot. The same rules decide as
// on arrival: a direct message, a group message that mentions the bot, or a
// group reply in a thread with the bot.
func (c *Connector) BotInboxItemFromArchive(ctx context.Context, m event.Message) (connectors.BotInboxItem, bool) {
	if m.Kind == event.KindCard {
		if item, ok := cardActionItem(m); ok {
			c.nameBotInboxItem(ctx, &item)
			return item, true
		}
	}
	ev, ok := archivedReceiveEvent(m)
	if !ok {
		return connectors.BotInboxItem{}, false
	}
	bot, err := c.BotIdentity(ctx)
	if err != nil {
		// As on arrival: without the bot's id only direct messages address it.
		bot = connectors.BotIdentity{}
	}
	threadID := ""
	if ev.Event != nil && ev.Event.Message != nil {
		threadID = deref(ev.Event.Message.ThreadId)
	}
	inThread := func(ids []string) (string, bool) {
		if found, ok := c.botInThread(ctx, bot.ID, ids); ok {
			return found, true
		}
		// A thread the app has posted in, though neither the parent nor the root is the app's message.
		return c.botPostedInThread(ctx, threadID)
	}
	item, ok := botInboxItemIn(ev, bot.ID, bot.Name, inThread)
	if !ok {
		return connectors.BotInboxItem{}, false
	}
	useForwardedText(&item, m.Text)
	c.markBotThread(ctx, &item, threadID)
	c.nameBotInboxItem(ctx, &item)
	return item, true
}

var _ connectors.BotInboxView = (*Connector)(nil)

// archivedReceiveEvent turns an archived Lark message's raw payload back into
// the websocket event it was, or would have been.
func archivedReceiveEvent(m event.Message) (*larkim.P2MessageReceiveV1, bool) {
	if m.Platform != event.PlatformLark || len(m.Raw) == 0 {
		return nil, false
	}
	var probe map[string]json.RawMessage
	if json.Unmarshal(m.Raw, &probe) != nil {
		return nil, false
	}
	if _, live := probe["message"]; live {
		var data larkim.P2MessageReceiveV1Data
		if json.Unmarshal(m.Raw, &data) != nil || data.Message == nil {
			return nil, false
		}
		return &larkim.P2MessageReceiveV1{Event: &data}, true
	}
	var listed larkim.Message
	if json.Unmarshal(m.Raw, &listed) != nil || listed.MessageId == nil || listed.Sender == nil {
		return nil, false
	}
	return &larkim.P2MessageReceiveV1{Event: listedAsReceived(&listed, m.ChatType)}, true
}

// listedAsReceived maps a message listed through the API (backfill, polling)
// onto the websocket event's shape. chatType is the canonical type the
// archive recorded ("dm" or "group").
func listedAsReceived(msg *larkim.Message, chatType string) *larkim.P2MessageReceiveV1Data {
	larkType := "group"
	if chatType == event.ChatDM {
		larkType = "p2p"
	}
	em := &larkim.EventMessage{
		MessageId:   msg.MessageId,
		RootId:      msg.RootId,
		ParentId:    msg.ParentId,
		CreateTime:  msg.CreateTime,
		UpdateTime:  msg.UpdateTime,
		ChatId:      msg.ChatId,
		ThreadId:    msg.ThreadId,
		ChatType:    &larkType,
		MessageType: msg.MsgType,
	}
	if msg.Body != nil {
		em.Content = msg.Body.Content
	}
	for _, mt := range msg.Mentions {
		if mt == nil {
			continue
		}
		id := mt.Id
		em.Mentions = append(em.Mentions, &larkim.MentionEvent{Key: mt.Key, Name: mt.Name, Id: &larkim.UserId{OpenId: id}})
	}
	sender := &larkim.EventSender{SenderType: msg.Sender.SenderType}
	if msg.Sender.Id != nil {
		sender.SenderId = &larkim.UserId{OpenId: msg.Sender.Id}
	}
	return &larkim.P2MessageReceiveV1Data{Sender: sender, Message: em}
}

// cardActionItem is the inbox item of a tap on a button of a card (a
// card.action.trigger the app received, archived by mapCardAction): from the
// person who tapped, replying to the card, its text the button's value as
// JSON, with what they typed in the card's text box (connectors.BotInput).
// False for anything else.
func cardActionItem(m event.Message) (connectors.BotInboxItem, bool) {
	if m.Platform != event.PlatformLark || len(m.Raw) == 0 || m.ReplyTo == "" || m.Sender.PlatformUserID == "" {
		return connectors.BotInboxItem{}, false
	}
	var raw struct {
		Operator *struct {
			OpenID string `json:"open_id"`
		} `json:"operator"`
		Action *struct {
			Tag   string         `json:"tag"`
			Value map[string]any `json:"value"`
			Form  map[string]any `json:"form_value"`
		} `json:"action"`
	}
	if json.Unmarshal(m.Raw, &raw) != nil || raw.Operator == nil || raw.Action == nil {
		return connectors.BotInboxItem{}, false
	}
	if raw.Operator.OpenID != m.Sender.PlatformUserID {
		return connectors.BotInboxItem{}, false
	}
	value := raw.Action.Value
	if value == nil {
		value = map[string]any{}
	}
	// The words of the card's text box, under a key of their own: whatever
	// someone types, it cannot pass for the button's value.
	if words, ok := raw.Action.Form[connectors.BotInputKey].(string); ok {
		value[connectors.BotInputKey] = words
	}
	text, err := json.Marshal(value)
	if err != nil {
		return connectors.BotInboxItem{}, false
	}
	chatType := m.ChatType
	if chatType != event.ChatDM {
		chatType = event.ChatGroup
	}
	return connectors.BotInboxItem{
		ID:       m.ID,
		Platform: event.PlatformLark,
		ChatID:   m.ChatID,
		ChatType: chatType,
		ParentID: m.ReplyTo,
		SenderID: m.Sender.PlatformUserID,
		MsgType:  connectors.MsgTypeCardAction,
		Text:     string(text),
		TS:       m.TS.UTC().Format(time.RFC3339),
		Reason:   connectors.ReasonCardAction,
	}, true
}
