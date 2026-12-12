package daemon

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// fileBotInbox stores a message addressed to a connector's bot.
func (d *Daemon) fileBotInbox(ctx context.Context, item connectors.BotInboxItem) {
	added, err := d.store.AppendBotInbox(ctx, item.Platform, item.ID, item, time.Now())
	if err != nil {
		d.log.Error("bot inbox: store failed", "platform", item.Platform, "id", item.ID, "err", err)
		return
	}
	if added {
		d.log.Info("bot inbox: addressed message", "platform", item.Platform, "id", item.ID, "chat_type", item.ChatType)
	}
}

func (d *Daemon) botOf(platform string) (connectors.BotMessenger, error) {
	c, ok := d.connectors[platform]
	if !ok {
		return nil, fmt.Errorf("%w %q", connectors.ErrNoConnector, platform)
	}
	bm, ok := c.(connectors.BotMessenger)
	if !ok {
		return nil, fmt.Errorf("%w: %q", connectors.ErrNoBot, platform)
	}
	return bm, nil
}

// BotInbox implements api.Backend.
func (d *Daemon) BotInbox(ctx context.Context, platform string, after int64, limit int) (api.BotInboxResult, error) {
	bm, err := d.botOf(platform)
	if err != nil {
		return api.BotInboxResult{}, err
	}
	// The connector may learn its bot only on the first message after a
	// restart; ask now (cached once known), so the inbox does not fall back to
	// the old table, and its seqs, until a message arrives.
	_, idErr := bm.BotIdentity(ctx)
	from := store.BotFrom{Senders: d.botSenders(platform), Groups: d.botGroupWindow > 0, Requests: d.requestsOn()}
	if view, account, botID, ok := d.botViewAccount(platform); ok {
		res, err := d.botInboxView(ctx, platform, view, account, botID, after, limit, from) // botview.go
		res.Items = d.withThreads(ctx, d.withParents(ctx, res.Items))
		return res, err
	}
	if after >= botViewBase {
		// A view cursor: never read it against the old table, which it is far past.
		if idErr == nil {
			idErr = fmt.Errorf("%w: %s bot inbox view unavailable", connectors.ErrNoBot, platform)
		}
		return api.BotInboxResult{}, idErr
	}
	entries, last, err := d.store.BotInbox(ctx, platform, after, limit, from)
	if err != nil {
		return api.BotInboxResult{}, err
	}
	return api.BotInboxResult{Items: d.withThreads(ctx, d.withParents(ctx, entries)), LastSeq: last}, nil
}

// BotSend implements api.Backend: sends as the platform's bot and records the
// message in the archive as the bot's, not the user's.
func (d *Daemon) BotSend(ctx context.Context, req connectors.BotSendRequest) (connectors.BotSent, error) {
	platform := platformOf(req.ChatID)
	bm, err := d.botOf(platform)
	if err != nil {
		return connectors.BotSent{}, err
	}
	if req.AckFor != "" {
		err = d.botMayAck(ctx, req)
	} else {
		err = d.botMayWrite(ctx, req.ChatID, req.ReplyTo)
	}
	if err != nil {
		return connectors.BotSent{}, err
	}
	sent, err := bm.BotSend(ctx, req)
	if err != nil {
		return connectors.BotSent{}, err
	}
	if req.AckFor != "" {
		d.recordAck(ctx, req)
	}
	if sent.SentID != "" {
		bot, _ := bm.BotIdentity(ctx)
		now := time.Now().UTC()
		m := event.Message{
			ID:         sent.SentID,
			Platform:   platform,
			ChatID:     req.ChatID,
			AccountID:  botAccountOf(platform, bot),
			Sender:     event.Sender{PlatformUserID: bot.ID, DisplayName: bot.Name},
			TS:         now,
			Kind:       botKind(req),
			Text:       req.Text,
			ReplyTo:    req.ReplyTo,
			Source:     event.SourceLive,
			IngestedAt: now,
		}
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			d.log.Warn("bot send: archive record failed", "id", sent.SentID, "err", err)
		}
	}
	return sent, nil
}

// BotEdit implements api.Backend.
func (d *Daemon) BotEdit(ctx context.Context, msgID, text string) error {
	bm, err := d.botOf(platformOf(msgID))
	if err != nil {
		return err
	}
	if err := d.botMayTouchMessage(ctx, msgID); err != nil {
		return err
	}
	return bm.BotEdit(ctx, msgID, text)
}

// BotReact implements api.Backend.
func (d *Daemon) BotReact(ctx context.Context, msgID, emoji string) error {
	bm, err := d.botOf(platformOf(msgID))
	if err != nil {
		return err
	}
	if err := d.botMayTouchMessage(ctx, msgID); err != nil {
		return err
	}
	return bm.BotReact(ctx, msgID, emoji)
}

// BotTask implements api.BotTaskBackend: a write by the platform's bot on a
// task given to it. The connector checks the task is assigned to its bot; the
// bot allow list decides whose tasks it takes.
func (d *Daemon) BotTask(ctx context.Context, req connectors.BotTaskRequest) (connectors.BotTaskResult, error) {
	c, ok := d.connectors[req.Platform]
	if !ok {
		return connectors.BotTaskResult{}, fmt.Errorf("%w %q", connectors.ErrNoConnector, req.Platform)
	}
	bt, ok := c.(connectors.BotTasker)
	if !ok {
		return connectors.BotTaskResult{}, fmt.Errorf("%w: %q has no bot that takes tasks", connectors.ErrNoBot, req.Platform)
	}
	var mayAsk func(string) bool
	if d.botAllow != nil {
		allowed := d.botSenders(req.Platform)
		mayAsk = func(id string) bool { return id != "" && slices.Contains(allowed, id) }
	}
	return bt.BotTask(ctx, req, mayAsk)
}

// BotIdentity implements api.Backend.
func (d *Daemon) BotIdentity(ctx context.Context, platform string) (connectors.BotIdentity, error) {
	bm, err := d.botOf(platform)
	if err != nil {
		return connectors.BotIdentity{}, err
	}
	return bm.BotIdentity(ctx)
}

func botKind(req connectors.BotSendRequest) string {
	if req.Card {
		return event.KindCard
	}
	return event.KindText
}

// BotSendFile implements api.BotFileBackend: sends a file as the platform's bot
// and records it in the archive as the bot's.
func (d *Daemon) BotSendFile(ctx context.Context, req connectors.BotFileRequest) (connectors.BotSent, error) {
	platform := platformOf(req.ChatID)
	bm, err := d.botOf(platform)
	if err != nil {
		return connectors.BotSent{}, err
	}
	fs, ok := bm.(connectors.BotFileSender)
	if !ok {
		return connectors.BotSent{}, fmt.Errorf("%w: %q cannot send files", connectors.ErrNoBot, platform)
	}
	if err := d.botMayWrite(ctx, req.ChatID, req.ReplyTo); err != nil {
		return connectors.BotSent{}, err
	}
	sent, err := fs.BotSendFile(ctx, req)
	if err != nil {
		return connectors.BotSent{}, err
	}
	if sent.SentID != "" {
		bot, _ := bm.BotIdentity(ctx)
		now := time.Now().UTC()
		m := event.Message{
			ID:          sent.SentID,
			Platform:    platform,
			ChatID:      req.ChatID,
			AccountID:   botAccountOf(platform, bot),
			Sender:      event.Sender{PlatformUserID: bot.ID, DisplayName: bot.Name},
			TS:          now,
			Kind:        event.KindMedia,
			Attachments: []event.Attachment{{Type: sent.Format, MIME: http.DetectContentType(req.Data), Name: req.Name, Size: int64(len(req.Data))}},
			ReplyTo:     req.ReplyTo,
			Source:      event.SourceLive,
			IngestedAt:  now,
		}
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			d.log.Warn("bot file: archive record failed", "id", sent.SentID, "err", err)
		}
	}
	return sent, nil
}

// botDMWindow is how recently an allowed person must have written to the bot
// in a direct chat for it to write there. It matches how long the bot inbox
// keeps messages. A group chat has its own, shorter window (Config.BotGroupWindow).
const botDMWindow = 14 * 24 * time.Hour

// botAllowMap groups "<platform>:<user id>" entries by platform. Nil in, nil
// out (unrestricted); malformed entries are dropped (the flag parser rejects them).
func botAllowMap(entries []string) map[string][]string {
	if entries == nil {
		return nil
	}
	m := map[string][]string{}
	for _, e := range entries {
		platform, id, ok := strings.Cut(strings.TrimSpace(e), ":")
		if ok && platform != "" && id != "" {
			m[platform] = append(m[platform], id)
		}
	}
	return m
}

// botSenders is the inbox filter for platform: nil when bots are unrestricted,
// otherwise the allowed senders (possibly none).
func (d *Daemon) botSenders(platform string) []string {
	if d.botAllow == nil {
		return nil
	}
	if s := d.botAllow[platform]; s != nil {
		return s
	}
	return []string{}
}

// botMayWriteChat checks the bot allow list for a chat: a direct chat where an
// allowed person wrote to the bot in the last two weeks, or (with a group
// window) a group chat where one of them mentioned the bot within the window.
func (d *Daemon) botMayWriteChat(ctx context.Context, chatID string) error {
	if d.botAllow == nil {
		return nil
	}
	platform := platformOf(chatID)
	now := time.Now()
	var groupSince time.Time
	if d.botGroupWindow > 0 {
		groupSince = now.Add(-d.botGroupWindow)
	}
	ok, err := d.store.BotChatAllowed(ctx, platform, chatID, d.botSenders(platform), now.Add(-botDMWindow), groupSince)
	if err != nil {
		return err
	}
	if !ok {
		if d.botGroupWindow > 0 {
			return fmt.Errorf("%w: chat %s is neither a direct chat in which an allowed person wrote to the bot recently nor a group in which one of them mentioned it in the last %s", connectors.ErrBotNotAllowed, chatID, d.botGroupWindow)
		}
		return fmt.Errorf("%w: chat %s is not a direct chat in which an allowed person wrote to the bot recently", connectors.ErrBotNotAllowed, chatID)
	}
	return nil
}

// botMayWrite checks a send: a chat the allow list lets the bot write in, or a
// reply to a request its owner approved (BotRequests) that is still open.
func (d *Daemon) botMayWrite(ctx context.Context, chatID, replyTo string) error {
	if err := d.botReplyInChat(ctx, chatID, replyTo); err != nil {
		return err
	}
	err := d.botMayWriteChat(ctx, chatID)
	if err == nil || !errors.Is(err, connectors.ErrBotNotAllowed) || !d.requestsOn() || replyTo == "" {
		return err
	}
	open, oerr := d.store.BotRequestOpen(ctx, replyTo, chatID, time.Now())
	if oerr != nil {
		return oerr
	}
	if !open {
		return fmt.Errorf("%w; nor is it a reply to an approved request that is still open", err)
	}
	return nil
}

// botReplyInChat checks that a reply lands in the chat the send names. A
// platform posts a reply into the chat of the message replied to, whatever
// chat_id says, so without this check an allowed chat_id would carry a reply into
// any chat the bot is in (and the archive would file it under the wrong chat).
// With an allow list a reply to a message Switchboard does not know is refused:
// its chat cannot be checked.
func (d *Daemon) botReplyInChat(ctx context.Context, chatID, replyTo string) error {
	if replyTo == "" {
		return nil
	}
	replyChat, ok, err := d.store.BotInboxChat(ctx, replyTo)
	if err != nil {
		return err
	}
	if !ok {
		if replyChat, _, ok, err = d.store.MessageRef(ctx, replyTo); err != nil {
			return err
		}
	}
	switch {
	case ok && replyChat != chatID:
		return fmt.Errorf("%w: message %s is in another chat than %s", connectors.ErrBotNotAllowed, replyTo, chatID)
	case !ok && d.botAllow != nil:
		return fmt.Errorf("%w: message %s is unknown, so its chat cannot be checked", connectors.ErrBotNotAllowed, replyTo)
	}
	return nil
}

// botMayTouchMessage checks the bot allow list for a message to edit or react
// to: it must be in a chat the bot may write to, found from the bot inbox (a
// message people sent the bot) or the archive (one the bot sent).
func (d *Daemon) botMayTouchMessage(ctx context.Context, msgID string) error {
	if d.botAllow == nil {
		return nil
	}
	chatID, ok, err := d.store.BotInboxChat(ctx, msgID)
	if err != nil {
		return err
	}
	if !ok {
		if chatID, _, ok, err = d.store.MessageRef(ctx, msgID); err != nil {
			return err
		}
	}
	if !ok {
		return fmt.Errorf("%w: message %s is unknown", connectors.ErrBotNotAllowed, msgID)
	}
	err = d.botMayWriteChat(ctx, chatID)
	if err == nil || !errors.Is(err, connectors.ErrBotNotAllowed) || !d.requestsOn() {
		return err
	}
	// A chat with an approved request still open: the bot may react to the
	// request and edit its own replies there.
	open, oerr := d.store.BotRequestChatOpen(ctx, chatID, time.Now())
	if oerr != nil {
		return oerr
	}
	if !open {
		return err
	}
	return nil
}
