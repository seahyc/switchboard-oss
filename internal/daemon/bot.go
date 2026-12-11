package daemon

import (
	"context"
	"fmt"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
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
	if _, err := d.botOf(platform); err != nil {
		return api.BotInboxResult{}, err
	}
	entries, last, err := d.store.BotInbox(ctx, platform, after, limit)
	if err != nil {
		return api.BotInboxResult{}, err
	}
	return api.BotInboxResult{Items: entries, LastSeq: last}, nil
}

// BotSend implements api.Backend: sends as the platform's bot and records the
// message in the archive as the bot's, not the user's.
func (d *Daemon) BotSend(ctx context.Context, req connectors.BotSendRequest) (connectors.BotSent, error) {
	platform := platformOf(req.ChatID)
	bm, err := d.botOf(platform)
	if err != nil {
		return connectors.BotSent{}, err
	}
	sent, err := bm.BotSend(ctx, req)
	if err != nil {
		return connectors.BotSent{}, err
	}
	if sent.SentID != "" {
		bot, _ := bm.BotIdentity(ctx)
		now := time.Now().UTC()
		m := event.Message{
			ID:         sent.SentID,
			Platform:   platform,
			ChatID:     req.ChatID,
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
	return bm.BotEdit(ctx, msgID, text)
}

// BotReact implements api.Backend.
func (d *Daemon) BotReact(ctx context.Context, msgID, emoji string) error {
	bm, err := d.botOf(platformOf(msgID))
	if err != nil {
		return err
	}
	return bm.BotReact(ctx, msgID, emoji)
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
