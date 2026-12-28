package daemon

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/accounts"
	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// Sending as an account (POST /accounts/<account>/…, design §7).
//
// Only an account a bot may send as qualifies: a bot account (a Lark app's bot,
// any app) or an account that is not the user's own (accounts file owner
// false, a bot's own mailbox). Never the user. Each account has its own
// recipient allow list and caps:
//
//   - A bot writes in a direct chat where someone it serves wrote to it in the
//     last two weeks, or a group where one of them addressed it within the
//     group window, judged from the bot account's own feed. Its allow list is
//     the accounts file's allow_file for it, else -bot-allow-file; with
//     neither it serves everyone.
//   - Any other account writes only in the chat ids its allow_file lists, and
//     only in chats that are its own. Without an allow_file it sends nothing.

// SendAsPolicy is how one account may be sent as.
type SendAsPolicy struct {
	// Allow: for a bot, the people it serves (platform user ids); nil falls
	// back to -bot-allow-file. For another account, the chat ids it may write
	// in; nil or empty refuses every send.
	Allow []string
	// PerMinute and PerDay cap sends, edits, reactions and files (0 = no cap).
	PerMinute, PerDay int
}

type sendAsRegistry struct {
	mu       sync.Mutex
	bots     map[connectors.Connector]SendAsPolicy // the bot of an instance
	accounts map[string]SendAsPolicy               // another account, by id
	guards   map[string]*api.OutboundGuard         // caps, by account id
}

// SetBotSendPolicy sets how the bot of instance c may be sent as. Call before Run.
func (d *Daemon) SetBotSendPolicy(c connectors.Connector, p SendAsPolicy) {
	d.sendAs.mu.Lock()
	defer d.sendAs.mu.Unlock()
	if d.sendAs.bots == nil {
		d.sendAs.bots = map[connectors.Connector]SendAsPolicy{}
	}
	d.sendAs.bots[c] = p
}

// SetAccountSendPolicy sets how a not-owned account may be sent as. Call before Run.
func (d *Daemon) SetAccountSendPolicy(account string, p SendAsPolicy) {
	d.sendAs.mu.Lock()
	defer d.sendAs.mu.Unlock()
	if d.sendAs.accounts == nil {
		d.sendAs.accounts = map[string]SendAsPolicy{}
	}
	d.sendAs.accounts[account] = p
}

// sendTarget is a resolved account to send as.
type sendTarget struct {
	account string
	inst    connectors.Connector
	bot     bool
	policy  SendAsPolicy
}

var errNotSendable = errors.New("not an account a bot may send as")

// sendTargetFor resolves account: the instance that reads as it, and whether
// it is a bot. The user's own accounts are refused. A connector may name its
// bot account only once it has looked its bot up (Lark does on the first live
// message after a restart), so an account not found is looked for again after
// asking each bot its identity (cached by the connector once known).
func (d *Daemon) sendTargetFor(account string) (sendTarget, error) {
	t, err := d.findSendTarget(account)
	if err == nil || !errors.Is(err, errNotSendable) {
		return t, err
	}
	d.sendAs.mu.Lock()
	var bots []connectors.BotMessenger
	for _, c := range d.instances {
		if bm, ok := c.(connectors.BotMessenger); ok {
			bots = append(bots, bm)
		}
	}
	d.sendAs.mu.Unlock()
	if len(bots) == 0 {
		return t, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, bm := range bots {
		_, _ = bm.BotIdentity(ctx)
	}
	return d.findSendTarget(account)
}

func (d *Daemon) findSendTarget(account string) (sendTarget, error) {
	d.sendAs.mu.Lock()
	defer d.sendAs.mu.Unlock()
	for _, c := range d.instances {
		if b, ok := c.(connectors.BotAccounts); ok && slices.Contains(b.BotAccountIDs(), account) {
			p, ok := d.sendAs.bots[c]
			if !ok {
				p = SendAsPolicy{PerMinute: accounts.DefaultRatePerMinute, PerDay: accounts.DefaultRatePerDay}
			}
			return sendTarget{account: account, inst: c, bot: true, policy: p}, nil
		}
	}
	if d.notOwner[account] {
		for _, c := range d.instances {
			if ah, ok := c.(connectors.AccountHealth); ok && slices.Contains(ah.AccountIDs(), account) {
				return sendTarget{account: account, inst: c, policy: d.sendAs.accounts[account]}, nil
			}
		}
	}
	return sendTarget{}, fmt.Errorf("%w: %s is %w", connectors.ErrBotNotAllowed, account, errNotSendable)
}

// take spends one action of the account's caps.
func (d *Daemon) take(t sendTarget) error {
	d.sendAs.mu.Lock()
	g := d.sendAs.guards[t.account]
	if g == nil {
		var err error
		if g, err = api.NewOutboundGuard(api.OutboundConfig{PerMinute: t.policy.PerMinute, PerDay: t.policy.PerDay}); err != nil {
			d.sendAs.mu.Unlock()
			return err
		}
		if d.sendAs.guards == nil {
			d.sendAs.guards = map[string]*api.OutboundGuard{}
		}
		d.sendAs.guards[t.account] = g
	}
	d.sendAs.mu.Unlock()
	if _, ok := g.Take(); !ok {
		return fmt.Errorf("%w: %s", connectors.ErrBotRateLimited, t.account)
	}
	return nil
}

// botServes is the bot's allow list: nil serves everyone.
func (d *Daemon) botServes(t sendTarget) []string {
	if t.policy.Allow != nil {
		return t.policy.Allow
	}
	return d.botSenders(t.inst.Name())
}

// mayWriteAs checks a send (or a file) against the account's recipient rules.
// A bot may also write a reply to a request its owner approved that is still
// open (POST /accounts/<account>/request), in the request's chat.
func (d *Daemon) mayWriteAs(ctx context.Context, t sendTarget, chatID, replyTo string) error {
	if t.bot {
		if err := d.replyInChatAs(ctx, t, chatID, replyTo); err != nil {
			return err
		}
	}
	err := d.mayWriteChatAs(ctx, t, chatID)
	if err == nil || !t.bot || !errors.Is(err, connectors.ErrBotNotAllowed) || !d.requestsOnFor(t) || replyTo == "" {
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

// mayWriteChatAs checks a chat against the account's recipient rules.
func (d *Daemon) mayWriteChatAs(ctx context.Context, t sendTarget, chatID string) error {
	if platformOf(chatID) != t.inst.Name() {
		return fmt.Errorf("%w: %s is not a %s chat", connectors.ErrBotNotAllowed, chatID, t.inst.Name())
	}
	if !t.bot {
		if co, ok := t.inst.(connectors.ChatOwner); !ok || !co.OwnsChat(chatID) {
			return fmt.Errorf("%w: %s is not %s's chat", connectors.ErrBotNotAllowed, chatID, t.account)
		}
		if !slices.Contains(t.policy.Allow, chatID) {
			return fmt.Errorf("%w: %s is not in %s's allow list", connectors.ErrBotNotAllowed, chatID, t.account)
		}
		return nil
	}
	serves := d.botServes(t)
	if serves == nil {
		return nil
	}
	now := time.Now()
	msgs, err := d.store.AccountChatMessages(ctx, t.account, chatID, serves, now.Add(-botDMWindow), 50)
	if err != nil {
		return err
	}
	view, _ := t.inst.(connectors.BotInboxView)
	for _, m := range msgs {
		if m.ChatType == event.ChatDM {
			return nil
		}
		if d.botGroupWindow > 0 && m.TS.After(now.Add(-d.botGroupWindow)) && view != nil {
			if _, ok := view.BotInboxItemFromArchive(ctx, m); ok {
				return nil
			}
		}
	}
	return fmt.Errorf("%w: nobody %s serves wrote to it in %s recently", connectors.ErrBotNotAllowed, t.account, chatID)
}

// mayTouchAs checks a message to edit or react to: its chat must pass, or for
// a bot hold an approved request that is still open.
func (d *Daemon) mayTouchAs(ctx context.Context, t sendTarget, msgID string) (string, error) {
	chatID, _, ok, err := d.store.MessageRef(ctx, msgID)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", fmt.Errorf("%w: message %s is unknown", connectors.ErrBotNotAllowed, msgID)
	}
	err = d.mayWriteChatAs(ctx, t, chatID)
	if err == nil || !t.bot || !errors.Is(err, connectors.ErrBotNotAllowed) || !d.requestsOnFor(t) {
		return chatID, err
	}
	open, oerr := d.store.BotRequestChatOpen(ctx, chatID, time.Now())
	if oerr != nil {
		return chatID, oerr
	}
	if !open {
		return chatID, err
	}
	return chatID, nil
}

// SendAs implements api.SendAsBackend.
func (d *Daemon) SendAs(ctx context.Context, account string, req connectors.BotSendRequest) (connectors.BotSent, error) {
	t, err := d.sendTargetFor(account)
	if err != nil {
		return connectors.BotSent{}, err
	}
	if req.AckFor != "" {
		if !t.bot {
			return connectors.BotSent{}, fmt.Errorf("%w: ack_for is for a bot account", connectors.ErrBotNotAllowed)
		}
		err = d.mayAckAs(ctx, t, req)
	} else {
		err = d.mayWriteAs(ctx, t, req.ChatID, req.ReplyTo)
	}
	if err == nil && t.bot {
		err = d.notHeldByOther(ctx, account, req.ReplyTo, req.By)
	}
	if err != nil {
		return connectors.BotSent{}, err
	}
	if err := d.take(t); err != nil {
		return connectors.BotSent{}, err
	}
	if !t.bot {
		id, err := t.inst.Send(ctx, connectors.SendRequest{ChatID: req.ChatID, Text: req.Text, ReplyTo: req.ReplyTo})
		return connectors.BotSent{SentID: id, Format: "text"}, err
	}
	bm, ok := t.inst.(connectors.BotMessenger)
	if !ok {
		return connectors.BotSent{}, fmt.Errorf("%w: %s", connectors.ErrNoBot, account)
	}
	sent, err := bm.BotSend(ctx, req)
	if err != nil {
		return connectors.BotSent{}, err
	}
	if req.AckFor != "" {
		d.recordAck(ctx, req, sent.SentID)
	}
	d.recordBotSent(ctx, bm, account, sent.SentID, req.ChatID, req.ReplyTo, event.Message{Kind: botKind(req), Text: req.Text})
	return sent, nil
}

// EditAs implements api.SendAsBackend: a bot's card.
func (d *Daemon) EditAs(ctx context.Context, account string, req connectors.BotEditRequest) error {
	t, err := d.sendTargetFor(account)
	if err != nil {
		return err
	}
	bm, ok := t.inst.(connectors.BotMessenger)
	if !t.bot || !ok {
		return fmt.Errorf("%w: %s cannot edit", connectors.ErrNoBot, account)
	}
	if _, err := d.mayTouchAs(ctx, t, req.MessageID); err != nil {
		return err
	}
	if err := d.take(t); err != nil {
		return err
	}
	return bm.BotEdit(ctx, req)
}

// ReactAs implements api.SendAsBackend.
func (d *Daemon) ReactAs(ctx context.Context, account, _, msgID, emoji string) error {
	t, err := d.sendTargetFor(account)
	if err != nil {
		return err
	}
	chatID, err := d.mayTouchAs(ctx, t, msgID)
	if err != nil {
		return err
	}
	if err := d.take(t); err != nil {
		return err
	}
	if !t.bot {
		return t.inst.React(ctx, chatID, msgID, emoji)
	}
	bm, ok := t.inst.(connectors.BotMessenger)
	if !ok {
		return fmt.Errorf("%w: %s", connectors.ErrNoBot, account)
	}
	return bm.BotReact(ctx, msgID, emoji)
}

// SendFileAs implements api.SendAsBackend: a bot's file.
func (d *Daemon) SendFileAs(ctx context.Context, account string, req connectors.BotFileRequest) (connectors.BotSent, error) {
	t, err := d.sendTargetFor(account)
	if err != nil {
		return connectors.BotSent{}, err
	}
	bm, _ := t.inst.(connectors.BotMessenger)
	fs, ok := t.inst.(connectors.BotFileSender)
	if !t.bot || !ok || bm == nil {
		return connectors.BotSent{}, fmt.Errorf("%w: %s cannot send files", connectors.ErrNoBot, account)
	}
	if err := d.mayWriteAs(ctx, t, req.ChatID, req.ReplyTo); err != nil {
		return connectors.BotSent{}, err
	}
	if err := d.notHeldByOther(ctx, account, req.ReplyTo, req.By); err != nil {
		return connectors.BotSent{}, err
	}
	if err := d.take(t); err != nil {
		return connectors.BotSent{}, err
	}
	sent, err := fs.BotSendFile(ctx, req)
	if err != nil {
		return connectors.BotSent{}, err
	}
	d.recordBotSent(ctx, bm, account, sent.SentID, req.ChatID, req.ReplyTo, event.Message{Kind: event.KindMedia,
		Attachments: []event.Attachment{{Type: sent.Format, MIME: http.DetectContentType(req.Data), Name: req.Name, Size: int64(len(req.Data))}}})
	return sent, nil
}

// recordBotSent files what a bot sent in the archive as its own account's.
func (d *Daemon) recordBotSent(ctx context.Context, bm connectors.BotMessenger, account, sentID, chatID, replyTo string, m event.Message) {
	if sentID == "" {
		return
	}
	bot, _ := bm.BotIdentity(ctx)
	now := time.Now().UTC()
	m.ID, m.Platform, m.AccountID, m.ChatID = sentID, platformOf(chatID), account, chatID
	m.Sender = event.Sender{PlatformUserID: bot.ID, DisplayName: bot.Name}
	m.TS, m.IngestedAt, m.ReplyTo, m.Source = now, now, replyTo, event.SourceLive
	// A bot's thread reply must carry the thread's id, as a person's does: the
	// thread view and the relevance gate find it that way.
	if replyTo != "" {
		if parent, ok, err := d.store.MessageByID(ctx, replyTo); err == nil && ok && m.ThreadID == "" {
			m.ThreadID = parent.ThreadID
		}
	}
	if _, err := d.pipe.Ingest(ctx, m); err != nil {
		d.log.Warn("bot send: archive record failed", "id", sentID, "err", err)
	}
}

var _ api.SendAsBackend = (*Daemon)(nil)
