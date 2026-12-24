package daemon

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/connectors/lark"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// A bot account's inbox, identity, requests and tasks (GET
// /accounts/<account>/inbox|identity, POST …/request|task, and ack_for on
// …/send): what replaced the /bot/* endpoints. Everything is judged from the
// archive: the inbox is the bot account's feed filtered to what addresses the
// bot, a request is a message the bot account sighted from someone it does not
// serve, and who the bot may write to comes from the account's own sightings
// (mayWriteAs).

// botAccount resolves account to a bot account and its messenger.
func (d *Daemon) botAccount(account string) (sendTarget, connectors.BotMessenger, error) {
	t, err := d.sendTargetFor(account)
	if err != nil {
		return t, nil, err
	}
	bm, ok := t.inst.(connectors.BotMessenger)
	if !t.bot || !ok {
		return t, nil, fmt.Errorf("%w: %s is not a bot account", connectors.ErrNoBot, account)
	}
	return t, bm, nil
}

// requestsOnFor reports whether the bot of t takes requests from people it
// does not serve, for its owner to approve.
func (d *Daemon) requestsOnFor(t sendTarget) bool {
	return d.botServes(t) != nil && d.botRequests.Window > 0
}

// InboxAs implements api.AccountBotBackend: the messages people addressed to
// the bot account, from its feed. Seqs are botViewBase plus the feed seq, as
// the retired GET /bot/inbox gave them, so a reader's cursor carries over; a
// reader starts with after=-1 to learn last_seq.
func (d *Daemon) InboxAs(ctx context.Context, account string, after int64, limit int) (api.BotInboxResult, error) {
	t, bm, err := d.botAccount(account)
	if err != nil {
		return api.BotInboxResult{}, err
	}
	// The connector may learn its bot only on the first message after a restart; ask now (cached once known).
	_, _ = bm.BotIdentity(ctx)
	view, ok := t.inst.(connectors.BotInboxView)
	if !ok {
		return api.BotInboxResult{}, fmt.Errorf("%w: %s has no inbox", connectors.ErrNoBot, account)
	}
	// A cursor below botViewBase was kept from the retired bot_inbox table
	// (GET /bot/inbox before its view): it moves to the feed (legacyBotCursor).
	_, botID, _ := cutPlatform(account)
	from := store.BotFrom{Senders: d.botServes(t), Groups: d.botGroupWindow > 0, Requests: d.requestsOnFor(t)}
	res, err := d.botInboxView(ctx, t.inst.Name(), view, account, botID, after, limit, from)
	res.Items = d.withConversations(ctx, account, d.withThreads(ctx, d.withParents(ctx, res.Items)))
	return res, err
}

// maxBotDocBytes bounds the text GET /accounts/<account>/doc returns.
const maxBotDocBytes = 256 << 10

// DocAs implements api.AccountDocBackend: a document linked in chat, read as
// the bot. The link must be one the chat saw (the extractor's row or the
// message text), and the app must be able to open it.
func (d *Daemon) DocAs(ctx context.Context, account, rawURL, chat string) (api.BotDocResult, error) {
	t, _, err := d.botAccount(account)
	if err != nil {
		return api.BotDocResult{}, err
	}
	dr, ok := t.inst.(connectors.BotDocReader)
	if !ok {
		return api.BotDocResult{}, fmt.Errorf("%w: %s cannot read documents", connectors.ErrNoBot, account)
	}
	kind, token, err := docRef(rawURL)
	if err != nil {
		return api.BotDocResult{}, err
	}
	chatID, err := chatIDOf(chat)
	if err != nil {
		return api.BotDocResult{}, err
	}
	linked, err := d.store.DocLinkedInChat(ctx, chatID, "lark:"+kind+":"+token, token)
	if err != nil {
		return api.BotDocResult{}, err
	}
	if !linked {
		return api.BotDocResult{}, fmt.Errorf("%w: the document is not linked in %s", connectors.ErrBotNotAllowed, chatID)
	}
	title, text, err := dr.BotDocText(ctx, kind, token)
	if err != nil {
		return api.BotDocResult{}, err
	}
	if len(text) > maxBotDocBytes {
		text = strings.ToValidUTF8(text[:maxBotDocBytes], "") + "\n\n[truncated]"
	}
	return api.BotDocResult{Title: title, Text: text}, nil
}

// docRef reads "docx:<token>", "wiki:<token>" or a full Lark document link.
func docRef(raw string) (kind, token string, err error) {
	raw = strings.TrimSpace(raw)
	if k, tok, ok := strings.Cut(raw, ":"); ok && (k == "docx" || k == "wiki") {
		kind, token = k, tok
	} else if links := lark.DocLinks(raw, 1); len(links) == 1 {
		kind, token, _ = strings.Cut(links[0], ":")
	} else {
		return "", "", fmt.Errorf("%w: not a Lark document link", connectors.ErrBotNotAllowed)
	}
	if len(token) < 20 {
		return "", "", fmt.Errorf("%w: bad document token", connectors.ErrBotNotAllowed)
	}
	for _, r := range token {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9') {
			return "", "", fmt.Errorf("%w: bad document token", connectors.ErrBotNotAllowed)
		}
	}
	return kind, token, nil
}

// chatIDOf normalises an open_chat id or a canonical Lark chat id.
func chatIDOf(chat string) (string, error) {
	chat = strings.TrimSpace(chat)
	if strings.HasPrefix(chat, "oc_") {
		chat = "lark:" + chat
	}
	if !strings.HasPrefix(chat, "lark:oc_") || len(chat) <= len("lark:oc_") {
		return "", fmt.Errorf("%w: chat must be a Lark group or direct chat", connectors.ErrBotNotAllowed)
	}
	return chat, nil
}

// IdentityAs implements api.AccountBotBackend.
func (d *Daemon) IdentityAs(ctx context.Context, account string) (connectors.BotIdentity, error) {
	_, bm, err := d.botAccount(account)
	if err != nil {
		return connectors.BotIdentity{}, err
	}
	return bm.BotIdentity(ctx)
}

// TaskAs implements api.AccountBotBackend: a write by the bot on a task given
// to it. The connector checks the task is assigned to its bot; the people the
// bot serves decide whose tasks it takes.
func (d *Daemon) TaskAs(ctx context.Context, account string, req connectors.BotTaskRequest) (connectors.BotTaskResult, error) {
	t, _, err := d.botAccount(account)
	if err != nil {
		return connectors.BotTaskResult{}, err
	}
	bt, ok := t.inst.(connectors.BotTasker)
	if !ok {
		return connectors.BotTaskResult{}, fmt.Errorf("%w: %s has no bot that takes tasks", connectors.ErrNoBot, account)
	}
	if req.Platform != "" && req.Platform != t.inst.Name() {
		return connectors.BotTaskResult{}, fmt.Errorf("%w: %s is not a %s account", connectors.ErrBotNotAllowed, account, req.Platform)
	}
	req.Platform = t.inst.Name()
	if err := d.take(t); err != nil {
		return connectors.BotTaskResult{}, err
	}
	var mayAsk func(string) bool
	if serves := d.botServes(t); serves != nil {
		mayAsk = func(id string) bool { return id != "" && slices.Contains(serves, id) }
	}
	return bt.BotTask(ctx, req, mayAsk)
}

// requestAs returns the inbox item of a request to the bot of t: a message its
// account sighted, addressed to the bot, from someone it does not serve.
func (d *Daemon) requestAs(ctx context.Context, t sendTarget, id string) (connectors.BotInboxItem, error) {
	var item connectors.BotInboxItem
	if !d.requestsOnFor(t) {
		return item, fmt.Errorf("%w: this bot takes no requests (-bot-request-window)", connectors.ErrBotNotAllowed)
	}
	if _, ok, err := d.store.SightingSeq(ctx, id, t.account); err != nil {
		return item, err
	} else if !ok {
		return item, fmt.Errorf("%w: message %s did not reach %s", connectors.ErrBotNotAllowed, id, t.account)
	}
	m, ok, err := d.store.MessageByID(ctx, id)
	if err != nil {
		return item, err
	}
	view, vok := t.inst.(connectors.BotInboxView)
	if !ok || !vok {
		return item, fmt.Errorf("%w: message %s is not in the archive", connectors.ErrBotNotAllowed, id)
	}
	if item, ok = view.BotInboxItemFromArchive(ctx, m); !ok {
		return item, fmt.Errorf("%w: message %s does not address the bot", connectors.ErrBotNotAllowed, id)
	}
	if item.ChatType != "dm" && item.ChatType != "group" {
		return item, fmt.Errorf("%w: message %s is not a request", connectors.ErrBotNotAllowed, id)
	}
	if slices.Contains(d.botServes(t), item.SenderID) {
		return item, fmt.Errorf("%w: message %s is from someone the bot serves; it needs no approval", connectors.ErrBotNotAllowed, id)
	}
	return item, nil
}

// DecideAs implements api.AccountBotBackend: the owner's decision on a
// request, recorded once. An approval needs the owner's proof when the daemon
// asks for one (-bot-request-owner-chats, -bot-request-signers).
func (d *Daemon) DecideAs(ctx context.Context, account, msgID, decision string, proof api.BotDecisionProof) (time.Time, error) {
	t, _, err := d.botAccount(account)
	if err != nil {
		return time.Time{}, err
	}
	item, err := d.requestAs(ctx, t, msgID)
	if err != nil {
		return time.Time{}, err
	}
	if decision == store.BotRequestApproved && d.botProof.on() {
		_, botID, _ := cutPlatform(account)
		if err := d.proveApproval(ctx, item, botID, proof); err != nil {
			d.log.Warn("bot request approval refused", "id", item.ID, "account", account, "error", err)
			return time.Time{}, err
		}
	}
	now := time.Now()
	until := now.Add(d.botRequests.Window)
	if err := d.store.DecideBotRequest(ctx, item.Platform, item.ID, item.ChatID, decision, now, until); err != nil {
		if errors.Is(err, store.ErrBotRequestDecided) {
			return time.Time{}, fmt.Errorf("%w: %s", connectors.ErrBotNotAllowed, err)
		}
		return time.Time{}, err
	}
	d.log.Info("bot request decided", "id", item.ID, "account", account, "chat", item.ChatID, "decision", decision)
	if decision != store.BotRequestApproved {
		return time.Time{}, nil
	}
	return until, nil
}

// mayAckAs checks an acknowledgement (req.AckFor) by the bot of t: a short
// reply to a request in its chat, the first before a decision, within the
// caps, or one closing note after a rejection.
func (d *Daemon) mayAckAs(ctx context.Context, t sendTarget, req connectors.BotSendRequest) error {
	item, err := d.requestAs(ctx, t, req.AckFor)
	if err != nil {
		return err
	}
	return d.ackAllowed(ctx, item, req)
}

// ackAllowed applies the acknowledgement rules to a request's item.
func (d *Daemon) ackAllowed(ctx context.Context, item connectors.BotInboxItem, req connectors.BotSendRequest) error {
	switch {
	case item.ChatID != req.ChatID:
		return fmt.Errorf("%w: request %s is in another chat", connectors.ErrBotNotAllowed, req.AckFor)
	case req.ReplyTo != req.AckFor:
		return fmt.Errorf("%w: an acknowledgement replies to its request", connectors.ErrBotNotAllowed)
	case req.Card:
		return fmt.Errorf("%w: an acknowledgement is not a card", connectors.ErrBotNotAllowed)
	case len(strings.TrimSpace(req.Text)) > maxAckText:
		return fmt.Errorf("%w: an acknowledgement is at most %d bytes", connectors.ErrBotNotAllowed, maxAckText)
	}
	state, known, err := d.store.BotRequestState(ctx, req.AckFor)
	if err != nil {
		return err
	}
	if known && state.Decision == store.BotRequestRejected {
		if state.Closed {
			return fmt.Errorf("%w: request %s was already closed", connectors.ErrBotNotAllowed, req.AckFor)
		}
		return nil
	}
	if known && state.Decision == store.BotRequestApproved {
		return fmt.Errorf("%w: request %s was approved; reply to it instead", connectors.ErrBotNotAllowed, req.AckFor)
	}
	if known && state.Acks > 0 {
		return fmt.Errorf("%w: request %s was already acknowledged", connectors.ErrBotRateLimited, req.AckFor)
	}
	since := time.Now().Add(-24 * time.Hour)
	inChat, err := d.store.BotRequestFirstAcks(ctx, item.ChatID, since)
	if err != nil {
		return err
	}
	if inChat >= d.botRequests.PerChat {
		return fmt.Errorf("%w: %d requests acknowledged in this chat in 24h", connectors.ErrBotRateLimited, inChat)
	}
	all, err := d.store.BotRequestFirstAcks(ctx, "", since)
	if err != nil {
		return err
	}
	if all >= d.botRequests.PerDay {
		return fmt.Errorf("%w: %d requests acknowledged in 24h", connectors.ErrBotRateLimited, all)
	}
	return nil
}

// replyInChatAs checks that a reply lands in the chat the send names: a
// platform posts a reply into the chat of the message replied to, whatever
// chat_id says. A bot that serves only some people may not reply to a message
// the archive does not know, since its chat cannot be checked.
func (d *Daemon) replyInChatAs(ctx context.Context, t sendTarget, chatID, replyTo string) error {
	if replyTo == "" {
		return nil
	}
	replyChat, _, ok, err := d.store.MessageRef(ctx, replyTo)
	if err != nil {
		return err
	}
	switch {
	case ok && replyChat != chatID:
		return fmt.Errorf("%w: message %s is in another chat than %s", connectors.ErrBotNotAllowed, replyTo, chatID)
	case !ok && d.botServes(t) != nil:
		return fmt.Errorf("%w: message %s is unknown, so its chat cannot be checked", connectors.ErrBotNotAllowed, replyTo)
	}
	return nil
}

var _ api.AccountBotBackend = (*Daemon)(nil)
