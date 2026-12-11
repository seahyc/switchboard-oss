package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// BotRequests lets a bot with an allow list take requests from everyone else,
// for its owner to approve. With a Window, the bot inbox also shows anyone
// else's direct messages to the bot and group messages that @mention it (an
// @all is not a mention of the bot), marked "needs_approval". Before the owner
// decides, the bot may post one short acknowledgement of such a request, in
// reply to it (POST /bot/send with ack_for), within PerChat and PerDay caps
// over the last 24 hours. The agent records the owner's decision with POST
// /bot/request: an approval lets the bot reply to that request (and react and
// edit in its chat) for Window; a rejection lets it post one closing note.
type BotRequests struct {
	// Window is how long an approval lets the bot reply to the request.
	// Zero turns requests off: everyone else's messages stay hidden.
	Window time.Duration
	// PerChat caps the requests acknowledged in one chat in 24 hours (default 3).
	PerChat int
	// PerDay caps the requests acknowledged in all chats in 24 hours (default 20).
	PerDay int
}

const (
	defaultRequestAcksPerChat = 3
	defaultRequestAcksPerDay  = 20
	// maxAckText bounds an acknowledgement or closing note: a line, not an answer.
	maxAckText = 500
)

func (r BotRequests) withDefaults() BotRequests {
	if r.PerChat <= 0 {
		r.PerChat = defaultRequestAcksPerChat
	}
	if r.PerDay <= 0 {
		r.PerDay = defaultRequestAcksPerDay
	}
	return r
}

// requestsOn reports whether the bot takes requests from people off its list.
func (d *Daemon) requestsOn() bool {
	return d.botAllow != nil && d.botRequests.Window > 0
}

// botRequest returns the inbox item of a request: a message to the bot from
// someone not on the allow list. ErrBotNotAllowed when it is not one.
func (d *Daemon) botRequest(ctx context.Context, id string) (connectors.BotInboxItem, error) {
	var item connectors.BotInboxItem
	if !d.requestsOn() {
		return item, fmt.Errorf("%w: this bot takes no requests (-bot-request-window)", connectors.ErrBotNotAllowed)
	}
	raw, ok, err := d.store.BotInboxItemJSON(ctx, id)
	if err != nil {
		return item, err
	}
	if !ok {
		return item, fmt.Errorf("%w: message %s is not in the bot inbox", connectors.ErrBotNotAllowed, id)
	}
	if err := json.Unmarshal(raw, &item); err != nil {
		return item, fmt.Errorf("bot request %s: %w", id, err)
	}
	if item.ChatType != "dm" && item.ChatType != "group" {
		return item, fmt.Errorf("%w: message %s is not a request", connectors.ErrBotNotAllowed, id)
	}
	for _, s := range d.botSenders(item.Platform) {
		if s == item.SenderID {
			return item, fmt.Errorf("%w: message %s is from someone the bot serves; it needs no approval", connectors.ErrBotNotAllowed, id)
		}
	}
	return item, nil
}

// botMayAck checks an acknowledgement (req.AckFor): a short reply to a request
// in its chat, the first before a decision, within the caps, or one closing
// note after a rejection.
func (d *Daemon) botMayAck(ctx context.Context, req connectors.BotSendRequest) error {
	item, err := d.botRequest(ctx, req.AckFor)
	if err != nil {
		return err
	}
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

// recordAck counts an acknowledgement that was posted.
func (d *Daemon) recordAck(ctx context.Context, req connectors.BotSendRequest) {
	if err := d.store.RecordBotRequestAck(ctx, platformOf(req.ChatID), req.AckFor, req.ChatID, time.Now()); err != nil {
		d.log.Error("bot request: ack record failed", "id", req.AckFor, "err", err)
	}
}

// BotDecide implements api.BotRequestBackend: the owner's decision on a
// request, recorded once.
func (d *Daemon) BotDecide(ctx context.Context, msgID, decision string, proof api.BotDecisionProof) (time.Time, error) {
	item, err := d.botRequest(ctx, msgID)
	if err != nil {
		return time.Time{}, err
	}
	if decision == store.BotRequestApproved && d.botProof.on() {
		if err := d.proveApproval(ctx, item, proof); err != nil {
			d.log.Warn("bot request approval refused", "id", item.ID, "error", err)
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
	d.log.Info("bot request decided", "id", item.ID, "chat", item.ChatID, "decision", decision)
	if decision != store.BotRequestApproved {
		return time.Time{}, nil
	}
	return until, nil
}
