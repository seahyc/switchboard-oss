package daemon

import (
	"context"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
)

// BotRequests lets a bot with an allow list take requests from everyone else,
// for its owner to approve. With a Window, the bot account's inbox (GET
// /accounts/<account>/inbox) also shows anyone else's direct messages to the
// bot and group messages that @mention it (an @all is not a mention of the
// bot), marked "needs_approval". Before the owner decides, the bot may post
// one short acknowledgement of such a request, in reply to it (POST
// /accounts/<account>/send with ack_for), within PerChat and PerDay caps over
// the last 24 hours. The agent records the owner's decision with POST
// /accounts/<account>/request: an approval lets the bot reply to that request
// (and react and edit in its chat) for Window; a rejection lets it post one
// closing note.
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

// recordAck counts an acknowledgement that was posted, as sentID.
func (d *Daemon) recordAck(ctx context.Context, req connectors.BotSendRequest, sentID string) {
	if err := d.store.RecordBotRequestAck(ctx, platformOf(req.ChatID), req.AckFor, req.ChatID, sentID, time.Now()); err != nil {
		d.log.Error("bot request: ack record failed", "id", req.AckFor, "err", err)
	}
}
