package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"unicode/utf8"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// The request and response bodies of a bot account's endpoints
// (/accounts/<account>/…, sendas.go). They replaced the /bot/* endpoints and
// the bot credential, which were retired in phase 4: a runtime acts as its bot
// account with its own subscriber credential (send_as).

// BotRequestBody is the POST /accounts/<account>/request request.
type BotRequestBody struct {
	MessageID string `json:"message_id"`
	Decision  string `json:"decision"`
	// At and Sig: a signer's Ed25519 signature over "switchboard bot
	// request\n<message_id>\napprove\n<at>" (base64), when the daemon takes
	// approvals only with proof (-bot-request-signers). Without them the
	// daemon looks for the owner's own "approve" (-bot-request-owner-chats).
	At  string `json:"at,omitempty"`
	Sig string `json:"sig,omitempty"`
}

// BotDecisionProof is an approval's optional signature (BotRequestBody.At/Sig).
type BotDecisionProof struct {
	At  string
	Sig string
}

// BotRequestResult is the POST /accounts/<account>/request response.
type BotRequestResult struct {
	OK        bool   `json:"ok"`
	OpenUntil string `json:"open_until,omitempty"`
}

// MaxBotFile is the largest file POST /accounts/<account>/file takes (Lark's limit for files).
const MaxBotFile = 30 << 20

// BotDocResult is the GET /accounts/<account>/doc response: a document's
// title and plain text, read as the bot.
type BotDocResult struct {
	Title string `json:"title"`
	Text  string `json:"text"`
}

// BotInboxResult is the GET /accounts/<account>/inbox response. Items are oldest first;
// LastSeq is the highest seq of the account's inbox. A reader keeps
// the seq of the last item it handled and asks for what comes after it; a new
// reader asks with after=-1 to learn LastSeq without replaying older messages.
type BotInboxResult struct {
	Items   []store.BotInboxEntry `json:"items"`
	LastSeq int64                 `json:"last_seq"`
}

// BotSendBody is the POST /accounts/<account>/send request.
type BotSendBody struct {
	ChatID string `json:"chat_id"`
	Text   string `json:"text"`
	Plain  bool   `json:"plain,omitempty"`
	Card   bool   `json:"card,omitempty"`
	// Title, with card, is the card's header.
	Title string `json:"title,omitempty"`
	// Buttons, with card, are tap targets on it (see connectors.BotSendRequest.Buttons).
	Buttons []connectors.BotButton `json:"buttons,omitempty"`
	// Input, with buttons, is a text box above them (see connectors.BotInput).
	Input    *connectors.BotInput `json:"input,omitempty"`
	ReplyTo  string               `json:"reply_to,omitempty"`
	InThread bool                 `json:"in_thread,omitempty"`
	Key      string               `json:"key,omitempty"`
	// AckFor acknowledges a request (see connectors.BotSendRequest.AckFor).
	AckFor string `json:"ack_for,omitempty"`
}

// BotEditBody is the POST /accounts/<account>/edit request.
// The card becomes what the body says: without a title or buttons it has none.
type BotEditBody struct {
	MessageID string                 `json:"message_id"`
	Text      string                 `json:"text"`
	Title     string                 `json:"title,omitempty"`
	Buttons   []connectors.BotButton `json:"buttons,omitempty"`
	Input     *connectors.BotInput   `json:"input,omitempty"`
}

// BotReactBody is the POST /accounts/<account>/react request. ChatID is optional and only
// names the recipient for the outbound allow list.
type BotReactBody struct {
	ChatID    string `json:"chat_id,omitempty"`
	MessageID string `json:"message_id"`
	Emoji     string `json:"emoji"`
}

const maxBotText = 30000

// maxBotTitle bounds a card's header, in bytes.
const maxBotTitle = 300

// maxBotButtons bounds the buttons of one card.
const maxBotButtons = 8

// checkBotInput: a text box is only useful with a button to send it.
func checkBotInput(in *connectors.BotInput, buttons int) error {
	switch {
	case in == nil:
		return nil
	case buttons == 0:
		return errors.New("input needs buttons")
	case utf8.RuneCountInString(in.Value) > connectors.MaxBotInput:
		return fmt.Errorf("input value longer than %d characters", connectors.MaxBotInput)
	case len(in.Label) > maxBotTitle || len(in.Placeholder) > maxBotTitle:
		return fmt.Errorf("input label and placeholder: at most %d bytes", maxBotTitle)
	}
	return nil
}

// botStatus maps a backend error: an unknown platform or one without a bot is
// the caller's fault, anything else the platform's.
func botStatus(err error) int {
	if errors.Is(err, connectors.ErrBotNotAllowed) {
		return http.StatusForbidden
	}
	if errors.Is(err, connectors.ErrBotRateLimited) {
		return http.StatusTooManyRequests
	}
	if errors.Is(err, connectors.ErrNoConnector) || errors.Is(err, connectors.ErrNoBot) {
		return http.StatusBadRequest
	}
	return http.StatusBadGateway
}

func decodeJSON(r *http.Request, v any) error {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	return nil
}
