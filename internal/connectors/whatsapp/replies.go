package whatsapp

import (
	"encoding/json"
	"fmt"

	"github.com/seahyc/switchboard-oss/internal/event"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// replyContext builds a native quote from store evidence, never an ID-only
// approximation. Missing or inconsistent evidence must abort before network I/O.
func (c *Connector) replyContext(chatID, replyTo string, target *event.Message) (*waE2E.ContextInfo, error) {
	if replyTo == "" {
		return nil, nil
	}
	_, chatID = splitQualified(chatID)
	if target != nil {
		t := *target
		_, t.ChatID = splitQualified(t.ChatID)
		target = &t
	}
	id := stripPlatformPrefix(replyTo)
	if id == "" || target == nil || target.Platform != event.PlatformWhatsApp || stripPlatformPrefix(target.ID) != id || stripPlatformPrefix(target.ChatID) != stripPlatformPrefix(chatID) || target.Deleted {
		return nil, fmt.Errorf("whatsapp: reply target %q missing or invalid for chat %q", replyTo, chatID)
	}
	switch target.Kind {
	case event.KindReaction, event.KindEdit, event.KindDelete, event.KindSystem:
		return nil, fmt.Errorf("whatsapp: reply target is not an original message")
	}
	sender := stripPlatformPrefix(target.Sender.PlatformUserID)
	var quoted *waE2E.Message
	var raw events.Message
	if len(target.Raw) > 0 && json.Unmarshal(target.Raw, &raw) == nil {
		if (raw.Info.ID != "" && raw.Info.ID != id) || (!raw.Info.Chat.IsEmpty() && raw.Info.Chat.String() != stripPlatformPrefix(chatID)) {
			return nil, fmt.Errorf("whatsapp: reply target raw message key mismatch")
		}
		if !raw.Info.Sender.IsEmpty() {
			sender = raw.Info.Sender.ToNonAD().String()
		}
		quoted = raw.Message
		if quoted == nil {
			quoted = raw.RawMessage
		}
	}
	if sender == "" && target.Sender.IsSelf && c.client != nil && c.client.Store != nil {
		// Locally recorded outbound events have IsSelf but no sender/raw payload.
		// Use the authenticated identity in the destination's address namespace.
		chat, err := parseChatID(chatID)
		if err != nil {
			return nil, err
		}
		if chat.Server == types.HiddenUserServer {
			sender = userIDForJID(c.client.Store.LID)
		} else if c.client.Store.ID != nil {
			sender = userIDForJID(*c.client.Store.ID)
		}
	}
	participant, err := types.ParseJID(sender)
	if err != nil || participant.User == "" || (participant.Server != types.DefaultUserServer && participant.Server != types.HiddenUserServer) {
		return nil, fmt.Errorf("whatsapp: reply target has no valid original sender")
	}
	if quoted == nil || proto.Size(quoted) == 0 {
		if target.Text == "" {
			return nil, fmt.Errorf("whatsapp: reply target has no quotable content")
		}
		quoted = &waE2E.Message{Conversation: proto.String(target.Text)}
	}
	return &waE2E.ContextInfo{StanzaID: proto.String(id), Participant: proto.String(participant.ToNonAD().String()), QuotedMessage: proto.Clone(quoted).(*waE2E.Message)}, nil
}
