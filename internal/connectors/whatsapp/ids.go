package whatsapp

import (
	"fmt"
	"strings"

	"go.mau.fi/whatsmeow/types"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// Ids under several accounts (docs/ACCOUNTS.md).
//
// A WhatsApp message id is chosen at random by the sending device, so it is the
// same message whichever account sees it, and a group's jid is the group for
// every member. A direct chat's jid, though, is the other person: the
// conversation as one account sees it. So a further account's instance
// (SetQualifiedIDs) qualifies the chats that are not groups or channels with its
// own number:
//
//	direct chat    whatsapp:<self>/<peer jid>
//	group          whatsapp:<group jid>          (one chat for every member)
//	message        whatsapp:<message id>         (one event, a sighting per account)
//
// The legacy instance (the -whatsapp-db flag) keeps bare ids, so nothing
// already stored changes.

// chatIsPerAccount reports whether a chat jid names the conversation as one
// account sees it (a person, a broadcast list) rather than a shared chat.
func chatIsPerAccount(jid types.JID) bool {
	return jid.Server != types.GroupServer && jid.Server != types.NewsletterServer
}

// qualifiedChatID is the chat id under qualifier qual ("" for the legacy instance).
func qualifiedChatID(jid types.JID, qual string) string {
	if qual != "" && chatIsPerAccount(jid) {
		return event.PlatformWhatsApp + ":" + qual + "/" + jid.String()
	}
	return chatIDForJID(jid)
}

// splitQualified splits a chat id into its qualifier ("" when it has none) and
// the bare id ("whatsapp:<jid>").
func splitQualified(chatID string) (qual, local string) {
	rest, ok := strings.CutPrefix(chatID, event.PlatformWhatsApp+":")
	if !ok {
		return "", chatID
	}
	q, tail, ok := strings.Cut(rest, "/")
	if !ok || q == "" || strings.ContainsAny(q, "@:") {
		return "", chatID
	}
	return q, event.PlatformWhatsApp + ":" + tail
}

// SetQualifiedIDs makes this a further account's instance: its per-account
// chat ids carry its number. Call before Connect.
func (c *Connector) SetQualifiedIDs() {
	c.mu.Lock()
	c.qualify = true
	c.mu.Unlock()
}

// qualifier is this instance's number for a further account once paired, ""
// for the legacy instance.
func (c *Connector) qualifier() string {
	c.mu.Lock()
	on := c.qualify
	c.mu.Unlock()
	if !on || c.client == nil || c.client.Store == nil || c.client.Store.ID == nil {
		return ""
	}
	return c.client.Store.ID.User
}

// chatJID turns a chat id given to this instance into its jid. A qualified id
// must carry this account's number; a further account's instance refuses a bare
// direct chat id, which is the legacy account's conversation.
func (c *Connector) chatJID(chatID string) (types.JID, error) {
	qual, local := splitQualified(chatID)
	own := c.qualifier()
	if qual != "" && qual != own {
		return types.JID{}, fmt.Errorf("%w: %s belongs to another WhatsApp account", connectors.ErrNoConnector, chatID)
	}
	jid, err := parseChatID(local)
	if err != nil {
		return jid, err
	}
	c.mu.Lock()
	further := c.qualify
	c.mu.Unlock()
	if qual == "" && further && chatIsPerAccount(jid) {
		return types.JID{}, fmt.Errorf("%w: %s is another WhatsApp account's direct chat", connectors.ErrNoConnector, chatID)
	}
	return jid, nil
}

// AccountIDs implements connectors.AccountHealth.
func (c *Connector) AccountIDs() []string {
	if c.client == nil || c.client.Store == nil || c.client.Store.ID == nil {
		return nil
	}
	return []string{c.accountID()}
}

// OwnsChat implements connectors.ChatOwner: a chat qualified with this
// account's number. A bare id belongs to the platform's primary instance.
func (c *Connector) OwnsChat(chatID string) bool {
	qual, _ := splitQualified(chatID)
	return qual != "" && qual == c.qualifier()
}

var (
	_ connectors.AccountHealth = (*Connector)(nil)
	_ connectors.ChatOwner     = (*Connector)(nil)
)
