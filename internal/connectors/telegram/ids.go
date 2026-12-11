package telegram

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/gotd/td/tg"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// Ids under several accounts (docs/ACCOUNTS.md).
//
// Telegram numbers messages per account everywhere except in channels and
// supergroups: in a direct chat or a basic group, message 7 of one account is a
// different message from message 7 of another. A direct chat's id
// (user:<peer>) is also the conversation as one account sees it. So a further
// account's instance (Config.QualifyIDs) qualifies those ids with its own user
// id:
//
//	direct chat     telegram:<self>/user:<peer>
//	its message     telegram:<self>/user:<peer>:<n>
//	basic group     telegram:chat:<id>               (the group is the same for every member)
//	its message     telegram:<self>/chat:<id>:<n>    (the number is not)
//	channel, supergroup and their messages stay global: telegram:channel:<id>[:<n>]
//
// The legacy instance (the -telegram-* flags) keeps the bare ids, so nothing
// already stored changes. Two accounts never produce the same id for different
// messages, and a message in a shared channel or supergroup has one id: one
// event, a sighting per account.

// peerIsPerAccount reports whether a peer's message numbers count per account.
func peerIsPerAccount(p tg.PeerClass) bool {
	switch p.(type) {
	case *tg.PeerUser, *tg.PeerChat:
		return true
	}
	return false
}

// qualifiedChatID is the chat id under qualifier qual ("" for the legacy instance).
func qualifiedChatID(p tg.PeerClass, qual string) string {
	if _, dm := p.(*tg.PeerUser); dm && qual != "" {
		return event.PlatformTelegram + ":" + qual + "/" + peerKey(p)
	}
	return canonicalChatID(p)
}

// qualifiedMsgID is the platform part of a message id under qualifier qual.
func qualifiedMsgID(p tg.PeerClass, msgID int, qual string) string {
	if qual != "" && peerIsPerAccount(p) {
		return qual + "/" + platformMsgID(p, msgID)
	}
	return platformMsgID(p, msgID)
}

// splitQualified splits a canonical chat or message id into its qualifier (""
// when it has none) and the id without it ("telegram:user:1", …).
func splitQualified(id string) (qual, local string) {
	rest, ok := strings.CutPrefix(id, event.PlatformTelegram+":")
	if !ok {
		return "", id
	}
	q, tail, ok := strings.Cut(rest, "/")
	if !ok || q == "" || strings.Contains(q, ":") {
		return "", id
	}
	if _, err := strconv.ParseInt(q, 10, 64); err != nil {
		return "", id
	}
	return q, event.PlatformTelegram + ":" + tail
}

// qualifier is this instance's qualifier: its user id for a further account's
// instance once it is logged in, "" for the legacy instance.
func (c *Connector) qualifier() string {
	if !c.cfg.QualifyIDs {
		return ""
	}
	if id := c.selfID(); id != 0 {
		return strconv.FormatInt(id, 10)
	}
	return ""
}

// localChat turns a chat id given to this instance into the bare id its peer
// cache and the API use. A qualified id must carry this account's qualifier; a
// further account's instance refuses a bare direct chat id, which names the
// legacy account's conversation.
func (c *Connector) localChat(chatID string) (string, error) {
	qual, local := splitQualified(chatID)
	own := c.qualifier()
	switch {
	case qual != "" && qual != own:
		return "", fmt.Errorf("%w: %s belongs to another Telegram account", connectors.ErrNoConnector, chatID)
	case qual == "" && c.cfg.QualifyIDs && strings.HasPrefix(local, event.PlatformTelegram+":user:"):
		return "", fmt.Errorf("%w: %s is another Telegram account's direct chat", connectors.ErrNoConnector, chatID)
	}
	return local, nil
}

// qualifyChat qualifies a bare chat id the way mapping does.
func (c *Connector) qualifyChat(local string) string {
	if q := c.qualifier(); q != "" && strings.HasPrefix(local, event.PlatformTelegram+":user:") {
		return event.PlatformTelegram + ":" + q + "/" + strings.TrimPrefix(local, event.PlatformTelegram+":")
	}
	return local
}

// qualifyMsg qualifies a bare message id ("telegram:<kind>:<id>:<n>").
func (c *Connector) qualifyMsg(local string) string {
	q := c.qualifier()
	if q == "" {
		return local
	}
	rest := strings.TrimPrefix(local, event.PlatformTelegram+":")
	if strings.HasPrefix(rest, "user:") || strings.HasPrefix(rest, "chat:") {
		return event.PlatformTelegram + ":" + q + "/" + rest
	}
	return local
}

// AccountIDs implements connectors.AccountHealth.
func (c *Connector) AccountIDs() []string {
	if id := c.selfID(); id != 0 {
		return []string{event.PlatformTelegram + ":" + strconv.FormatInt(id, 10)}
	}
	return nil
}

// OwnsChat implements connectors.ChatOwner: a chat qualified with this
// account's id. A bare id belongs to the platform's primary (legacy) instance.
func (c *Connector) OwnsChat(chatID string) bool {
	qual, _ := splitQualified(chatID)
	return qual != "" && qual == c.qualifier()
}

var (
	_ connectors.AccountHealth = (*Connector)(nil)
	_ connectors.ChatOwner     = (*Connector)(nil)
)
