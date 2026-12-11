package gdrive

import (
	"strings"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// AccountIDs implements connectors.AccountHealth: "gdrive:<address>" for each
// account this instance reads.
func (c *Connector) AccountIDs() []string {
	out := []string{}
	for _, a := range c.Accounts() {
		out = append(out, event.PlatformGDrive+":"+a)
	}
	return out
}

// OwnsChat implements connectors.ChatOwner: a file's comments belong to the
// instance whose account is named in the chat id.
func (c *Connector) OwnsChat(chatID string) bool {
	account, _, ok := parseChatID(chatID)
	if !ok {
		return false
	}
	for _, a := range c.Accounts() {
		if strings.EqualFold(a, account) {
			return true
		}
	}
	return false
}

var (
	_ connectors.AccountHealth = (*Connector)(nil)
	_ connectors.ChatOwner     = (*Connector)(nil)
)
