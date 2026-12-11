package gmail

import (
	"strings"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// AccountIDs implements connectors.AccountHealth: "gmail:<address>" for each
// mailbox this instance polls.
func (c *Connector) AccountIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.order))
	for _, a := range c.order {
		out = append(out, event.PlatformGmail+":"+a)
	}
	return out
}

// OwnsChat implements connectors.ChatOwner: a thread belongs to the instance
// whose mailbox is named in its chat id.
func (c *Connector) OwnsChat(chatID string) bool {
	account, _ := parseChatID(chatID)
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.accounts[strings.ToLower(account)]
	return ok
}

var (
	_ connectors.AccountHealth = (*Connector)(nil)
	_ connectors.ChatOwner     = (*Connector)(nil)
)
