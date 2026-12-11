package lark

import (
	"context"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// A Lark app connector reads as two accounts: the user it is logged in as
// (lark:<user open_id>, everything the user token polls) and the app's bot
// (lark:<bot open_id>, everything the app's websocket delivers: messages people
// send to the bot, group messages that mention it, card taps). The bot account
// is on when the accounts file lists it (EnableBotAccount); otherwise websocket
// events are filed under the user, as before.
//
// A message both accounts see (a group the user and the bot are in) is stored
// once, with a sighting per account. Sender.IsSelf stays relative to the user:
// it marks what the user wrote, whichever account saw it first. The bot's own
// messages are never delivered to it, so the bot account never sees itself send.

// EnableBotAccount files websocket events under the bot's own account.
func (c *Connector) EnableBotAccount() {
	c.mu.Lock()
	c.botAccount = true
	c.mu.Unlock()
}

// sightAsBot moves a websocket event to the bot's account when that account is
// on and the bot's identity is known. If the identity lookup fails the event
// stays the user's: never lost, only attributed to the other account.
func (c *Connector) sightAsBot(ctx context.Context, m *event.Message) {
	c.mu.Lock()
	on := c.botAccount
	c.mu.Unlock()
	if !on {
		return
	}
	id, err := c.BotIdentity(ctx)
	if err != nil || id.ID == "" {
		return
	}
	m.AccountID = event.PlatformLark + ":" + id.ID
}

// AccountIDs implements connectors.AccountHealth: the user and, when on and
// known, the bot.
func (c *Connector) AccountIDs() []string {
	var out []string
	if self := c.tokens.selfOpenID(); self != "" {
		out = append(out, event.PlatformLark+":"+self)
	}
	c.mu.Lock()
	on, bot := c.botAccount, c.bot.ID
	c.mu.Unlock()
	if on && bot != "" {
		out = append(out, event.PlatformLark+":"+bot)
	}
	return out
}

var _ connectors.AccountHealth = (*Connector)(nil)

// BotAccountIDs implements connectors.BotAccounts.
func (c *Connector) BotAccountIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.bot.ID == "" {
		return nil
	}
	return []string{event.PlatformLark + ":" + c.bot.ID}
}

var _ connectors.BotAccounts = (*Connector)(nil)
