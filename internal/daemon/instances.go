package daemon

import (
	"sort"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
)

// ownerOf returns the instance of platform that owns chatID when the platform
// has more than one instance and one of them claims the chat; nil otherwise.
func (d *Daemon) ownerOf(platform, chatID string) connectors.Connector {
	var found connectors.Connector
	n := 0
	for _, c := range d.instances {
		if c.Name() != platform {
			continue
		}
		n++
		if co, ok := c.(connectors.ChatOwner); ok && found == nil && co.OwnsChat(chatID) {
			found = c
		}
	}
	if n < 2 {
		return nil
	}
	return found
}

// Instances lists every connector instance: its name, platform and accounts.
func (d *Daemon) Instances() []api.InstanceInfo {
	out := make([]api.InstanceInfo, 0, len(d.instances))
	for name, c := range d.instances {
		info := api.InstanceInfo{Name: name, Platform: c.Name(), Primary: d.connectors[c.Name()] == c}
		if ah, ok := c.(connectors.AccountHealth); ok {
			info.Accounts = ah.AccountIDs()
		}
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// SetNotOwnerAccounts names accounts that are not the user's (from the accounts
// file: a bot's own mailbox or Drive). Call before Run.
func (d *Daemon) SetNotOwnerAccounts(ids []string) {
	m := map[string]bool{}
	for _, id := range ids {
		m[id] = true
	}
	d.notOwner = m
}

// isNotOwner reports an account that is not the user's: one named in the
// accounts file, or a connector's own bot.
func (d *Daemon) isNotOwner(accountID string) bool {
	if d.notOwner[accountID] {
		return true
	}
	for _, c := range d.instances {
		if b, ok := c.(connectors.BotAccounts); ok {
			for _, id := range b.BotAccountIDs() {
				if id == accountID {
					return true
				}
			}
		}
	}
	return false
}
