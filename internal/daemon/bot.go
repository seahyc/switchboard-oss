package daemon

import (
	"fmt"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// A connector's own bot (the Lark app's bot) is reached through its bot
// account's endpoints (/accounts/<account>/…: sendas.go, accountbot.go). The
// /bot/* endpoints, the bot credential and the bot_inbox table they read were
// retired in phase 4; the table is kept, renamed bot_inbox_archive, only so a
// reader's old cursor still moves over (botview.go).

func (d *Daemon) botOf(platform string) (connectors.BotMessenger, error) {
	c, ok := d.connectors[platform]
	if !ok {
		return nil, fmt.Errorf("%w %q", connectors.ErrNoConnector, platform)
	}
	bm, ok := c.(connectors.BotMessenger)
	if !ok {
		return nil, fmt.Errorf("%w: %q", connectors.ErrNoBot, platform)
	}
	return bm, nil
}

func botKind(req connectors.BotSendRequest) string {
	if req.Card {
		return event.KindCard
	}
	return event.KindText
}

// botDMWindow is how recently an allowed person must have written to the bot
// in a direct chat for it to write there. A group chat has its own, shorter
// window (Config.BotGroupWindow).
const botDMWindow = 14 * 24 * time.Hour

// botAllowMap groups "<platform>:<user id>" entries by platform. Nil in, nil
// out (unrestricted); malformed entries are dropped (the flag parser rejects them).
func botAllowMap(entries []string) map[string][]string {
	if entries == nil {
		return nil
	}
	m := map[string][]string{}
	for _, e := range entries {
		platform, id, ok := strings.Cut(strings.TrimSpace(e), ":")
		if ok && platform != "" && id != "" {
			m[platform] = append(m[platform], id)
		}
	}
	return m
}

// botSenders is the inbox filter for platform: nil when bots are unrestricted,
// otherwise the allowed senders (possibly none).
func (d *Daemon) botSenders(platform string) []string {
	if d.botAllow == nil {
		return nil
	}
	if s := d.botAllow[platform]; s != nil {
		return s
	}
	return []string{}
}
