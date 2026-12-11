package api

import (
	"bufio"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/privatefs"
)

// OutboundGuard narrows outbound actions after -allow-outbound has turned them
// on: an optional list of recipients that may be written to, and a cap on how
// many outbound actions the daemon performs per minute and per day.
//
// Both exist to bound the damage of a confused or runaway agent. Bulk or rapid
// messaging from a personal WhatsApp or Telegram account is also what gets such
// accounts restricted, so the rate cap is on by default.
type OutboundGuard struct {
	// allowAll is true when no allow list was configured.
	allowAll  bool
	exact     map[string]bool // full recipient ids
	platforms map[string]bool // "<platform>:*" entries

	perMinute, perDay int
	now               func() time.Time

	mu     sync.Mutex
	minute []time.Time // timestamps of actions in the last minute
	day    []time.Time // timestamps of actions in the last 24 hours
}

// OutboundConfig configures an OutboundGuard.
type OutboundConfig struct {
	// Recipients lists who may be written to. Each entry is a chat id exactly
	// as the API reports it ("whatsapp:<jid>"), "<platform>:<identifier>" for
	// start_chat, or "<platform>:*" for every recipient on one platform. An
	// empty list allows every recipient.
	Recipients []string
	// PerMinute and PerDay cap outbound actions across all recipients. Zero
	// disables that cap.
	PerMinute, PerDay int
}

// Default outbound caps. They sit well above what one person types and well
// below what a looping agent produces.
const (
	DefaultOutboundPerMinute = 20
	DefaultOutboundPerDay    = 500
)

func NewOutboundGuard(cfg OutboundConfig) (*OutboundGuard, error) {
	if cfg.PerMinute < 0 || cfg.PerDay < 0 {
		return nil, fmt.Errorf("outbound rate caps must not be negative")
	}
	g := &OutboundGuard{
		allowAll:  len(cfg.Recipients) == 0,
		exact:     map[string]bool{},
		platforms: map[string]bool{},
		perMinute: cfg.PerMinute, perDay: cfg.PerDay,
		now: time.Now,
	}
	for _, entry := range cfg.Recipients {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		platform, rest, ok := strings.Cut(entry, ":")
		if !ok || platform == "" || rest == "" {
			return nil, fmt.Errorf("outbound allow list entry %q: want a chat id such as whatsapp:<id>, or <platform>:*", entry)
		}
		if rest == "*" {
			g.platforms[platform] = true
			continue
		}
		g.exact[entry] = true
	}
	return g, nil
}

// LoadOutboundRecipients reads an allow list file: one recipient per line,
// blank lines and lines starting with # ignored. The file must be private
// (owner-only), like every other file that shapes what the daemon may do.
func LoadOutboundRecipients(path string) ([]string, error) {
	data, err := privatefs.ReadSecret(path)
	if err != nil {
		return nil, err
	}
	var out []string
	scanner := bufio.NewScanner(strings.NewReader(string(data)))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		out = append(out, line)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("outbound allow list %s has no entries; remove the option to allow every recipient", path)
	}
	return out, scanner.Err()
}

// Restricted reports whether an allow list is in force.
func (g *OutboundGuard) Restricted() bool { return g != nil && !g.allowAll }

// Allowed reports whether recipient may be written to. An empty recipient is
// never allowed once a list is in force: the guard cannot vouch for it.
func (g *OutboundGuard) Allowed(recipient string) bool {
	if g == nil || g.allowAll {
		return true
	}
	if recipient == "" {
		return false
	}
	if g.exact[recipient] {
		return true
	}
	platform, _, _ := strings.Cut(recipient, ":")
	return g.platforms[platform]
}

// Take records one outbound action. When a cap is reached it records nothing
// and returns how long until the next action would be accepted.
func (g *OutboundGuard) Take() (wait time.Duration, ok bool) {
	if g == nil {
		return 0, true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	g.minute = dropBefore(g.minute, now.Add(-time.Minute))
	g.day = dropBefore(g.day, now.Add(-24*time.Hour))
	if g.perMinute > 0 && len(g.minute) >= g.perMinute {
		return g.minute[0].Add(time.Minute).Sub(now), false
	}
	if g.perDay > 0 && len(g.day) >= g.perDay {
		return g.day[0].Add(24 * time.Hour).Sub(now), false
	}
	g.minute = append(g.minute, now)
	g.day = append(g.day, now)
	return 0, true
}

func dropBefore(times []time.Time, cutoff time.Time) []time.Time {
	i := 0
	for i < len(times) && !times[i].After(cutoff) {
		i++
	}
	return times[i:]
}

// LoadBotAllow reads the bot allow list file: one person per line as
// "<platform>:<user id>" ("lark:ou_…"), blank lines and # comments ignored.
// The file must be private. A wildcard is refused: the list names people.
func LoadBotAllow(path string) ([]string, error) {
	entries, err := LoadOutboundRecipients(path)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		platform, id, ok := strings.Cut(e, ":")
		if !ok || platform == "" || id == "" || strings.ContainsAny(id, "*: \t") {
			return nil, fmt.Errorf("bot allow list %s: entry %q: want <platform>:<user id>, such as lark:ou_…", path, e)
		}
	}
	return entries, nil
}
