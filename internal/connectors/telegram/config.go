package telegram

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Env var names: the same ones switchboardd derives from its -telegram-* flags.
// Secrets are NEVER hardcoded or committed; they come from a private environment
// file or a private secret file. See .env.example.
const (
	EnvAppID    = "SWITCHBOARD_TELEGRAM_APP_ID"    // from https://my.telegram.org (API development tools)
	EnvAppHash  = "SWITCHBOARD_TELEGRAM_APP_HASH"  // from https://my.telegram.org
	EnvPhone    = "SWITCHBOARD_TELEGRAM_PHONE"     // optional; userbot login phone (E.164)
	EnvSession  = "SWITCHBOARD_TELEGRAM_SESSION"   // where the MTProto session string is persisted
	EnvBotToken = "SWITCHBOARD_TELEGRAM_BOT_TOKEN" // bot token for rich inline-keyboard sends
)

// Config holds everything the Telegram connector needs. App credentials and the
// bot token are required only at live-auth/runtime, not to construct/build.
type Config struct {
	AppID    int    // userbot app_id
	AppHash  string // userbot app_hash
	Phone    string // optional login phone; may be supplied interactively instead
	BotToken string // outbound rich-UI bot identity (optional)

	// SessionPath is the file where the portable MTProto session string is
	// stored so the userbot survives restarts without re-auth.
	SessionPath string

	// QualifyIDs makes this a further account's instance: ids that Telegram
	// counts per account carry the account (ids.go). The legacy instance
	// leaves it false and keeps bare ids.
	QualifyIDs bool
}

// ConfigFromEnv loads Config from environment variables. It does not fail when
// app credentials are missing (they arrive at auth time) — only when an AppID is
// present but unparseable. SessionPath defaults to ./telegram.session.
func ConfigFromEnv() (Config, error) {
	c := Config{
		AppHash:     strings.TrimSpace(os.Getenv(EnvAppHash)),
		Phone:       strings.TrimSpace(os.Getenv(EnvPhone)),
		BotToken:    strings.TrimSpace(os.Getenv(EnvBotToken)),
		SessionPath: strings.TrimSpace(os.Getenv(EnvSession)),
	}
	if raw := strings.TrimSpace(os.Getenv(EnvAppID)); raw != "" {
		id, err := strconv.Atoi(raw)
		if err != nil {
			return Config{}, fmt.Errorf("telegram: invalid %s=%q: %w", EnvAppID, raw, err)
		}
		c.AppID = id
	}
	if c.SessionPath == "" {
		c.SessionPath = "telegram.session"
	}
	return c, nil
}

// HasCredentials reports whether app_id/app_hash are present — i.e. whether the
// connector can attempt to connect/auth. Without them it can still be built and
// its mapping unit-tested.
func (c Config) HasCredentials() bool {
	return c.AppID != 0 && c.AppHash != ""
}
