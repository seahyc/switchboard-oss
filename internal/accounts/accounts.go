// Package accounts reads the -accounts-file: the connected accounts beyond the
// ones the per-platform flags configure. Every account is an equal: each runs
// as its own connector instance, with its own credentials, cursor (state file),
// health (/connectors/<id>/health) and backfill, and a platform may have
// several.
//
//	{"accounts": [
//	  {"id": "gmail:bot@example.com",  "platform": "gmail",  "kind": "user", "owner": false,
//	   "credentials_file": "/private/bot-google.json"},
//	  {"id": "gmail:me@work.example",  "platform": "gmail",  "kind": "user", "keyring": true},
//	  {"id": "gdrive:bot@example.com", "platform": "gdrive", "kind": "user", "owner": false,
//	   "credentials_file": "/private/bot-google.json", "files": ["<file id>"]},
//	  {"id": "lark:me",  "platform": "lark", "kind": "user", "config_dir": "/private/lark-app"},
//	  {"id": "lark:bot", "platform": "lark", "kind": "bot",  "config_dir": "/private/lark-app"},
//	  {"id": "telegram:work", "platform": "telegram", "state_file": "/private/telegram-work.session"},
//	  {"id": "whatsapp:work", "platform": "whatsapp", "state_file": "/private/whatsapp-work.db"},
//	  {"id": "larkmail:me@work.example", "platform": "larkmail", "config_dir": "/private/lark-app"}
//	]}
//
// For Gmail and Drive the id is the account id, "<platform>:<address>". A Lark
// app is one instance that reads as its user and, when a "kind": "bot" entry
// names the same config_dir, as its bot; their account ids (lark:<open_id>) are
// learnt at connect and shown by GET /connectors. A Lark Mail mailbox
// (larkmail:<address>) reads with the user token of the Lark app in its
// config_dir, read-only, and keeps its cursor in its state file. owner is false for an account
// that is not the user's own (a bot's mailbox): it never counts as the user.
//
// Telegram and WhatsApp count some ids per account, so a further account there
// qualifies those ids with its own (the connectors' ids.go); the flags' account
// keeps bare ids. Its state_file is its session: a Telegram session file or a
// WhatsApp session database.
package accounts

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/seahyc/switchboard-oss/internal/privatefs"
)

// Kinds of account.
const (
	KindUser = "user"
	KindBot  = "bot"
)

// Account is one connected account.
type Account struct {
	ID       string `json:"id"`
	Platform string `json:"platform"`
	Kind     string `json:"kind"`
	// Owner is false for an account that is not the user's own. Default true
	// for kind user, always false for kind bot.
	Owner *bool `json:"owner,omitempty"`

	CredentialsFile string   `json:"credentials_file,omitempty"` // gmail, gdrive
	Keyring         bool     `json:"keyring,omitempty"`          // gmail: the keyrings.alt store instead of a file
	KeyringPath     string   `json:"keyring_path,omitempty"`     // gmail: default the connector's
	StateFile       string   `json:"state_file,omitempty"`       // gmail, gdrive: cursor file (default <state dir>/<platform>-<address>.json); telegram, whatsapp: the session
	Files           []string `json:"files,omitempty"`            // gdrive: file ids always watched
	ConfigDir       string   `json:"config_dir,omitempty"`       // lark, larkmail: the app's config dir
	Folders         []string `json:"folders,omitempty"`          // larkmail: default INBOX and SENT

	// Sending as the account (POST /accounts/<account>/send…, for a subscriber
	// whose send_as lists it): only a bot (kind bot) or an account that is not
	// the user's (owner false). AllowFile is who it may write to: for a bot,
	// the people it serves (<platform>:<user id> per line, as -bot-allow-file,
	// which applies when this is empty); for any other account, the chat ids it
	// may write in (required). RatePerMinute and RatePerDay cap its sends
	// (defaults 30 and 1000; 0 = no cap).
	AllowFile     string `json:"allow_file,omitempty"`
	RatePerMinute *int   `json:"rate_per_min,omitempty"`
	RatePerDay    *int   `json:"rate_per_day,omitempty"`
}

// Default caps on sending as an account.
const (
	DefaultRatePerMinute = 30
	DefaultRatePerDay    = 1000
)

// Rates are the account's send caps per minute and per day.
func (a Account) Rates() (perMinute, perDay int) {
	perMinute, perDay = DefaultRatePerMinute, DefaultRatePerDay
	if a.RatePerMinute != nil {
		perMinute = *a.RatePerMinute
	}
	if a.RatePerDay != nil {
		perDay = *a.RatePerDay
	}
	return perMinute, perDay
}

// IsOwner reports whether the account is the user's own.
func (a Account) IsOwner() bool {
	if a.Kind == KindBot {
		return false
	}
	return a.Owner == nil || *a.Owner
}

// Address is the part of a Gmail, Drive or Lark Mail id after the platform.
func (a Account) Address() string {
	_, addr, _ := strings.Cut(a.ID, ":")
	return addr
}

// File is the -accounts-file format.
type File struct {
	Accounts []Account `json:"accounts"`
}

// Load reads and checks a private accounts file.
func Load(path string) ([]Account, error) {
	b, err := privatefs.ReadSecret(path)
	if err != nil {
		return nil, fmt.Errorf("accounts %s: %w", path, err)
	}
	return Parse(b)
}

// Parse parses and checks an accounts file's content.
func Parse(b []byte) ([]Account, error) {
	var f File
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("accounts: %w", err)
	}
	seen := map[string]bool{}
	larkUsers := map[string]bool{}
	for i := range f.Accounts {
		a := &f.Accounts[i]
		a.ID = strings.TrimSpace(a.ID)
		if a.Kind == "" {
			a.Kind = KindUser
		}
		where := fmt.Sprintf("accounts[%d] %s", i, a.ID)
		if a.ID == "" || strings.ContainsAny(a.ID, " /\\?#") {
			return nil, fmt.Errorf("accounts[%d]: id is required and has no spaces, slashes, ? or #", i)
		}
		if seen[a.ID] {
			return nil, fmt.Errorf("%s: duplicate id", where)
		}
		seen[a.ID] = true
		if a.Kind != KindUser && a.Kind != KindBot {
			return nil, fmt.Errorf("%s: kind is user or bot", where)
		}
		switch a.Platform {
		case "gmail", "gdrive":
			if !strings.HasPrefix(a.ID, a.Platform+":") || !strings.Contains(a.Address(), "@") {
				return nil, fmt.Errorf("%s: id must be %s:<address>", where, a.Platform)
			}
			a.ID = a.Platform + ":" + strings.ToLower(a.Address())
			if (a.CredentialsFile == "") == !(a.Keyring && a.Platform == "gmail") {
				return nil, fmt.Errorf("%s: give credentials_file (or, for gmail only, keyring), not both", where)
			}
			if a.ConfigDir != "" {
				return nil, fmt.Errorf("%s: config_dir is for lark", where)
			}
			if len(a.Folders) > 0 {
				return nil, fmt.Errorf("%s: folders is for larkmail", where)
			}
			if a.Platform == "gmail" && len(a.Files) > 0 {
				return nil, fmt.Errorf("%s: files is for gdrive", where)
			}
		case "larkmail":
			if !strings.HasPrefix(a.ID, "larkmail:") || !strings.Contains(a.Address(), "@") {
				return nil, fmt.Errorf("%s: id must be larkmail:<address>", where)
			}
			a.ID = "larkmail:" + strings.ToLower(a.Address())
			if a.ConfigDir == "" || !filepath.IsAbs(a.ConfigDir) {
				return nil, fmt.Errorf("%s: larkmail needs the absolute config_dir of the Lark app whose user token reads it", where)
			}
			a.ConfigDir = filepath.Clean(a.ConfigDir)
			if a.CredentialsFile != "" || a.Keyring || len(a.Files) > 0 || a.AllowFile != "" || a.RatePerMinute != nil || a.RatePerDay != nil {
				return nil, fmt.Errorf("%s: larkmail takes config_dir, state_file and folders (it is read-only)", where)
			}
		case "lark":
			if a.ConfigDir == "" || !filepath.IsAbs(a.ConfigDir) {
				return nil, fmt.Errorf("%s: lark needs an absolute config_dir", where)
			}
			a.ConfigDir = filepath.Clean(a.ConfigDir)
			if a.CredentialsFile != "" || a.Keyring || a.StateFile != "" || len(a.Files) > 0 || len(a.Folders) > 0 {
				return nil, fmt.Errorf("%s: lark takes only config_dir", where)
			}
			if a.Kind == KindUser {
				if larkUsers[a.ConfigDir] {
					return nil, fmt.Errorf("%s: a second user entry for the same Lark app", where)
				}
				larkUsers[a.ConfigDir] = true
			}
		case "telegram", "whatsapp":
			if !strings.HasPrefix(a.ID, a.Platform+":") || a.Address() == "" {
				return nil, fmt.Errorf("%s: id must be %s:<name>", where, a.Platform)
			}
			if a.StateFile != "" && !filepath.IsAbs(a.StateFile) {
				return nil, fmt.Errorf("%s: state_file must be absolute", where)
			}
			if a.CredentialsFile != "" || a.Keyring || a.ConfigDir != "" || len(a.Files) > 0 || len(a.Folders) > 0 {
				return nil, fmt.Errorf("%s: %s takes only state_file (its session)", where, a.Platform)
			}
		default:
			return nil, fmt.Errorf("%s: platform %q is not supported in the accounts file", where, a.Platform)
		}
		if a.AllowFile != "" && !filepath.IsAbs(a.AllowFile) {
			return nil, fmt.Errorf("%s: allow_file must be absolute", where)
		}
		if (a.RatePerMinute != nil && *a.RatePerMinute < 0) || (a.RatePerDay != nil && *a.RatePerDay < 0) {
			return nil, fmt.Errorf("%s: rate caps must not be negative", where)
		}
		if a.IsOwner() && (a.AllowFile != "" || a.RatePerMinute != nil || a.RatePerDay != nil) {
			return nil, fmt.Errorf("%s: allow_file and rates are for an account a bot sends as (kind bot, or owner false)", where)
		}
		if a.Platform != "lark" && a.Kind == KindBot {
			return nil, fmt.Errorf("%s: kind bot is a Lark app's bot; a bot's own mailbox is kind user with owner false", where)
		}
	}
	return f.Accounts, nil
}

// StatePath is the account's cursor (Telegram, WhatsApp: session) file:
// StateFile, or one per account in dir.
func (a Account) StatePath(dir string) string {
	if a.StateFile != "" {
		return a.StateFile
	}
	if a.Platform == "telegram" || a.Platform == "whatsapp" {
		ext := ".session"
		if a.Platform == "whatsapp" {
			ext = ".db"
		}
		return filepath.Join(dir, a.Platform+"-"+safeName(a.Address())+ext)
	}
	return filepath.Join(dir, a.Platform+"-"+safeName(a.Address())+".json")
}

func safeName(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '.' || r == '-' || r == '_' || r == '@' {
			return r
		}
		return '_'
	}, strings.ToLower(s))
}
