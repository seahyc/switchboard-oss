package main

import (
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/accounts"
	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors/gdrive"
	"github.com/seahyc/switchboard-oss/internal/connectors/gmail"
	"github.com/seahyc/switchboard-oss/internal/connectors/lark"
	"github.com/seahyc/switchboard-oss/internal/connectors/larkmail"
	"github.com/seahyc/switchboard-oss/internal/connectors/telegram"
	"github.com/seahyc/switchboard-oss/internal/connectors/whatsapp"
	"github.com/seahyc/switchboard-oss/internal/daemon"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// legacyInstances is what the per-platform flags already configure, so the
// accounts file neither runs an account twice nor loses the flags' instance.
type legacyInstances struct {
	larkDir    string
	lark       *lark.Connector
	gmail      []string // addresses the -gmail instance polls
	gmailAll   bool     // -gmail without an allow-list: every keyring account
	gdrive     []string
	gdrivePoll time.Duration
	// Gmail history walk (-mail-history-days, -mail-history-pace).
	historyMax  time.Duration
	historyPace time.Duration
	// Telegram's app credentials serve every Telegram account; the flags'
	// session and WhatsApp database are the legacy instances' own.
	tgAppID   int
	tgAppHash string
	tgSession string
	waDB      string
	larkmail  string // the address the -larkmail instance reads, "" when off
}

func hasFold(list []string, s string) bool {
	for _, v := range list {
		if strings.EqualFold(strings.TrimSpace(v), s) {
			return true
		}
	}
	return false
}

func cleanDir(dir string) string {
	if dir == "" {
		return ""
	}
	if abs, err := filepath.Abs(dir); err == nil {
		return abs
	}
	return filepath.Clean(dir)
}

// registerAccounts starts a connector instance for each account in the
// accounts file. An instance that cannot start is logged and skipped, like a
// flag-configured connector; the rest still run.
func registerAccounts(ctx context.Context, d *daemon.Daemon, accs []accounts.Account, legacy legacyInstances, log *slog.Logger) {
	stateDir := api.DefaultStateDir()
	larkApps := map[string]*lark.Connector{}
	if legacy.lark != nil {
		larkApps[cleanDir(legacy.larkDir)] = legacy.lark
	}
	var notOwner []string
	for _, a := range accs {
		if !a.IsOwner() && a.Platform != "lark" {
			notOwner = append(notOwner, a.ID)
		}
	}
	d.SetNotOwnerAccounts(notOwner)

	for _, a := range accs {
		switch {
		case a.Platform == "lark" && a.Kind == accounts.KindUser:
			if _, ok := larkApps[a.ConfigDir]; ok {
				log.Info("account is the -lark-config instance", "instance", a.ID)
				continue
			}
			lk, err := lark.New(a.ConfigDir)
			if err != nil {
				log.Error("lark instance init failed — skipping", "instance", a.ID, "err", err)
				continue
			}
			larkApps[a.ConfigDir] = lk
			d.RegisterAs(a.ID, lk)
			log.Info("registered connector instance", "instance", a.ID, "platform", "lark")

		case a.Platform == "gmail":
			if legacy.gmailAll || hasFold(legacy.gmail, a.Address()) {
				log.Warn("account is already polled by the -gmail instance — skipping", "instance", a.ID)
				continue
			}
			cfg := gmail.Config{Accounts: []string{a.Address()}, StatePath: a.StatePath(stateDir), Logger: log,
				HistoryMax: legacy.historyMax, HistoryPace: legacy.historyPace}
			if a.Keyring {
				cfg.KeyringPath = a.KeyringPath
			} else {
				cfg.CredentialsFile = a.CredentialsFile
			}
			gm, err := gmail.New(ctx, cfg)
			if err != nil {
				log.Error("gmail instance init failed — skipping", "instance", a.ID, "err", err)
				continue
			}
			if len(gm.AccountIDs()) == 0 {
				log.Error("gmail instance has no usable mailbox (credentials or scope) — skipping", "instance", a.ID)
				continue
			}
			d.RegisterAs(a.ID, gm)
			log.Info("registered connector instance", "instance", a.ID, "platform", "gmail", "owner", a.IsOwner())

		case a.Platform == "gdrive":
			if hasFold(legacy.gdrive, a.Address()) {
				log.Warn("account is already read by the -gdrive instance — skipping", "instance", a.ID)
				continue
			}
			gd, err := gdrive.New(ctx, gdrive.Config{
				CredentialsFile: a.CredentialsFile,
				Accounts:        []string{a.Address()},
				StatePath:       a.StatePath(stateDir),
				Files:           a.Files,
				PollInterval:    legacy.gdrivePoll,
				Logger:          log,
			})
			if err != nil {
				log.Error("gdrive instance init failed — skipping", "instance", a.ID, "err", err)
				continue
			}
			if len(gd.Accounts()) == 0 {
				log.Error("gdrive instance has no usable account — skipping", "instance", a.ID)
				continue
			}
			d.RegisterAs(a.ID, gd)
			log.Info("registered connector instance", "instance", a.ID, "platform", "gdrive", "owner", a.IsOwner())

		case a.Platform == "telegram":
			session := a.StatePath(stateDir)
			if legacy.tgSession != "" && cleanDir(session) == cleanDir(legacy.tgSession) {
				log.Warn("account is the -telegram-session instance — skipping", "instance", a.ID)
				continue
			}
			if legacy.tgAppID == 0 || legacy.tgAppHash == "" {
				log.Error("telegram instance needs -telegram-app-id and the app hash — skipping", "instance", a.ID)
				continue
			}
			// Ids Telegram counts per account carry this account (telegram/ids.go).
			d.RegisterAs(a.ID, telegram.New(telegram.Config{
				AppID: legacy.tgAppID, AppHash: legacy.tgAppHash, SessionPath: session, QualifyIDs: true,
			}))
			log.Info("registered connector instance", "instance", a.ID, "platform", "telegram")

		case a.Platform == "whatsapp":
			db := a.StatePath(stateDir)
			if legacy.waDB != "" && cleanDir(db) == cleanDir(legacy.waDB) {
				log.Warn("account is the -whatsapp-db instance — skipping", "instance", a.ID)
				continue
			}
			wa, err := whatsapp.New(ctx, db, waLog.Stdout(a.ID, "INFO", true))
			if err != nil {
				log.Error("whatsapp instance init failed — skipping", "instance", a.ID, "err", err)
				continue
			}
			wa.SetQualifiedIDs() // whatsapp/ids.go
			d.RegisterAs(a.ID, wa)
			log.Info("registered connector instance", "instance", a.ID, "platform", "whatsapp")
		}
	}
	// A Lark Mail mailbox reads with its Lark app's user token: the app's
	// instance above, or one started for the token alone.
	for _, a := range accs {
		if a.Platform != "larkmail" {
			continue
		}
		if strings.EqualFold(legacy.larkmail, a.Address()) {
			log.Warn("account is already read by the -larkmail instance — skipping", "instance", a.ID)
			continue
		}
		lk, ok := larkApps[a.ConfigDir]
		if !ok {
			var err error
			if lk, err = lark.New(a.ConfigDir); err != nil {
				log.Error("larkmail instance: lark app init failed — skipping", "instance", a.ID, "err", err)
				continue
			}
			larkApps[a.ConfigDir] = lk
		}
		lm, err := larkmail.New(larkmail.Config{
			Token:     lk.UserAccessToken,
			Account:   a.Address(),
			Folders:   a.Folders,
			StatePath: a.StatePath(stateDir),
			Logger:    log,
		})
		if err != nil {
			log.Error("larkmail instance init failed — skipping", "instance", a.ID, "err", err)
			continue
		}
		d.RegisterAs(a.ID, lm)
		log.Info("registered connector instance", "instance", a.ID, "platform", "larkmail", "owner", a.IsOwner())
	}
	// A Lark app's bot reads through its app's instance.
	for _, a := range accs {
		if a.Platform != "lark" || a.Kind != accounts.KindBot {
			continue
		}
		lk, ok := larkApps[a.ConfigDir]
		if !ok {
			log.Error("lark bot account names an app with no running instance — skipping", "instance", a.ID)
			continue
		}
		lk.EnableBotAccount()
		log.Info("lark app reads as its bot too", "instance", a.ID)
		p, err := sendPolicy(a, true)
		if err != nil {
			log.Error("lark bot account: sending as it is off", "instance", a.ID, "err", err)
			p = daemon.SendAsPolicy{Allow: []string{}}
		}
		d.SetBotSendPolicy(lk, p)
	}
	// An account that is not the user's (a bot's own mailbox) may be sent as
	// within its allow_file.
	for _, a := range accs {
		if a.Kind == accounts.KindBot || a.IsOwner() {
			continue
		}
		p, err := sendPolicy(a, false)
		if err != nil {
			log.Error("account: sending as it is off", "instance", a.ID, "err", err)
			continue
		}
		d.SetAccountSendPolicy(a.ID, p)
	}
}

// sendPolicy is how an account may be sent as (daemon/sendas.go): a bot's
// allow_file names the people it serves, any other account's the chats it
// may write in.
func sendPolicy(a accounts.Account, bot bool) (daemon.SendAsPolicy, error) {
	perMin, perDay := a.Rates()
	p := daemon.SendAsPolicy{PerMinute: perMin, PerDay: perDay}
	if a.AllowFile == "" {
		return p, nil
	}
	if !bot {
		chats, err := api.LoadOutboundRecipients(a.AllowFile)
		p.Allow = chats
		return p, err
	}
	people, err := api.LoadBotAllow(a.AllowFile)
	if err != nil {
		return p, err
	}
	p.Allow = []string{}
	for _, e := range people {
		if platform, id, _ := strings.Cut(e, ":"); platform == a.Platform {
			p.Allow = append(p.Allow, id)
		}
	}
	return p, nil
}
