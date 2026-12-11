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
	"github.com/seahyc/switchboard-oss/internal/daemon"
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
			cfg := gmail.Config{Accounts: []string{a.Address()}, StatePath: a.StatePath(stateDir), Logger: log}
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
		}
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
	}
}
