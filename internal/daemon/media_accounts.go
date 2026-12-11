package daemon

import (
	"context"
	"io"
	"slices"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// mediaDownloaderFor picks who fetches an attachment: the instance of an
// account that saw its event, with that account's credential. A platform's
// accounts do not share credentials (a second Lark app, a second Telegram
// account), and a file one account received may be out of another's reach (a
// direct message to a Lark bot is not visible to the app's user). The event's
// own account comes first, then its other sightings. false leaves it to the
// platform's primary instance, as before.
func (d *Daemon) mediaDownloaderFor(ctx context.Context, row store.MediaRow) (connectors.MediaDownloader, bool) {
	accounts := d.eventAccounts(ctx, row.EventID)
	for _, acc := range accounts {
		for _, c := range d.instances {
			if c.Name() != row.Platform || !instanceReadsAs(c, acc) {
				continue
			}
			if ad, ok := c.(connectors.AccountMediaDownloader); ok {
				return accountDownloader{ad, acc}, true
			}
			if md, ok := c.(connectors.MediaDownloader); ok {
				return md, true
			}
		}
	}
	return nil, false
}

// eventAccounts lists the accounts an event was seen through: its own first.
func (d *Daemon) eventAccounts(ctx context.Context, eventID string) []string {
	var out []string
	if m, ok, err := d.store.MessageByID(ctx, eventID); err == nil && ok && m.AccountID != "" {
		out = append(out, m.AccountID)
	}
	if s, err := d.store.Sightings(ctx, []string{eventID}); err == nil {
		for _, sg := range s[eventID] {
			if !slices.Contains(out, sg.AccountID) {
				out = append(out, sg.AccountID)
			}
		}
	}
	return out
}

// instanceReadsAs reports whether an instance reads as account.
func instanceReadsAs(c connectors.Connector, account string) bool {
	if ah, ok := c.(connectors.AccountHealth); ok && slices.Contains(ah.AccountIDs(), account) {
		return true
	}
	if b, ok := c.(connectors.BotAccounts); ok && slices.Contains(b.BotAccountIDs(), account) {
		return true
	}
	return false
}

// accountDownloader fetches as one account of a multi-account connector.
type accountDownloader struct {
	c       connectors.AccountMediaDownloader
	account string
}

func (a accountDownloader) DownloadMedia(ctx context.Context, ref string) (io.ReadCloser, int64, error) {
	return a.c.DownloadMediaAs(ctx, a.account, ref)
}
