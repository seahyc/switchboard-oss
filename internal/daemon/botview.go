package daemon

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// GET /bot/inbox as a view of the bot account's feed.
//
// The bot's account (lark:<bot open_id>, on when the accounts file lists the
// app's bot) sights everything the app's websocket delivers. The inbox is that
// feed filtered to what addresses the bot, decided from the archive by the
// connector (connectors.BotInboxView), then by the allow list as before. The
// bot_inbox table is still written, but only to move old readers over.
//
// Cursors. A view item's seq is its feed seq plus botViewBase, so a cursor a
// reader kept from the old table (always far below it) is recognised: it is
// moved to the feed seq of the first old inbox entry it had not read, or to
// the bot account's head when it had read them all. Neither the response shape
// nor after= semantics change: after=-1 learns last_seq, after=<seq> reads on.
const botViewBase = int64(1) << 40

// botViewScan bounds the sightings one read examines.
const botViewScan = 2000

// legacyWait is how long an old inbox entry may wait for its feed sighting
// (they are written a moment apart) before a reader skips it.
const legacyWait = 2 * time.Minute

// botViewAccount is the bot account whose feed backs platform's inbox, when
// the connector can serve the view and its bot account is on.
func (d *Daemon) botViewAccount(platform string) (connectors.BotInboxView, string, string, bool) {
	c, ok := d.connectors[platform]
	if !ok {
		return nil, "", "", false
	}
	view, ok := c.(connectors.BotInboxView)
	if !ok {
		return nil, "", "", false
	}
	ba, ok1 := c.(connectors.BotAccounts)
	ah, ok2 := c.(connectors.AccountHealth)
	if !ok1 || !ok2 {
		return nil, "", "", false
	}
	for _, id := range ba.BotAccountIDs() {
		if slices.Contains(ah.AccountIDs(), id) {
			_, botID, _ := cutPlatform(id)
			return view, id, botID, true
		}
	}
	return nil, "", "", false
}

func cutPlatform(id string) (string, string, bool) {
	for i := 0; i < len(id); i++ {
		if id[i] == ':' {
			return id[:i], id[i+1:], true
		}
	}
	return "", id, false
}

// botInboxView serves GET /bot/inbox from the bot account's feed.
func (d *Daemon) botInboxView(ctx context.Context, platform string, view connectors.BotInboxView, account, botID string, after int64, limit int, from store.BotFrom) (api.BotInboxResult, error) {
	head, err := d.store.AccountFeedHead(ctx, account)
	if err != nil {
		return api.BotInboxResult{}, err
	}
	res := api.BotInboxResult{Items: []store.BotInboxEntry{}, LastSeq: botViewBase + head}
	if after < 0 || (from.Senders != nil && len(from.Senders) == 0 && !from.Requests) {
		return res, nil
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	start := after - botViewBase
	if after < botViewBase {
		var wait bool
		start, wait, err = d.legacyBotCursor(ctx, platform, account, after, head)
		if err != nil || wait {
			return res, err
		}
	}
	scanned := 0
	for scanned < botViewScan && len(res.Items) < limit {
		rows, err := d.store.BotFeedCandidates(ctx, account, botID, start, 200)
		if err != nil {
			return res, err
		}
		if len(rows) == 0 {
			break
		}
		for _, r := range rows {
			start = r.Seq
			scanned++
			item, ok := view.BotInboxItemFromArchive(ctx, r.Message)
			if !ok {
				continue
			}
			class, ok := botInboxClass(item, from)
			if !ok {
				continue
			}
			b, err := json.Marshal(item)
			if err != nil {
				return res, err
			}
			res.Items = append(res.Items, store.BotInboxEntry{Seq: botViewBase + r.Seq, Item: b, Class: class})
			if len(res.Items) == limit {
				break
			}
		}
	}
	if scanned >= botViewScan && len(res.Items) == 0 {
		d.log.Warn("bot inbox view: many sightings that do not address the bot after the cursor", "account", account, "after", after)
	}
	return res, nil
}

// botInboxClass applies the allow list to an addressed message, as
// store.BotInbox does for the old table: false hides it.
func botInboxClass(item connectors.BotInboxItem, from store.BotFrom) (string, bool) {
	if from.Senders == nil {
		return "", true
	}
	allowed := slices.Contains(from.Senders, item.SenderID)
	kindOK := item.ChatType == "dm" || (from.Groups && item.ChatType == "group")
	if allowed && kindOK {
		return "", true
	}
	if from.Requests && !allowed && (item.ChatType == "dm" || item.ChatType == "group") && item.Via != "thread" {
		return store.ClassNeedsApproval, true
	}
	return "", false
}

// legacyBotCursor moves a cursor kept from the old bot inbox table to the feed:
// just before the bot account's sighting of the first entry it had not read,
// or the account's head when it had read them all. wait is true while that
// entry's sighting is still being written.
func (d *Daemon) legacyBotCursor(ctx context.Context, platform, account string, after, head int64) (start int64, wait bool, err error) {
	refs, err := d.store.BotInboxAfter(ctx, platform, after, 50)
	if err != nil {
		return 0, false, err
	}
	for _, r := range refs {
		seq, ok, err := d.store.SightingSeq(ctx, r.EventID, account)
		if err != nil {
			return 0, false, err
		}
		if ok {
			return seq - 1, false, nil
		}
		if time.Since(r.ReceivedAt) < legacyWait {
			return 0, true, nil
		}
	}
	return head, false, nil
}
