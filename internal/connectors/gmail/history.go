package gmail

import (
	"context"
	"strconv"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

const (
	defaultHistoryRecent = 30 * 24 * time.Hour
	defaultHistoryMax    = 2 * 365 * 24 * time.Hour
	defaultHistoryPace   = 2 * time.Second
	historyWindow        = 30 * 24 * time.Hour
)

// historyRestBetween is the rest between past-mail windows (a var for tests).
var historyRestBetween = time.Minute

// walkHistory reads an account's past mail in the background, as backfill
// (never a wake: watchers see backfill and age). The newest HistoryRecent
// first, newest first; then older windows of 30 days, one message every
// HistoryPace, until the mailbox has nothing older or HistoryMax is reached.
// Where it got to is kept in the state file, so a restart goes on from there.
func (c *Connector) walkHistory(ctx context.Context, acc *account, out chan<- event.Message) {
	recent, maxAge, pace := c.cfg.HistoryRecent, c.cfg.HistoryMax, c.cfg.HistoryPace
	if recent <= 0 {
		recent = defaultHistoryRecent
	}
	if maxAge == 0 {
		maxAge = defaultHistoryMax
	}
	if pace <= 0 {
		pace = defaultHistoryPace
	}
	st := c.state.past(acc.addr)
	if st.Done {
		return
	}
	limit := c.now().Add(-maxAge).Unix()
	if st.Before == 0 {
		from := c.now().Add(-recent).Unix()
		n, err := c.readWindow(ctx, acc, from, 0, pace, out)
		if err != nil {
			if ctx.Err() == nil {
				c.log.Warn("gmail: recent mail backfill failed; next start retries", "account", acc.addr, "err", err)
			}
			return
		}
		st.Before = from
		_ = c.state.setPast(acc.addr, st)
		c.log.Info("gmail: recent mail read", "account", acc.addr, "messages", n, "days", int(recent.Hours()/24))
	}
	for ctx.Err() == nil {
		if st.Before <= limit {
			st.Done = true
			_ = c.state.setPast(acc.addr, st)
			c.log.Info("gmail: past mail read to the limit", "account", acc.addr)
			return
		}
		from := max(st.Before-int64(historyWindow.Seconds()), limit)
		n, err := c.readWindow(ctx, acc, from, st.Before, pace, out)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.log.Warn("gmail: past mail window failed; will retry", "account", acc.addr, "err", err)
			if !sleep(ctx, 10*historyRestBetween) {
				return
			}
			continue
		}
		st.Before = from
		if n == 0 {
			// Nothing in this window: is there anything older at all?
			if older, err := c.anyBefore(ctx, acc, from); err == nil && !older {
				st.Done = true
			}
		}
		_ = c.state.setPast(acc.addr, st)
		if st.Done {
			c.log.Info("gmail: past mail read to the start of the mailbox", "account", acc.addr)
			return
		}
		if !sleep(ctx, historyRestBetween) {
			return
		}
	}
}

// readWindow emits as backfill every message received in [after, before)
// (before 0: up to now), newest first, one every pace.
func (c *Connector) readWindow(ctx context.Context, acc *account, after, before int64, pace time.Duration, out chan<- event.Message) (int, error) {
	q := "after:" + strconv.FormatInt(after, 10)
	if before > 0 {
		q += " before:" + strconv.FormatInt(before, 10)
	}
	n, page := 0, ""
	for {
		call := acc.svc.Users.Messages.List("me").Q(q).MaxResults(100).IncludeSpamTrash(false).Context(ctx)
		if page != "" {
			call = call.PageToken(page)
		}
		resp, err := call.Do()
		if err != nil {
			return n, err
		}
		for _, ref := range resp.Messages {
			if !sleep(ctx, pace) {
				return n, ctx.Err()
			}
			if m, ok := c.fetchAndMap(ctx, acc, ref.Id, event.SourceBackfill); ok {
				c.emit(ctx, out, m)
				n++
			}
		}
		if resp.NextPageToken == "" {
			return n, nil
		}
		page = resp.NextPageToken
	}
}

func (c *Connector) anyBefore(ctx context.Context, acc *account, before int64) (bool, error) {
	resp, err := acc.svc.Users.Messages.List("me").Q("before:" + strconv.FormatInt(before, 10)).MaxResults(1).Context(ctx).Do()
	if err != nil {
		return false, err
	}
	return len(resp.Messages) > 0, nil
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
