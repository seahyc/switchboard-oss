package lark

import (
	"context"
	"strconv"
	"sync"
	"time"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// The bot's threads: a thread the bot's app has posted in stays part of its
// conversation, however long it runs and whoever the replies are to. Switchboard
// never gets an event for the app's own messages, and the lark CLI posts as the
// app without telling Switchboard, so whether a thread holds a message of the
// app's is read from Lark when a person's message arrives in it, then remembered.
// Nothing is polled: people's messages arrive as events, and a lookup happens only
// when one does, and no more often than the tiers below allow.

const (
	// botThreadLife is how long after its latest post by the app a thread counts
	// as the bot's.
	botThreadLife = 30 * 24 * time.Hour
	// botThreadMissRecheck is how soon a thread without a post by the app is
	// read again.
	botThreadMissRecheck = 10 * time.Minute
	// botThreadLookupsPerMin caps the thread reads: past it a thread is taken as
	// not the bot's until a later message tries again.
	botThreadLookupsPerMin = 20
	// botThreadBookMax bounds the remembered threads.
	botThreadBookMax = 4000
)

// botThreadRecheck is how often a thread the app posted in is read again, by
// how long ago its latest post was: every 5 minutes for a day, hourly for a
// week, then daily, until the thread ages out. A new post by the app extends it.
func botThreadRecheck(sinceLastPost time.Duration) time.Duration {
	switch {
	case sinceLastPost < 24*time.Hour:
		return 5 * time.Minute
	case sinceLastPost < 7*24*time.Hour:
		return time.Hour
	default:
		return 24 * time.Hour
	}
}

type botThreadEntry struct {
	botMsg  string    // an id of the app's latest known message in the thread; empty: none
	lastBot time.Time // when that message was sent
	checked time.Time // when the thread was last read
}

type botThreadBook struct {
	mu      sync.Mutex
	threads map[string]botThreadEntry
	window  time.Time
	used    int
}

// answer is the book's remembered answer for a thread: found, and whether it is
// still fresh enough to use without reading the thread again.
func (b *botThreadBook) answer(thread string, now time.Time) (msg string, found, fresh bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.threads[thread]
	if !ok {
		return "", false, false
	}
	if e.botMsg == "" || now.Sub(e.lastBot) > botThreadLife {
		return "", false, now.Sub(e.checked) < botThreadMissRecheck
	}
	return e.botMsg, true, now.Sub(e.checked) < botThreadRecheck(now.Sub(e.lastBot))
}

func (b *botThreadBook) answerEntry(thread string) (botThreadEntry, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.threads[thread]
	return e, ok
}

func (b *botThreadBook) put(thread string, e botThreadEntry) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.threads == nil || len(b.threads) >= botThreadBookMax {
		b.threads = map[string]botThreadEntry{}
	}
	b.threads[thread] = e
}

// allow is true while fewer than botThreadLookupsPerMin reads were made in the
// current minute; it counts the read.
func (b *botThreadBook) allow(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if now.Sub(b.window) >= time.Minute {
		b.window, b.used = now, 0
	}
	if b.used >= botThreadLookupsPerMin {
		return false
	}
	b.used++
	return true
}

// noteBotPost records a message the bot sent through Switchboard in a thread, so
// replies to it need no lookup.
func (c *Connector) noteBotPost(threadID, msgID string) {
	if threadID == "" || msgID == "" {
		return
	}
	now := c.now()
	c.botThreadSeen.put(threadID, botThreadEntry{botMsg: msgID, lastBot: now, checked: now})
}

// botPostedInThread reports whether the app has posted in the thread within
// botThreadLife, and one such message's id. A failed or capped read counts as no.
func (c *Connector) botPostedInThread(ctx context.Context, threadID string) (string, bool) {
	if threadID == "" || c.cfg.AppID == "" {
		return "", false
	}
	now := c.now()
	if msg, found, fresh := c.botThreadSeen.answer(threadID, now); fresh {
		return msg, found
	}
	prev, had := c.botThreadSeen.answerEntry(threadID)
	if !c.botThreadSeen.allow(now) {
		return prev.botMsg, had && prev.botMsg != "" && now.Sub(prev.lastBot) <= botThreadLife
	}
	ctx, cancel := context.WithTimeout(ctx, botNameTimeout)
	defer cancel()
	resp, err := c.client.Im.Message.List(ctx, larkim.NewListMessageReqBuilder().
		ContainerIdType("thread").ContainerId(threadID).SortType("ByCreateTimeDesc").PageSize(50).Build())
	if err != nil || resp == nil || !resp.Success() || resp.Data == nil {
		c.botThreadSeen.put(threadID, botThreadEntry{botMsg: prev.botMsg, lastBot: prev.lastBot, checked: now})
		return prev.botMsg, had && prev.botMsg != "" && now.Sub(prev.lastBot) <= botThreadLife
	}
	e := botThreadEntry{checked: now}
	for _, m := range resp.Data.Items {
		if m == nil || !messageFromApp(m, c.cfg.AppID) {
			continue
		}
		e.botMsg = canonMsgID(deref(m.MessageId))
		if ms, perr := strconv.ParseInt(deref(m.CreateTime), 10, 64); perr == nil {
			e.lastBot = time.UnixMilli(ms)
		} else {
			e.lastBot = now
		}
		break
	}
	c.botThreadSeen.put(threadID, e)
	if e.botMsg == "" || now.Sub(e.lastBot) > botThreadLife {
		return "", false
	}
	return e.botMsg, true
}
