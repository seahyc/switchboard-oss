package lark

import (
	"testing"
	"time"
)

func TestBotThreadRecheckTiers(t *testing.T) {
	for _, tc := range []struct {
		since time.Duration
		want  time.Duration
	}{{time.Minute, 5 * time.Minute}, {23 * time.Hour, 5 * time.Minute}, {25 * time.Hour, time.Hour},
		{6 * 24 * time.Hour, time.Hour}, {8 * 24 * time.Hour, 24 * time.Hour}, {29 * 24 * time.Hour, 24 * time.Hour}} {
		if got := botThreadRecheck(tc.since); got != tc.want {
			t.Errorf("since %v: recheck %v, want %v", tc.since, got, tc.want)
		}
	}
}

func TestBotThreadBookAnswers(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	var b botThreadBook
	if _, found, fresh := b.answer("omt_1", now); found || fresh {
		t.Fatal("an unknown thread is read")
	}
	b.put("omt_1", botThreadEntry{botMsg: "lark:om_bot", lastBot: now.Add(-2 * time.Hour), checked: now.Add(-time.Minute)})
	if msg, found, fresh := b.answer("omt_1", now); msg != "lark:om_bot" || !found || !fresh {
		t.Fatalf("a thread read a minute ago, last post 2h ago: %v %v %v", msg, found, fresh)
	}
	if _, found, fresh := b.answer("omt_1", now.Add(10*time.Minute)); !found || fresh {
		t.Fatal("after 5 minutes a thread posted in within a day is read again, and still counts meanwhile")
	}
	b.put("omt_2", botThreadEntry{botMsg: "lark:om_old", lastBot: now.Add(-31 * 24 * time.Hour), checked: now.Add(-time.Hour)})
	if _, found, _ := b.answer("omt_2", now); found {
		t.Fatal("a thread the app last posted in 31 days ago is no longer the bot's")
	}
	b.put("omt_3", botThreadEntry{checked: now.Add(-time.Minute)})
	if _, found, fresh := b.answer("omt_3", now); found || !fresh {
		t.Fatal("a thread without a post by the app is remembered as such for 10 minutes")
	}
	if _, found, fresh := b.answer("omt_3", now.Add(11*time.Minute)); found || fresh {
		t.Fatal("then it is read again")
	}
}

func TestBotThreadLookupsAreCapped(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	var b botThreadBook
	for i := 0; i < botThreadLookupsPerMin; i++ {
		if !b.allow(now) {
			t.Fatalf("read %d refused", i)
		}
	}
	if b.allow(now.Add(30 * time.Second)) {
		t.Fatal("a read past the cap in the same minute")
	}
	if !b.allow(now.Add(61 * time.Second)) {
		t.Fatal("the next minute starts again")
	}
}

func TestNoteBotPostMakesTheThreadTheBots(t *testing.T) {
	c := &Connector{now: func() time.Time { return time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC) }}
	c.noteBotPost("omt_9", "lark:om_x")
	if msg, found, fresh := c.botThreadSeen.answer("omt_9", c.now()); msg != "lark:om_x" || !found || !fresh {
		t.Fatalf("%v %v %v", msg, found, fresh)
	}
	c.noteBotPost("", "lark:om_y")
}
