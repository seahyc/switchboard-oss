package daemon

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
	"github.com/seahyc/switchboard-oss/internal/watch"
)

// promiseThreadBot lists a thread as Lark does, by thread id.
type promiseThreadBot struct {
	*viewBotConnector
	threads map[string][]event.Message
	reads   int
}

func (c *promiseThreadBot) FetchThread(_ context.Context, _, threadID string) ([]event.Message, error) {
	c.reads++
	return c.threads[threadID], nil
}

// A kept promise is settled even when the archive never got the reply that
// kept it (live events miss the bot's own replies in a thread), when that reply
// was posted before the promise was recorded, and when the bot edited it (it is
// then stored as an edit). A promise whose message was recalled is dropped.
func TestPromiseSettledFromThePlatformThread(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	fc := &promiseThreadBot{viewBotConnector: &viewBotConnector{fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}},
		threads: map[string][]event.Message{}}
	d.Register(fc)
	ctx := context.Background()
	f := &fakePromiseJudge{asked: map[string]int{}}
	d.promiseJudge = f.ask
	cfg := PromiseFind{Account: "lark:ou_bot", Subscriber: "chris", Zone: time.UTC}
	base := time.Now().UTC().Add(-2 * time.Hour)
	msg := func(id, thread, text string, at time.Duration) event.Message {
		m := event.Message{Platform: event.PlatformLark, AccountID: "lark:ou_yc", ChatID: "lark:oc_k", ChatType: event.ChatGroup,
			Sender: event.Sender{PlatformUserID: "ou_bot"}, TS: base.Add(at), Kind: event.KindText, Text: text, ThreadID: thread,
			Source: event.SourceLive, Raw: json.RawMessage(`{}`)}
		m.SetID(id)
		return m
	}
	ingest := func(m event.Message) {
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	add := func(message string, created time.Time) store.Promise {
		p, err := d.store.AddPromise(ctx, store.Promise{Account: cfg.Account, ChatID: "lark:oc_k", MessageID: message,
			Target: "chris", Session: "runtime:lark:ou_bot", What: "Kirim ringkasan later."}, base.Add(30*time.Minute), created)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}

	// Kept by an edited reply the archive has (stored as kind edit).
	ingest(msg("om_a", "omt_a", "Kirim ringkasan later.", 0))
	edited := msg("om_a2", "omt_a", "Done: here is the summary.", 10*time.Minute)
	at := edited.TS.Add(100 * time.Millisecond)
	edited.EditedTS = &at
	ingest(edited)
	editKept := add("lark:om_a", base)

	// Kept by a reply only Lark has, posted before the promise was recorded.
	ingest(msg("om_b", "omt_b", "Kirim ringkasan later.", 0))
	missing := msg("om_b2", "omt_b", "Done: here is the summary.", 10*time.Minute)
	fc.threads["omt_b"] = []event.Message{msg("om_b", "omt_b", "Kirim ringkasan later.", 0), missing}
	lateKept := add("lark:om_b", base.Add(11*time.Minute))

	// Its message was recalled: seen on the platform, for both promises in
	// that thread, or already known to the archive.
	ingest(msg("om_c", "omt_c", "Kirim ringkasan later.", 0))
	ingest(msg("om_c2", "omt_c", "Kirim ringkasan later too.", time.Minute))
	recalled, recalled2 := msg("om_c", "omt_c", "Kirim ringkasan later.", 0), msg("om_c2", "omt_c", "Kirim ringkasan later too.", time.Minute)
	recalled.Deleted, recalled2.Deleted = true, true
	fc.threads["omt_c"] = []event.Message{recalled, recalled2}
	gone, gone2 := add("lark:om_c", base), add("lark:om_c2", base)
	ingest(msg("om_f", "omt_f", "Kirim ringkasan later.", 0))
	known := msg("om_f", "omt_f", "", time.Minute)
	known.Deleted = true
	ingest(known)
	goneKnown := add("lark:om_f", base)

	// Still open: nothing in its thread keeps it.
	ingest(msg("om_d", "omt_d", "Kirim ringkasan later.", 0))
	fc.threads["omt_d"] = []event.Message{msg("om_d", "omt_d", "Kirim ringkasan later.", 0)}
	open := add("lark:om_d", base)

	if err := d.settlePromises(ctx, cfg, time.Now()); err != nil {
		t.Fatal(err)
	}
	state := func(p store.Promise) store.Promise { got, _, _ := d.store.PromiseByID(ctx, p.ID); return got }
	if got := state(editKept); got.State != store.PromiseDone || !strings.Contains(got.Reason, "lark:om_a2") {
		t.Errorf("an edited reply did not keep it: %+v", got)
	}
	if got := state(lateKept); got.State != store.PromiseDone || !strings.Contains(got.Reason, "lark:om_b2") {
		t.Errorf("a reply only on the platform did not keep it: %+v", got)
	}
	if _, found, _ := d.store.MessageByID(ctx, "lark:om_b2"); !found {
		t.Error("the missed reply was not stored")
	}
	for _, p := range []store.Promise{gone, gone2, goneKnown} {
		if got := state(p); got.State != store.PromiseDropped || !strings.Contains(got.Reason, "recalled") {
			t.Errorf("a recalled promise stayed: %+v", got)
		}
	}
	if got := state(open); got.State != store.PromiseOpen {
		t.Errorf("settled with nothing to keep it: %+v", got)
	}
	// The thread is read again only after a while.
	reads := fc.reads
	if err := d.settlePromises(ctx, cfg, time.Now()); err != nil {
		t.Fatal(err)
	}
	if fc.reads != reads {
		t.Errorf("thread read again at once: %d then %d", reads, fc.reads)
	}
}

// A promise in a post the bot edited (stored as an edit) is found.
func TestPromiseFoundInAnEditedPost(t *testing.T) {
	d, _ := accountBotDaemon(t)
	d.promiseFallback = "chris"
	ctx := context.Background()
	f := &fakePromiseJudge{asked: map[string]int{}}
	d.promiseJudge = f.ask
	at := time.Now().Add(-5 * time.Minute)
	edited := at.Add(100 * time.Millisecond)
	m := event.Message{Platform: event.PlatformLark, AccountID: "lark:ou_yc", ChatID: "lark:oc_k", ChatType: event.ChatGroup,
		Sender: event.Sender{PlatformUserID: "ou_bot"}, TS: at, EditedTS: &edited, Kind: event.KindText,
		Text: "We'll tidy the dashboard later.", Source: event.SourceBackfill, Raw: json.RawMessage(`{}`)}
	m.SetID("om_e")
	if _, err := d.pipe.Ingest(ctx, m); err != nil {
		t.Fatal(err)
	}
	cfg := PromiseFind{Account: "lark:ou_bot", Subscriber: "chris", Zone: time.UTC}
	if _, _, err := d.findPromises(ctx, cfg, 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	if open, _ := d.store.Promises(ctx, "", false); len(open) != 1 || open[0].MessageID != "lark:om_e" {
		t.Fatalf("not found in an edited post: %+v", open)
	}
	// An old reply reaching the archive now (a thread read from the platform) is not read for promises.
	old := m
	old.EditedTS, old.TS, old.Text = nil, time.Now().Add(-48*time.Hour), "We'll tidy the old dashboard later."
	old.SetID("om_old")
	if _, err := d.pipe.Ingest(ctx, old); err != nil {
		t.Fatal(err)
	}
	if _, _, err := d.findPromises(ctx, cfg, 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	if open, _ := d.store.Promises(ctx, "", false); len(open) != 1 {
		t.Fatalf("an old message became a promise: %+v", open)
	}
}

// "Post here by 12:45", read as within minutes: the stated time counts.
func TestDueFromPrefersAStatedClockTime(t *testing.T) {
	zone := time.FixedZone("SGT", 8*3600)
	sent := time.Date(2026, 12, 31, 10, 35, 20, 0, zone)
	got, ok := dueFrom(choices("day", "minutes", "within", "30", "time", "clock", "hour", "12", "minute", "45"), sent)
	if !ok || got.Format("2006-01-02 15:04") != "2026-12-31 12:45" {
		t.Fatalf("due %v %s, want 2026-12-31 12:45", ok, got.Format("2006-01-02 15:04"))
	}
	for name, c := range map[string]struct {
		a    map[string]watch.Answer
		want string
	}{
		"no clock time":              {choices("day", "minutes", "within", "30", "time", "none"), "11:05"},
		"a clock time already past":  {choices("day", "minutes", "within", "20", "time", "clock", "hour", "9", "minute", "45"), "10:55"},
		"a clock time hours too far": {choices("day", "hours", "within", "120", "time", "clock", "hour", "1", "minute", "15"), "12:35"},
	} {
		if got, _ := dueFrom(c.a, sent); got.Format("15:04") != c.want {
			t.Errorf("%s: %s, want %s", name, got.Format("2006-01-02 15:04"), c.want)
		}
	}
}

// A thread that carries many releases: an all-clear for another merge request,
// or for other changes, does not keep a promise about one; a reply about the
// same thing does. The judge sees the whole message the promise was made in.
func TestPromiseKeptOnlyByTheSameSubject(t *testing.T) {
	d, _ := accountBotDaemon(t)
	ctx := context.Background()
	f := &fakePromiseJudge{asked: map[string]int{}}
	d.promiseJudge = f.ask
	cfg := PromiseFind{Account: "lark:ou_bot", Subscriber: "chris", Zone: time.UTC}
	now := time.Now().UTC()
	send := func(id, text string, at time.Duration) {
		m := event.Message{Platform: event.PlatformLark, AccountID: "lark:ou_yc", ChatID: "lark:oc_rel", ChatType: event.ChatGroup,
			Sender: event.Sender{PlatformUserID: "ou_bot"}, TS: now.Add(-time.Hour + at), Kind: event.KindText, Text: text,
			ThreadID: "omt_rel", Source: event.SourceLive, Raw: json.RawMessage(`{}`)}
		m.SetID(id)
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	add := func(message, what string) store.Promise {
		p, err := d.store.AddPromise(ctx, store.Promise{Account: cfg.Account, ChatID: "lark:oc_rel", MessageID: message,
			Target: "t3", Session: "t3:lead", What: what}, now.Add(time.Hour), now.Add(-time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	send("om_push", "Coming up in the push service: https://git.example/push/-/merge_requests/306. Merging it deploys "+
		"between batches. I'll post here once the 15:30 batch is checked.", 0)
	push := add("lark:om_push", "I'll post here once the 15:30 batch is checked.")
	send("om_db", "The second burst waited for the database, busy with reports. We'll post here if anything changes on the API side.", time.Second)
	db := add("lark:om_db", "Post in the release thread if the API side changes for the database waits.")
	send("om_alert", "So the batch wasn't affected. I'll change the feed alert to fire only when lag overlaps the read window.", 2*time.Second)
	alert := add("lark:om_alert", "I'll change the feed alert to fire only when lag overlaps the read window.")

	send("om_other_mr", "All clear for https://git.example/crm/-/merge_requests/1205. Live since 15:14, watched to 15:45, no errors.", time.Minute)
	send("om_other", "All clear for other changes: the API is live with !8362 and !8365, no restarts, errors at the usual level.", 2*time.Minute)
	send("om_kept", "The alert change is live: you now get a card only when the feed is late while a batch is being built.", 3*time.Minute)
	if err := d.settlePromises(ctx, cfg, now); err != nil {
		t.Fatal(err)
	}
	state := func(p store.Promise) store.Promise { got, _, _ := d.store.PromiseByID(ctx, p.ID); return got }
	if got := state(push); got.State != store.PromiseOpen {
		t.Errorf("kept by an all-clear for another merge request: %+v", got)
	}
	if got := state(db); got.State != store.PromiseOpen {
		t.Errorf("kept by an all-clear for other changes: %+v", got)
	}
	if got := state(alert); got.State != store.PromiseDone || !strings.Contains(got.Reason, "lark:om_kept") {
		t.Errorf("the same subject did not keep it: %+v", got)
	}
	for k := range f.asked {
		if strings.HasPrefix(k, "settled: ") && strings.Contains(k, "merge_requests/1205") && strings.Contains(k, "merge_requests/306") {
			t.Errorf("asked although the merge requests differ: %s", k)
		}
		if strings.HasPrefix(k, "settled: ") && strings.Contains(k, "PROMISED: I'll change the feed alert") && !strings.Contains(k, "PROMISE MESSAGE:\nSo the batch") {
			t.Errorf("the judge did not see the whole promise message: %s", k)
		}
	}
	if got := mergeRequests("see !306, https://git.example/a/-/merge_requests/12 and x!9"); strings.Join(got, ",") != "306,12" {
		t.Errorf("merge requests: %v", got)
	}
}
