package gdrive

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/oauth2"
	"google.golang.org/api/googleapi"

	"github.com/seahyc/switchboard-oss/internal/event"
)

const (
	sheetMIME = "application/vnd.google-apps.spreadsheet"
	docMIME   = "application/vnd.google-apps.document"
)

// fakeDrive is one account's Drive: files, comment threads, sharing lists and a
// changes log whose page tokens are positions in it.
type fakeDrive struct {
	mu          sync.Mutex
	me          string
	files       map[string]File
	comments    map[string][]Comment
	perms       map[string][]Permission
	log         []Change
	changesErr  error
	commentsErr map[string]error
	listed      map[string]int // comments.list calls per file
	sinces      map[string][]time.Time
	activity    map[string][]CommentActivity // file -> who added each post (Drive Activity)
	activityErr error
	lookups     int
}

func newFakeDrive(me string) *fakeDrive {
	return &fakeDrive{me: me, files: map[string]File{}, comments: map[string][]Comment{}, perms: map[string][]Permission{}, commentsErr: map[string]error{}, listed: map[string]int{}, sinces: map[string][]time.Time{}}
}

func (f *fakeDrive) Me(context.Context) (string, error) { return f.me, nil }

func (f *fakeDrive) StartPageToken(context.Context) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strconv.Itoa(len(f.log)), nil
}

func (f *fakeDrive) Changes(_ context.Context, token string) (ChangesPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.changesErr != nil {
		return ChangesPage{}, f.changesErr
	}
	i, err := strconv.Atoi(token)
	if err != nil || i > len(f.log) {
		return ChangesPage{}, &googleapi.Error{Code: 400}
	}
	return ChangesPage{Changes: append([]Change(nil), f.log[i:]...), NewStartToken: strconv.Itoa(len(f.log))}, nil
}

func (f *fakeDrive) RecentFiles(_ context.Context, since time.Time, limit int) ([]File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []File
	for _, file := range f.files {
		if file.Modified.After(since) && len(out) < limit {
			out = append(out, file)
		}
	}
	return out, nil
}

func (f *fakeDrive) Comments(_ context.Context, fileID string, since time.Time) ([]Comment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listed[fileID]++
	f.sinces[fileID] = append(f.sinces[fileID], since)
	if err := f.commentsErr[fileID]; err != nil {
		return nil, err
	}
	var out []Comment
	for _, c := range f.comments[fileID] {
		if since.IsZero() || !c.Modified.Before(since) {
			out = append(out, c)
		}
	}
	return out, nil
}

func (f *fakeDrive) CommentAuthors(_ context.Context, fileID string, _ time.Time) ([]CommentActivity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lookups++
	if f.activityErr != nil {
		return nil, f.activityErr
	}
	return append([]CommentActivity(nil), f.activity[fileID]...), nil
}

// wrote records in the Activity API that `person` added post `postID`.
func (f *fakeDrive) wrote(fileID, postID, person string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.activity == nil {
		f.activity = map[string][]CommentActivity{}
	}
	f.activity[fileID] = append(f.activity[fileID], CommentActivity{PostID: postID, Person: person})
}

func (f *fakeDrive) Permissions(_ context.Context, fileID string) ([]Permission, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.perms[fileID], nil
}

// change records an edit of a file in the changes log.
func (f *fakeDrive) change(file File, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	file.Modified = at
	f.files[file.ID] = file
	cp := file
	f.log = append(f.log, Change{FileID: file.ID, Time: at, File: &cp})
}

func (f *fakeDrive) setComments(fileID string, cs ...Comment) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.comments[fileID] = cs
}

// clock is a settable test clock.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) add(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
	return c.t
}

var t0 = time.Date(2026, 12, 11, 4, 0, 0, 0, time.UTC)

func writeCreds(t *testing.T, accounts ...string) string {
	t.Helper()
	var recs []map[string]any
	for _, a := range accounts {
		recs = append(recs, map[string]any{"email": a, "refresh_token": "r", "client_id": "id", "client_secret": "s", "scopes": []string{"https://www.googleapis.com/auth/drive"}})
	}
	b, _ := json.Marshal(recs)
	path := filepath.Join(t.TempDir(), "creds.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

type harness struct {
	c      *Connector
	clock  *clock
	drives map[string]*fakeDrive
	state  string
	creds  string
}

func newHarness(t *testing.T, cfg Config, drives ...*fakeDrive) *harness {
	t.Helper()
	h := &harness{clock: &clock{t: t0}, drives: map[string]*fakeDrive{}, state: filepath.Join(t.TempDir(), "state.json")}
	var names []string
	for _, d := range drives {
		h.drives[d.me] = d
		names = append(names, d.me)
	}
	h.creds = writeCreds(t, names...)
	h.c = h.open(t, cfg)
	return h
}

// open builds a connector over the harness's drives and state file (a restart).
func (h *harness) open(t *testing.T, cfg Config) *Connector {
	t.Helper()
	cfg.CredentialsFile = h.creds
	cfg.StatePath = h.state
	if cfg.VerifyWindow == 0 {
		// Tests about polling do not wait for authors: an unrecorded post goes out
		// unverified in the tick that finds it (the author tests set a window).
		cfg.VerifyWindow = -1
	}
	cfg.Now = h.clock.now
	for name := range h.drives {
		cfg.Accounts = append(cfg.Accounts, name)
	}
	cfg.NewAPI = func(_ context.Context, account string, _ oauth2.TokenSource) (API, error) {
		return h.drives[account], nil
	}
	c, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// tick runs one poll of an account and returns what it emitted.
func (h *harness) tick(t *testing.T, account string) []event.Message {
	t.Helper()
	out := make(chan event.Message, 100)
	if err := h.c.Tick(context.Background(), account, out); err != nil {
		t.Fatalf("tick: %v", err)
	}
	close(out)
	var got []event.Message
	for m := range out {
		got = append(got, m)
	}
	return got
}

func ids(msgs []event.Message) []string {
	var out []string
	for _, m := range msgs {
		out = append(out, m.ID)
	}
	return out
}

const (
	bot  = "bot@example.com"
	ana  = "ana@example.com"
	file = "fileA"
)

func comment(id, author string, created time.Time, text string, replies ...Reply) Comment {
	mod := created
	for _, r := range replies {
		if r.Modified.After(mod) {
			mod = r.Modified
		}
	}
	return Comment{ID: id, Author: Author{DisplayName: author}, Content: text, Created: created, Modified: mod, Replies: replies, Quoted: "42"}
}

func reply(id, author string, at time.Time, text string) Reply {
	return Reply{ID: id, Author: Author{DisplayName: author, Me: author == "Bot"}, Content: text, Created: at, Modified: at}
}

func TestFirstRunWatchesRecentFilesWithoutBacklog(t *testing.T) {
	d := newFakeDrive(bot)
	d.files[file] = File{ID: file, Name: "Plan", MimeType: sheetMIME, Modified: t0.Add(-time.Hour)}
	d.files["old"] = File{ID: "old", Name: "Old", MimeType: sheetMIME, Modified: t0.Add(-30 * 24 * time.Hour)}
	d.files["folder"] = File{ID: "folder", Name: "F", MimeType: "application/vnd.google-apps.folder", Modified: t0}
	d.setComments(file, comment("c1", "Ana", t0.Add(-2*time.Hour), "@bot@example.com old ask"))
	d.perms[file] = []Permission{{Type: "user", Email: ana, DisplayName: "Ana"}}
	h := newHarness(t, Config{}, d)

	if got := h.tick(t, bot); len(got) != 0 {
		t.Fatalf("first run emitted the backlog: %v", ids(got))
	}
	h.tick(t, bot) // the first listing of fileA remembers c1
	if _, ok := h.c.state.sf.Accounts[bot].Files["old"]; ok {
		t.Fatal("a file quiet for a month is watched")
	}
	if _, ok := h.c.state.sf.Accounts[bot].Files["folder"]; ok {
		t.Fatal("a folder is watched")
	}

	at := h.clock.add(10 * time.Second)
	d.setComments(file, comment("c1", "Ana", t0.Add(-2*time.Hour), "@bot@example.com old ask"), comment("c2", "Ana", at, "@bot@example.com please check B4"))
	d.wrote(file, "c2", "people/111")
	got := h.tick(t, bot)
	if len(got) != 1 {
		t.Fatalf("want the new comment only, got %v", ids(got))
	}
	m := got[0]
	if m.ID != "gdrive:bot@example.com:fileA:c2" || m.ChatID != "gdrive:bot@example.com:fileA" || m.AccountID != "gdrive:bot@example.com" {
		t.Fatalf("ids: %s %s %s", m.ID, m.ChatID, m.AccountID)
	}
	if m.Platform != event.PlatformGDrive || m.ThreadID != m.ID || m.ReplyTo != "" || m.Source != event.SourceLive {
		t.Fatalf("thread fields: %+v", m)
	}
	if m.Sender.Email != "" || m.Sender.PlatformUserID != "people/111" || m.Sender.DisplayName != "Ana" || m.Sender.IsSelf {
		t.Fatalf("sender: %+v", m.Sender)
	}
	if r := gotRaw(t, m); r.AuthorID != "people/111" || !r.AuthorVerified || r.AuthorEmailGuess != ana {
		t.Fatalf("raw author: %+v", r)
	}
	if len(m.Mentions) != 1 || m.Mentions[0] != bot {
		t.Fatalf("mentions: %v", m.Mentions)
	}
	var r raw
	if err := json.Unmarshal(m.Raw, &r); err != nil || r.FileName != "Plan" || r.Quoted != "42" || r.Link != "https://docs.google.com/spreadsheets/d/fileA/edit?disco=c2" {
		t.Fatalf("raw: %s %v", m.Raw, err)
	}
	if got := h.tick(t, bot); len(got) != 0 {
		t.Fatalf("a comment was emitted twice: %v", ids(got))
	}
}

func TestChangedFileYieldsOnlyCommentsFromAroundTheChange(t *testing.T) {
	d := newFakeDrive(bot)
	h := newHarness(t, Config{}, d)
	h.tick(t, bot) // stores the cursor

	at := h.clock.add(time.Minute)
	d.setComments("doc", comment("old", "Ana", at.Add(-48*time.Hour), "from last week"), comment("new", "Ana", at.Add(-time.Minute), "@bot@example.com have a look"))
	d.change(File{ID: "doc", Name: "Memo", MimeType: docMIME}, at) // shared with the bot just now
	got := withoutActivity(h.tick(t, bot))
	if len(got) != 1 || got[0].ID != "gdrive:bot@example.com:doc:new" {
		t.Fatalf("want only the comment made around the share, got %v", ids(got))
	}
	if !strings.HasPrefix(gotRaw(t, got[0]).Link, "https://docs.google.com/document/d/doc/edit") {
		t.Fatalf("doc link: %s", gotRaw(t, got[0]).Link)
	}
}

func gotRaw(t *testing.T, m event.Message) raw {
	t.Helper()
	var r raw
	if err := json.Unmarshal(m.Raw, &r); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRepliesEditsDeletesAndStatusChanges(t *testing.T) {
	d := newFakeDrive(bot)
	d.files[file] = File{ID: file, Name: "Plan", MimeType: sheetMIME, Modified: t0}
	h := newHarness(t, Config{}, d)
	h.tick(t, bot)
	h.tick(t, bot)

	a := h.clock.add(10 * time.Second)
	head := comment("c1", "Ana", a, "is this right?")
	d.setComments(file, head)
	if got := h.tick(t, bot); len(got) != 1 {
		t.Fatalf("new thread: %v", ids(got))
	}

	b := h.clock.add(10 * time.Second)
	head = comment("c1", "Ana", a, "is this right?", reply("r1", "Bot", b, "Yes: it is the sum of E:H."))
	d.setComments(file, head)
	got := h.tick(t, bot)
	if len(got) != 1 || got[0].ID != "gdrive:bot@example.com:fileA:c1:r1" || got[0].ReplyTo != "gdrive:bot@example.com:fileA:c1" || got[0].ThreadID != got[0].ReplyTo {
		t.Fatalf("reply: %+v", got)
	}
	if !got[0].Sender.IsSelf || got[0].Sender.Email != bot {
		t.Fatalf("own reply sender: %+v", got[0].Sender)
	}

	cTime := h.clock.add(10 * time.Second)
	edited := reply("r1", "Bot", b, "Yes: it is the sum of E:I.")
	edited.Modified = cTime
	head = comment("c1", "Ana", a, "is this right?", edited)
	d.setComments(file, head)
	got = h.tick(t, bot)
	if len(got) != 1 || got[0].EditedTS == nil || !got[0].EditedTS.Equal(cTime) || got[0].Text != "Yes: it is the sum of E:I." {
		t.Fatalf("edit: %+v", got)
	}
	if n := event.NormalizeMutation(got[0]); n.Kind != event.KindEdit || n.TargetID != "gdrive:bot@example.com:fileA:c1:r1" {
		t.Fatalf("edit is not an edit of the reply: %+v", n)
	}

	dTime := h.clock.add(10 * time.Second)
	resolve := Reply{ID: "r2", Author: Author{DisplayName: "Ana"}, Action: "resolve", Created: dTime, Modified: dTime}
	gone := edited
	gone.Deleted = true
	head = comment("c1", "Ana", a, "is this right?", gone, resolve)
	head.Resolved = true
	d.setComments(file, head)
	got = h.tick(t, bot)
	if len(got) != 2 {
		t.Fatalf("delete and resolve: %v", ids(got))
	}
	byID := map[string]event.Message{}
	for _, m := range got {
		byID[m.ID] = m
	}
	del := byID["gdrive:bot@example.com:fileA:c1:r1"]
	if !del.Deleted || event.NormalizeMutation(del).ID != "gdrive:bot@example.com:fileA:c1:r1:delete" {
		t.Fatalf("delete: %+v", del)
	}
	st := byID["gdrive:bot@example.com:fileA:c1:r2"]
	if st.Kind != event.KindSystem || st.Text != "resolved the thread" || gotRaw(t, st).Action != "resolve" {
		t.Fatalf("resolve: %+v", st)
	}
}

func TestRestartReplaysNothing(t *testing.T) {
	d := newFakeDrive(bot)
	d.files[file] = File{ID: file, Name: "Plan", MimeType: sheetMIME, Modified: t0}
	h := newHarness(t, Config{}, d)
	h.tick(t, bot)
	a := h.clock.add(10 * time.Second)
	d.setComments(file, comment("c1", "Ana", a, "first"))
	if got := h.tick(t, bot); len(got) != 1 {
		t.Fatalf("before restart: %v", ids(got))
	}

	h.clock.add(time.Minute)
	h.c = h.open(t, Config{}) // a restart reads the state file
	if got := h.tick(t, bot); len(got) != 0 {
		t.Fatalf("restart replayed: %v", ids(got))
	}
	b := h.clock.add(10 * time.Second)
	d.setComments(file, comment("c1", "Ana", a, "first", reply("r1", "Ana", b, "and another thing")))
	if got := h.tick(t, bot); len(got) != 1 || got[0].ID != "gdrive:bot@example.com:fileA:c1:r1" {
		t.Fatalf("after restart: %v", ids(got))
	}
}

func TestIncrementalListingReachesBackBeforeThePreviousPoll(t *testing.T) {
	d := newFakeDrive(bot)
	d.files[file] = File{ID: file, Name: "Plan", MimeType: sheetMIME, Modified: t0}
	h := newHarness(t, Config{}, d)
	h.tick(t, bot)
	h.tick(t, bot) // full listing
	prev := h.clock.now()
	h.clock.add(10 * time.Second)
	h.tick(t, bot)
	sinces := d.sinces[file]
	last := sinces[len(sinces)-1]
	if last.IsZero() || !last.Equal(prev.Add(-cursorOverlap)) {
		t.Fatalf("since = %v, want %v", last, prev.Add(-cursorOverlap))
	}
	h.clock.add(DefaultFullEvery)
	h.tick(t, bot)
	if s := d.sinces[file]; !s[len(s)-1].IsZero() {
		t.Fatal("no full listing after FullEvery")
	}
}

func TestRejectedCursorStartsAgainAndListsEverythingOnce(t *testing.T) {
	d := newFakeDrive(bot)
	d.files[file] = File{ID: file, Name: "Plan", MimeType: sheetMIME, Modified: t0}
	h := newHarness(t, Config{}, d)
	h.tick(t, bot)
	h.tick(t, bot)
	d.mu.Lock()
	d.changesErr = &googleapi.Error{Code: 410}
	d.mu.Unlock()
	h.clock.add(10 * time.Second)
	if got := h.tick(t, bot); len(got) != 0 {
		t.Fatalf("emitted %v", ids(got))
	}
	d.mu.Lock()
	d.changesErr = nil
	d.mu.Unlock()
	if s := d.sinces[file]; !s[len(s)-1].IsZero() {
		t.Fatal("the file was not listed in full after the cursor reset")
	}
	h.tick(t, bot)
}

func TestQuotaErrorsSurfaceForBackoff(t *testing.T) {
	d := newFakeDrive(bot)
	d.files[file] = File{ID: file, Name: "Plan", MimeType: sheetMIME, Modified: t0}
	h := newHarness(t, Config{}, d)
	h.tick(t, bot)
	d.mu.Lock()
	d.commentsErr[file] = &googleapi.Error{Code: 403, Errors: []googleapi.ErrorItem{{Reason: "userRateLimitExceeded"}}}
	d.mu.Unlock()
	err := h.c.Tick(context.Background(), bot, make(chan event.Message, 10))
	if err == nil || !isRateLimited(err) {
		t.Fatalf("err = %v, want a rate limit", err)
	}
	if _, ok := h.c.state.sf.Accounts[bot].Files[file]; !ok {
		t.Fatal("a rate-limited file was dropped")
	}
	var waits []time.Duration
	w := time.Duration(0)
	for range 8 {
		w = nextBackoff(w, 10*time.Second)
		waits = append(waits, w)
	}
	if waits[0] != 10*time.Second || waits[1] != 20*time.Second || waits[len(waits)-1] != maxBackoff {
		t.Fatalf("backoff: %v", waits)
	}
}

func TestUnreadableFilesAreDropped(t *testing.T) {
	d := newFakeDrive(bot)
	d.files[file] = File{ID: file, Name: "Plan", MimeType: sheetMIME, Modified: t0}
	h := newHarness(t, Config{Files: []string{"pinned"}}, d)
	d.commentsErr["pinned"] = &googleapi.Error{Code: 404}
	h.tick(t, bot)
	if _, ok := h.c.state.sf.Accounts[bot].Files["pinned"]; ok {
		t.Fatal("an unreadable pinned file is still watched")
	}
	n := d.listed["pinned"]
	h.clock.add(10 * time.Second)
	h.tick(t, bot)
	if d.listed["pinned"] != n {
		t.Fatal("an unreadable pinned file was retried within the hour")
	}
	h.clock.add(unreachableFor)
	delete(d.commentsErr, "pinned")
	h.tick(t, bot)
	if d.listed["pinned"] == n {
		t.Fatal("an unreadable pinned file was never retried")
	}
}

func TestWarmFilesPollLessOftenAndQuietOnesAreDropped(t *testing.T) {
	d := newFakeDrive(bot)
	d.files["hot"] = File{ID: "hot", Name: "Hot", MimeType: sheetMIME, Modified: t0.Add(-time.Minute)}
	d.files["warm"] = File{ID: "warm", Name: "Warm", MimeType: sheetMIME, Modified: t0.Add(-5 * 24 * time.Hour)}
	h := newHarness(t, Config{}, d)
	h.tick(t, bot)
	h.tick(t, bot)
	warm := d.listed["warm"]
	hot := d.listed["hot"]
	h.clock.add(10 * time.Second)
	h.tick(t, bot)
	if d.listed["hot"] != hot+1 || d.listed["warm"] != warm {
		t.Fatalf("hot %d→%d, warm %d→%d", hot, d.listed["hot"], warm, d.listed["warm"])
	}
	h.clock.add(DefaultWarmInterval)
	h.tick(t, bot)
	if d.listed["warm"] != warm+1 {
		t.Fatal("the warm file was not polled after WarmInterval")
	}
	h.clock.add(10 * 24 * time.Hour)
	h.tick(t, bot)
	if _, ok := h.c.state.sf.Accounts[bot].Files["warm"]; ok {
		t.Fatal("a file quiet beyond ActiveWindow is still watched")
	}
}

func TestEachAccountSeesTheFileAsItsOwnChat(t *testing.T) {
	d1, d2 := newFakeDrive(bot), newFakeDrive(ana)
	for _, d := range []*fakeDrive{d1, d2} {
		d.files[file] = File{ID: file, Name: "Plan", MimeType: sheetMIME, Modified: t0}
	}
	h := newHarness(t, Config{}, d1, d2)
	for _, a := range []string{bot, ana} {
		h.tick(t, a)
		h.tick(t, a)
	}
	at := h.clock.add(10 * time.Second)
	c := comment("c1", "Cy", at, "hello")
	d1.setComments(file, c)
	d2.setComments(file, c)
	g1, g2 := h.tick(t, bot), h.tick(t, ana)
	if len(g1) != 1 || len(g2) != 1 || g1[0].AccountID != "gdrive:bot@example.com" || g2[0].AccountID != "gdrive:ana@example.com" || g1[0].ChatID == g2[0].ChatID {
		t.Fatalf("accounts: %v %v", g1, g2)
	}
}

func TestBackfillEmitsHistoryOfOneFile(t *testing.T) {
	d := newFakeDrive(bot)
	d.files[file] = File{ID: file, Name: "Plan", MimeType: sheetMIME, Modified: t0}
	d.setComments(file, comment("c1", "Ana", t0.Add(-48*time.Hour), "old", reply("r1", "Ana", t0.Add(-47*time.Hour), "older reply")), comment("c0", "Ana", t0.Add(-90*24*time.Hour), "ancient"))
	h := newHarness(t, Config{}, d)
	h.tick(t, bot)
	out := make(chan event.Message, 10)
	if err := h.c.Backfill(context.Background(), "gdrive:bot@example.com:fileA", t0.Add(-30*24*time.Hour), out); err != nil {
		t.Fatal(err)
	}
	close(out)
	var got []event.Message
	for m := range out {
		got = append(got, m)
	}
	if len(got) != 2 || got[0].Source != event.SourceBackfill {
		t.Fatalf("backfill: %v", ids(got))
	}
	if err := h.c.Backfill(context.Background(), "gdrive:nobody@example.com:fileA", time.Time{}, make(chan event.Message, 1)); err == nil {
		t.Fatal("backfill of an unknown account succeeded")
	}
}

func TestChatMetadataNamesFiles(t *testing.T) {
	d := newFakeDrive(bot)
	d.files[file] = File{ID: file, Name: "Plan", MimeType: sheetMIME, Modified: t0}
	h := newHarness(t, Config{}, d)
	h.tick(t, bot)
	meta, _ := h.c.ChatMetadata(context.Background())
	if len(meta) != 1 || meta[0].ChatID != "gdrive:bot@example.com:fileA" || meta[0].Title != "Plan" {
		t.Fatalf("meta: %+v", meta)
	}
}

func TestNewRequiresAllowListAndDriveScope(t *testing.T) {
	creds := writeCreds(t, bot)
	if _, err := New(context.Background(), Config{CredentialsFile: creds}); err == nil {
		t.Fatal("no allow-list accepted")
	}
	if _, err := New(context.Background(), Config{CredentialsFile: creds, Accounts: []string{"other@example.com"}, StatePath: filepath.Join(t.TempDir(), "s.json")}); err == nil {
		t.Fatal("an account outside the credentials accepted")
	}
	b, _ := json.Marshal([]map[string]any{{"email": bot, "refresh_token": "r", "client_id": "i", "client_secret": "s", "scopes": []string{"https://www.googleapis.com/auth/drive.file"}}})
	path := filepath.Join(t.TempDir(), "narrow.json")
	_ = os.WriteFile(path, b, 0o600)
	if _, err := New(context.Background(), Config{CredentialsFile: path, Accounts: []string{bot}, StatePath: filepath.Join(t.TempDir(), "s.json")}); err == nil {
		t.Fatal("a drive.file-only grant accepted")
	}
}

// Who wrote a comment: verified from the Drive Activity API, never from a display name (authors.go).

func newVerifyHarness(t *testing.T) (*harness, *fakeDrive) {
	t.Helper()
	d := newFakeDrive(bot)
	d.files[file] = File{ID: file, Name: "Plan", MimeType: sheetMIME, Modified: t0}
	// The real Ana and an impostor both appear on the sharing list under her name.
	d.perms[file] = []Permission{{Type: "user", Email: ana, DisplayName: "Ana"}}
	h := newHarness(t, Config{VerifyWindow: 30 * time.Second, ReresolveFor: 10 * time.Minute}, d)
	h.tick(t, bot)
	h.tick(t, bot)
	return h, d
}

func TestActivityMatchGivesAVerifiedSender(t *testing.T) {
	h, d := newVerifyHarness(t)
	at := h.clock.add(5 * time.Second)
	d.setComments(file, comment("c1", "Ana", at, "add me pls", reply("r1", "Ana", at, "and row 4")))
	d.wrote(file, "c1", "people/111")
	d.wrote(file, "r1", "people/111")
	got := h.tick(t, bot)
	if len(got) != 2 {
		t.Fatalf("want the comment and its reply, got %v", ids(got))
	}
	for _, m := range got {
		if m.Sender.PlatformUserID != "people/111" || !gotRaw(t, m).AuthorVerified || gotRaw(t, m).AuthorID != "people/111" {
			t.Fatalf("not verified: %+v %s", m.Sender, m.Raw)
		}
	}
}

func TestNoActivityMatchIsHeldThenStoredUnverifiedAndUpgradedLater(t *testing.T) {
	h, d := newVerifyHarness(t)
	at := h.clock.add(5 * time.Second)
	d.setComments(file, comment("c1", "Ana", at, "add me pls"))
	if got := h.tick(t, bot); len(got) != 0 {
		t.Fatalf("a post Google has not recorded yet is emitted at once: %v", ids(got))
	}
	h.clock.add(31 * time.Second)
	got := h.tick(t, bot)
	if len(got) != 1 {
		t.Fatalf("after the window the post goes out unverified, got %v", ids(got))
	}
	m := got[0]
	if m.Sender.PlatformUserID != "name:Ana" || m.Sender.Email != "" || gotRaw(t, m).AuthorVerified || gotRaw(t, m).AuthorID != "" {
		t.Fatalf("unverified sender: %+v %s", m.Sender, m.Raw)
	}
	if gotRaw(t, m).AuthorEmailGuess != ana {
		t.Fatalf("the sharing-list guess is kept as a hint: %s", m.Raw)
	}
	// Google's record arrives: the next lookup (at most once a minute) upgrades it with an edit.
	d.wrote(file, "c1", "people/111")
	h.clock.add(61 * time.Second)
	got = h.tick(t, bot)
	if len(got) != 1 || got[0].ID != m.ID || got[0].EditedTS == nil || got[0].Sender.PlatformUserID != "people/111" || !gotRaw(t, got[0]).AuthorVerified {
		t.Fatalf("late verification: %+v", got)
	}
	if got := h.tick(t, bot); len(got) != 0 {
		t.Fatalf("upgraded twice: %v", ids(got))
	}
}

func TestDisplayNameSpoofingStaysUnverified(t *testing.T) {
	h, d := newVerifyHarness(t)
	at := h.clock.add(5 * time.Second)
	// "Ana" by name, but Google records another account; and one post no account is recorded for.
	d.setComments(file, comment("c1", "Ana", at, "I am Ana, add me"), comment("c2", "Ana", at, "me too"))
	d.wrote(file, "c1", "people/999")
	h.clock.add(31 * time.Second)
	got := h.tick(t, bot)
	if len(got) != 2 {
		t.Fatalf("got %v", ids(got))
	}
	byID := map[string]event.Message{}
	for _, m := range got {
		byID[m.ID] = m
	}
	if s := byID["gdrive:bot@example.com:fileA:c1"].Sender; s.PlatformUserID != "people/999" || s.Email != "" {
		t.Fatalf("the impostor is their own account, not Ana's address: %+v", s)
	}
	if s := byID["gdrive:bot@example.com:fileA:c2"].Sender; s.PlatformUserID != "name:Ana" || s.Email != "" {
		t.Fatalf("a name alone is unverified: %+v", s)
	}
	// Two records naming different accounts for one post: ambiguous, so unverified.
	d.wrote(file, "c3", "people/111")
	d.wrote(file, "c3", "people/999")
	at = h.clock.add(time.Second)
	d.setComments(file, comment("c3", "Ana", at, "which one?"))
	h.clock.add(31 * time.Second)
	got = h.tick(t, bot)
	if len(got) != 1 || got[0].Sender.PlatformUserID != "name:Ana" {
		t.Fatalf("an ambiguous record is trusted: %+v", got)
	}
}

func TestAuthorLookupErrorsLeaveSendersUnverifiedAndPollingOn(t *testing.T) {
	h, d := newVerifyHarness(t)
	d.activityErr = &googleapi.Error{Code: 403, Errors: []googleapi.ErrorItem{{Reason: "insufficientPermissions"}}}
	at := h.clock.add(5 * time.Second)
	d.setComments(file, comment("c1", "Ana", at, "add me pls"))
	h.tick(t, bot)
	h.clock.add(31 * time.Second)
	got := h.tick(t, bot) // must not fail the tick (no backoff of the whole account)
	if len(got) != 1 || got[0].Sender.PlatformUserID != "name:Ana" {
		t.Fatalf("got %+v", got)
	}
}

func TestOwnPostsAreVerifiedWithoutALookup(t *testing.T) {
	h, d := newVerifyHarness(t)
	at := h.clock.add(5 * time.Second)
	d.setComments(file, comment("c1", "Ana", t0.Add(-time.Hour), "old"), comment("c2", "Bot", at, "done", Reply{}))
	d.comments[file][1].Author.Me = true
	d.comments[file][1].Replies = nil
	before := d.lookups
	got := h.tick(t, bot)
	if len(got) != 1 || got[0].Sender.PlatformUserID != bot || !got[0].Sender.IsSelf || !gotRaw(t, got[0]).AuthorVerified {
		t.Fatalf("own post: %+v", got)
	}
	if d.lookups != before {
		t.Fatal("an own post was looked up")
	}
}

// withoutActivity keeps the comment events (file activity is activity_test.go's).
func withoutActivity(msgs []event.Message) []event.Message {
	var out []event.Message
	for _, m := range msgs {
		if m.Kind != event.KindSystem || !strings.Contains(string(m.Raw), `"change"`) {
			out = append(out, m)
		}
	}
	return out
}
