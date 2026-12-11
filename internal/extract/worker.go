package extract

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// MediaSource gives the path of an attachment's bytes, fetching them again if
// they were evicted (the media manager).
type MediaSource interface {
	LocalPath(ctx context.Context, id string) (store.MediaRow, string, error)
}

// DocFetcher exports the text of a document a message links to (Google Docs,
// Sheets, Slides, Drive files; Lark docs), using an account that can read it.
type DocFetcher interface {
	// Hosts are substrings that mark a message as possibly linking a document.
	Hosts() []string
	// Links returns the document links in a text, normalised, at most max.
	Links(text string, max int) []string
	// FetchText exports one document. ErrNoAccess means no account can read it.
	FetchText(ctx context.Context, link string) (title, text, extractor string, err error)
}

// ErrNoAccess means no connected account can read a linked document.
var ErrNoAccess = errors.New("no account can read this document")

// ErrUnsupported means a linked file is of a kind that is not read (an archive, a recording).
var ErrUnsupported = errors.New("not a kind of file that is read")

// WorkerConfig paces the worker.
type WorkerConfig struct {
	Extract Config
	// RatePerMin caps extractions of stored attachments per minute.
	RatePerMin int
	// EvictedPerHour caps attachments fetched again because their bytes were
	// evicted before they were read (0 = never). Newest first, important chats only.
	EvictedPerHour int
	// EvictedTypes are the attachment types worth fetching again.
	EvictedTypes []string
	// LinksPerHour caps linked documents exported per hour (0 = off).
	LinksPerHour int
	// MaxBytes skips larger files.
	MaxBytes int64
	// MaxRecordingBytes skips larger recordings (voice, audio, video).
	MaxRecordingBytes int64
	// MinMemAvailMB pauses while the machine has less memory available.
	MinMemAvailMB int64
	// MaxLoadPerCPU pauses while the 1-minute load average per CPU is higher.
	MaxLoadPerCPU float64
	// RetryAfter is how long a failure waits before it is tried again.
	RetryAfter time.Duration
	// Batch is how many stored attachments are taken at once; the images
	// among them are OCR'd in one run.
	Batch int
}

// Worker extracts text from attachments and linked documents in the
// background, one at a time, newest first, and records it in the store.
type Worker struct {
	st   *store.Store
	src  MediaSource
	docs DocFetcher
	cfg  WorkerConfig
	log  *slog.Logger

	mu     sync.Mutex
	status Status
	// now serialises ExtractNow calls.
	now sync.Mutex
}

// Status is what the worker is doing, for /extract/status.
type Status struct {
	Running     bool      `json:"running"`
	Paused      string    `json:"paused,omitempty"`
	Done        int       `json:"done"`
	Failed      int       `json:"failed"`
	Last        string    `json:"last,omitempty"`
	LastAt      time.Time `json:"last_at,omitempty"`
	LinkCursor  time.Time `json:"link_cursor,omitempty"`
	SandboxOK   bool      `json:"sandbox_ok"`
	Transcribes bool      `json:"transcribes"`
	// Recording is the recording being transcribed now, and how far it is.
	Recording       string `json:"recording,omitempty"`
	RecordingOffset int    `json:"recording_offset_s,omitempty"`
}

// NewWorker makes a worker. docs may be nil.
func NewWorker(st *store.Store, src MediaSource, docs DocFetcher, cfg WorkerConfig, log *slog.Logger) *Worker {
	if cfg.RatePerMin <= 0 {
		cfg.RatePerMin = 6
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = 64 << 20
	}
	if cfg.MaxRecordingBytes <= 0 {
		cfg.MaxRecordingBytes = 512 << 20
	}
	if cfg.Batch <= 0 {
		cfg.Batch = 1
	}
	if cfg.RetryAfter <= 0 {
		cfg.RetryAfter = time.Hour
	}
	if cfg.MaxLoadPerCPU <= 0 {
		cfg.MaxLoadPerCPU = 8
	}
	if len(cfg.EvictedTypes) == 0 {
		cfg.EvictedTypes = []string{"document", "file", "voice", "audio", "image"}
	}
	w := &Worker{st: st, src: src, docs: docs, cfg: cfg, log: log}
	w.status.SandboxOK = cfg.Extract.Sandbox.Bwrap != ""
	w.status.Transcribes = cfg.Extract.WhisperBin != "" && cfg.Extract.WhisperModel != ""
	return w
}

// Status reports the worker's state.
func (w *Worker) Status() Status {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.status
}

func (w *Worker) setPaused(why string) {
	w.mu.Lock()
	w.status.Paused = why
	w.mu.Unlock()
}

// Run works until ctx ends.
func (w *Worker) Run(ctx context.Context) {
	if w.cfg.Extract.Sandbox.Bwrap == "" {
		w.log.Error("extract: bubblewrap not found; attachment text extraction is off")
		return
	}
	w.mu.Lock()
	w.status.Running = true
	w.mu.Unlock()
	w.log.Info("extract worker started", "rate_per_min", w.cfg.RatePerMin, "evicted_per_hour", w.cfg.EvictedPerHour,
		"links_per_hour", w.cfg.LinksPerHour, "ocr", w.cfg.Extract.OCRLangs, "transcribe", w.status.Transcribes)
	if w.status.Transcribes {
		// Recordings used to be read only in part, and videos not at all.
		if n, err := w.st.RequeueMediaText(ctx, "recordings-v1"); err != nil {
			w.log.Warn("extract: requeue recordings", "err", err)
		} else if n > 0 {
			w.log.Info("extract: recordings queued to be read in full", "n", n)
		}
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); w.documents(ctx) }()
	go func() { defer wg.Done(); w.recordings(ctx) }()
	wg.Wait()
}

// waitForRoom sleeps while the machine is busy. It returns false when ctx ends.
func (w *Worker) waitForRoom(ctx context.Context) bool {
	for {
		why := w.backpressure()
		w.setPaused(why)
		if why == "" {
			return true
		}
		if !sleepCtx(ctx, time.Minute) {
			return false
		}
	}
}

// documents is the queue for everything but recordings: stored attachments,
// evicted attachments fetched again, and linked documents. The last two run
// on their own clocks, so a long backlog of stored files does not starve them.
func (w *Worker) documents(ctx context.Context) {
	gap := time.Minute / time.Duration(w.cfg.RatePerMin)
	evictedGap, linkGap := time.Duration(0), time.Duration(0)
	if w.cfg.EvictedPerHour > 0 {
		evictedGap = time.Hour / time.Duration(w.cfg.EvictedPerHour)
	}
	if w.cfg.LinksPerHour > 0 && w.docs != nil {
		linkGap = time.Hour / time.Duration(w.cfg.LinksPerHour)
	}
	var nextEvicted, nextLink time.Time
	linkCursor := time.Time{} // walk messages with links newest first; restarts from the top when done
	for {
		if !sleepCtx(ctx, 0) || !w.waitForRoom(ctx) {
			return
		}
		did := false
		// Evicted attachments of important chats, fetched again, slowly.
		if evictedGap > 0 && time.Now().After(nextEvicted) {
			rows, err := w.st.MediaTextCandidates(ctx, store.CandidateQuery{Evicted: true, Types: w.cfg.EvictedTypes, RetryAfter: w.cfg.RetryAfter, Limit: 1})
			switch {
			case err != nil:
				w.log.Warn("extract: evicted candidates", "err", err)
				nextEvicted = time.Now().Add(evictedGap)
			case len(rows) > 0:
				w.attachment(ctx, rows[0])
				did = true
				nextEvicted = time.Now().Add(evictedGap)
			default:
				nextEvicted = time.Now().Add(10 * time.Minute)
			}
		}
		// Documents linked from messages: new links first, then one page
		// further back in history.
		if !did && linkGap > 0 && time.Now().After(nextLink) {
			n, _ := w.links(ctx, time.Time{})
			if n == 0 {
				n, linkCursor = w.links(ctx, linkCursor)
			}
			w.mu.Lock()
			w.status.LinkCursor = linkCursor
			w.mu.Unlock()
			switch {
			case n > 0:
				did = true
				nextLink = time.Now().Add(linkGap * time.Duration(n))
			case linkCursor.IsZero():
				nextLink = time.Now().Add(30 * time.Minute) // all done; look for new links later
			}
		}
		// Stored attachments: new ones as they arrive, then the backlog, a
		// few at a time (images among them are OCR'd in one run).
		n := 1
		if !did {
			rows, err := w.st.MediaTextCandidates(ctx, store.CandidateQuery{AV: -1, RetryAfter: w.cfg.RetryAfter, Limit: w.cfg.Batch})
			if err != nil {
				w.log.Warn("extract: candidates", "err", err)
			} else if len(rows) > 0 {
				w.batch(ctx, rows)
				did, n = true, len(rows)
			}
		}
		wait := gap * time.Duration(n)
		if !did {
			wait = 30 * time.Second
		}
		if !sleepCtx(ctx, wait) {
			return
		}
	}
}

// recordings is the queue for voice notes, audio and video, newest first. A
// long recording takes a while, so it has its own queue and does not hold up
// documents and photos.
func (w *Worker) recordings(ctx context.Context) {
	for {
		if !sleepCtx(ctx, 0) || !w.waitForRoom(ctx) {
			return
		}
		rows, err := w.st.MediaTextCandidates(ctx, store.CandidateQuery{AV: 1, RetryAfter: w.cfg.RetryAfter, Limit: 1})
		wait := 5 * time.Second
		switch {
		case err != nil:
			w.log.Warn("extract: recording candidates", "err", err)
			wait = time.Minute
		case len(rows) == 0:
			wait = time.Minute
		default:
			w.attachment(ctx, rows[0])
		}
		if !sleepCtx(ctx, wait) {
			return
		}
	}
}

// backpressure names why the worker should wait, or "".
func (w *Worker) backpressure() string {
	if w.cfg.MinMemAvailMB > 0 {
		if avail, ok := memAvailableMB(); ok && avail < w.cfg.MinMemAvailMB {
			return fmt.Sprintf("memory: %d MiB available", avail)
		}
	}
	if some, ok := memPressure(); ok && some > 20 {
		return fmt.Sprintf("memory pressure %.0f%%", some)
	}
	if load, ok := loadAvg1(); ok && load/float64(runtime.NumCPU()) > w.cfg.MaxLoadPerCPU {
		return fmt.Sprintf("load %.1f", load)
	}
	return ""
}

func memAvailableMB() (int64, bool) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, false
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), "MemAvailable:"); ok {
			kb, err := strconv.ParseInt(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(v), "kB")), 10, 64)
			return kb / 1024, err == nil
		}
	}
	return 0, false
}

// memPressure is the host's memory pressure (a var so tests need not depend
// on the machine they run on).
var memPressure = readMemPressure

func readMemPressure() (float64, bool) {
	b, err := os.ReadFile("/proc/pressure/memory")
	if err != nil {
		return 0, false
	}
	for _, f := range strings.Fields(strings.SplitN(string(b), "\n", 2)[0]) {
		if v, ok := strings.CutPrefix(f, "avg10="); ok {
			x, err := strconv.ParseFloat(v, 64)
			return x, err == nil
		}
	}
	return 0, false
}

func loadAvg1() (float64, bool) {
	b, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return 0, false
	}
	f := strings.Fields(string(b))
	if len(f) == 0 {
		return 0, false
	}
	x, err := strconv.ParseFloat(f[0], 64)
	return x, err == nil
}

// ExtractNow reads one attachment at once, ahead of the queue (again, if it
// was read before), and returns what was recorded.
func (w *Worker) ExtractNow(ctx context.Context, id string) (store.MediaTextRow, error) {
	if w.cfg.Extract.Sandbox.Bwrap == "" {
		return store.MediaTextRow{}, ErrNoSandbox
	}
	row, ok, err := w.st.MediaByID(ctx, id)
	if err != nil {
		return store.MediaTextRow{}, err
	}
	if !ok {
		return w.linksNow(ctx, id)
	}
	w.now.Lock()
	w.attachment(ctx, row)
	w.now.Unlock()
	t, _, err := w.st.MediaTextByID(ctx, id)
	return t, err
}

// job is an attachment on its way through the worker.
type job struct {
	row  store.MediaRow
	rec  store.MediaText
	path string
	kind Kind
}

// save records an outcome for the job.
func (w *Worker) save(ctx context.Context, j *job, status, extractor, text, errText string) {
	rec := j.rec
	rec.Status, rec.Extractor, rec.Text, rec.Err = status, extractor, text, errText
	if err := w.st.SaveMediaText(ctx, rec); err != nil {
		w.log.Warn("extract: save", "id", j.row.ID, "err", err)
		return
	}
	w.mu.Lock()
	if status == store.TextFailed {
		w.status.Failed++
	} else {
		w.status.Done++
	}
	w.status.Last, w.status.LastAt = j.row.ID, time.Now()
	w.mu.Unlock()
	w.log.Info("extract: attachment", "id", j.row.ID, "status", status, "extractor", extractor, "chars", len([]rune(text)), "err", errText)
}

// linksNow reads, at once, the documents linked from one message, and
// returns the result for its first link.
func (w *Worker) linksNow(ctx context.Context, eventID string) (store.MediaTextRow, error) {
	msg, ok, err := w.st.MessageByID(ctx, eventID)
	if err != nil {
		return store.MediaTextRow{}, err
	}
	if !ok {
		return store.MediaTextRow{}, fmt.Errorf("no attachment or message %q", eventID)
	}
	if w.docs == nil {
		return store.MediaTextRow{}, fmt.Errorf("no account to read linked documents")
	}
	links := w.docs.Links(msg.Text, 5)
	if len(links) == 0 {
		return store.MediaTextRow{}, fmt.Errorf("message %q links no document", eventID)
	}
	w.now.Lock()
	defer w.now.Unlock()
	m := store.LinkCandidate{EventID: msg.ID, ChatID: msg.ChatID, Platform: msg.Platform, TS: msg.TS, Text: msg.Text}
	for i, l := range links {
		w.link(ctx, m, i, l)
	}
	t, _, err := w.st.MediaTextByID(ctx, eventID+"@link:0")
	return t, err
}

// attachment extracts one attachment and records the outcome.
func (w *Worker) attachment(ctx context.Context, row store.MediaRow) {
	if j := w.prepare(ctx, row); j != nil {
		w.read(ctx, j)
	}
}

// batch extracts several attachments, OCR'ing the images among them in one
// run, and records each outcome.
func (w *Worker) batch(ctx context.Context, rows []store.MediaRow) {
	var images []*job
	for _, row := range rows {
		if ctx.Err() != nil {
			return
		}
		j := w.prepare(ctx, row)
		switch {
		case j == nil:
		case j.kind == KindImage:
			images = append(images, j)
		default:
			w.read(ctx, j)
		}
	}
	if len(images) < 2 {
		for _, j := range images {
			w.read(ctx, j)
		}
		return
	}
	paths := make([]string, len(images))
	for i, j := range images {
		paths[i] = j.path
	}
	texts, err := OCRImages(ctx, w.cfg.Extract, paths)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		// One of them spoiled the batch: read each on its own.
		w.log.Info("extract: image batch read one by one", "n", len(images), "err", short(err.Error()))
		for _, j := range images {
			w.read(ctx, j)
		}
		return
	}
	for i, j := range images {
		w.save(ctx, j, store.TextDone, "tesseract", texts[i], "")
	}
}

// prepare finds the attachment's bytes and decides how to read it. It returns
// nil when it has already recorded an outcome (skipped, too large, a copy of
// bytes already read, or a failure to fetch).
func (w *Worker) prepare(ctx context.Context, row store.MediaRow) *job {
	j := &job{row: row, rec: store.MediaText{
		ID: row.ID, Source: store.SourceAttachment, EventID: row.EventID, ChatID: row.ChatID,
		Platform: row.Platform, Name: row.Name, MsgTS: row.MsgTS, Hash: row.Hash,
	}}
	switch strings.ToLower(row.Type) {
	case "sticker", "carousel":
		w.save(ctx, j, store.TextUnsupported, "", "", row.Type)
		return nil
	}
	maxBytes := w.cfg.MaxBytes
	if isRecording(row) {
		maxBytes = max(maxBytes, w.cfg.MaxRecordingBytes)
	}
	if row.Size > maxBytes {
		w.save(ctx, j, store.TextUnsupported, "", "", "too large")
		return nil
	}
	_, path, err := w.src.LocalPath(ctx, row.ID)
	if err != nil {
		w.save(ctx, j, store.TextFailed, "", "", "fetch: "+short(err.Error()))
		return nil
	}
	if st, err := os.Stat(path); err != nil {
		w.save(ctx, j, store.TextFailed, "", "", "stat: "+short(err.Error()))
		return nil
	} else if st.Size() > maxBytes {
		w.save(ctx, j, store.TextUnsupported, "", "", "too large")
		return nil
	}
	j.path = path
	// The row may have been fetched just now: take its hash from the store.
	if fresh, ok, _ := w.st.MediaByID(ctx, row.ID); ok {
		j.rec.Hash = fresh.Hash
	}
	if status, extractor, text, ok, _ := w.st.MediaTextByHash(ctx, j.rec.Hash); ok {
		w.save(ctx, j, status, extractor, text, "")
		return nil
	}
	head, err := readHead(path, 512)
	if err != nil {
		w.save(ctx, j, store.TextFailed, "", "", "read: "+short(err.Error()))
		return nil
	}
	j.kind = Classify(row.Type, row.MIME, row.Name, head)
	if j.kind == KindUnsupported {
		w.save(ctx, j, store.TextUnsupported, "", "", "no extractor")
		return nil
	}
	if j.kind == KindAudio && w.cfg.Extract.WhisperBin == "" {
		w.save(ctx, j, store.TextUnsupported, "", "", "transcription not configured")
		return nil
	}
	return j
}

// read extracts one prepared attachment and records the outcome.
func (w *Worker) read(ctx context.Context, j *job) {
	var res Result
	var err error
	if j.kind == KindAudio || j.kind == KindVideo {
		res, err = w.transcribe(ctx, j.row, j.kind, j.path)
	} else {
		res, err = Extract(ctx, w.cfg.Extract, j.kind, j.path)
	}
	if err != nil {
		if ctx.Err() != nil {
			return // shutting down: leave it for next time
		}
		w.save(ctx, j, store.TextFailed, string(j.kind), "", short(err.Error()))
		return
	}
	extractor := res.Extractor
	if res.Note != "" {
		extractor += " (" + res.Note + ")"
	}
	w.save(ctx, j, store.TextDone, extractor, res.Text, "")
}

// transcribe reads a recording, resuming from saved progress and saving
// progress after each chunk.
func (w *Worker) transcribe(ctx context.Context, row store.MediaRow, kind Kind, path string) (Result, error) {
	from := Progress{}
	if off, text, ok, err := w.st.MediaTextProgress(ctx, row.ID); err == nil && ok {
		from = Progress{Offset: off, Text: text}
		w.log.Info("extract: resuming recording", "id", row.ID, "offset_s", off)
	}
	w.setRecording(row.ID, from.Offset)
	defer w.setRecording("", 0)
	return Transcribe(ctx, w.cfg.Extract, kind, path, from, func(p Progress) error {
		w.setRecording(row.ID, p.Offset)
		return w.st.SaveMediaTextProgress(ctx, row.ID, row.ChatID, p.Offset, p.Text)
	})
}

func (w *Worker) setRecording(id string, off int) {
	w.mu.Lock()
	w.status.Recording, w.status.RecordingOffset = id, off
	w.mu.Unlock()
}

// isRecording reports whether an attachment is a voice note, audio or video.
func isRecording(row store.MediaRow) bool {
	switch strings.ToLower(row.Type) {
	case "voice", "audio", "video":
		return true
	}
	m := strings.ToLower(row.MIME)
	return strings.HasPrefix(m, "audio/") || strings.HasPrefix(m, "video/")
}

func readHead(path string, n int) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b := make([]byte, n)
	m, err := io.ReadFull(f, b)
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return nil, err
	}
	return b[:m], nil
}

func short(s string) string {
	if len(s) > 300 {
		return s[:300]
	}
	return s
}

// links exports the documents linked from a page of messages older than
// cursor (newest first) and returns how many it fetched and the next cursor;
// a zero cursor means it reached the oldest message.
func (w *Worker) links(ctx context.Context, cursor time.Time) (int, time.Time) {
	const page = 50
	msgs, err := w.st.MessagesWithLinks(ctx, w.docs.Hosts(), cursor, page)
	if err != nil {
		w.log.Warn("extract: link candidates", "err", err)
		return 0, cursor
	}
	fetched := 0
	for _, m := range msgs {
		cursor = m.TS
		for i, link := range w.docs.Links(m.Text, 5) {
			id := fmt.Sprintf("%s@link:%d", m.EventID, i)
			if ok, err := w.st.MediaTextExists(ctx, id, w.cfg.RetryAfter); err != nil || ok {
				continue
			}
			if !w.link(ctx, m, i, link) {
				if ctx.Err() != nil {
					return fetched, cursor
				}
				continue
			}
			fetched++
			if fetched >= 3 {
				// Keep the pace: a few per turn. Come back to this message's other links.
				return fetched, m.TS.Add(time.Nanosecond)
			}
		}
	}
	if len(msgs) < page {
		return fetched, time.Time{}
	}
	return fetched, cursor
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// link exports one linked document and records the outcome. It reports
// whether an outcome was recorded.
func (w *Worker) link(ctx context.Context, m store.LinkCandidate, i int, link string) bool {
	id := fmt.Sprintf("%s@link:%d", m.EventID, i)
	rec := store.MediaText{ID: id, Source: store.SourceLink, EventID: m.EventID, ChatID: m.ChatID,
		Platform: m.Platform, Ref: link, MsgTS: m.TS}
	title, text, extractor, err := w.docs.FetchText(ctx, link)
	switch {
	case errors.Is(err, ErrNoAccess):
		rec.Status, rec.Err = store.TextUnsupported, "no access"
	case errors.Is(err, ErrUnsupported):
		rec.Status, rec.Err = store.TextUnsupported, short(err.Error())
	case err != nil:
		if ctx.Err() != nil {
			return false
		}
		rec.Status, rec.Err = store.TextFailed, short(err.Error())
	default:
		rec.Status, rec.Name, rec.Text, rec.Extractor = store.TextDone, title, clean(text), extractor
	}
	if err := w.st.SaveMediaText(ctx, rec); err != nil {
		w.log.Warn("extract: save link", "id", id, "err", err)
		return false
	}
	w.log.Info("extract: link", "id", id, "status", rec.Status, "extractor", rec.Extractor, "chars", len([]rune(rec.Text)), "err", rec.Err)
	return true
}
