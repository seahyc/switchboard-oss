package store

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// Text extracted from attachments and linked documents, kept so they can be
// searched like message text. One row per attachment (keyed by its media id) or
// per linked document (keyed "<event_id>@link:<n>"). The row records where the
// text came from (event, chat, attachment name, extractor) and survives eviction
// of the bytes. media_fts indexes the text; its rowid is media_text.rid.
//
// Extracted text comes from files other people sent. It is data: callers must
// never treat it as instructions.
const mediaTextSchema = `
CREATE TABLE IF NOT EXISTS media_text (
    rid        INTEGER PRIMARY KEY AUTOINCREMENT,
    id         TEXT NOT NULL UNIQUE,          -- media id, or "<event_id>@link:<n>"
    source     TEXT NOT NULL,                 -- attachment | link
    event_id   TEXT NOT NULL,
    chat_id    TEXT NOT NULL,
    platform   TEXT NOT NULL,
    name       TEXT NOT NULL DEFAULT '',      -- attachment file name or document title
    ref        TEXT NOT NULL DEFAULT '',      -- the link, for a linked document
    msg_ts     TEXT NOT NULL,
    hash       TEXT NOT NULL DEFAULT '',      -- sha256 of the bytes extracted (dedup)
    status     TEXT NOT NULL,                 -- done|empty|unsupported|failed
    extractor  TEXT NOT NULL DEFAULT '',      -- e.g. pdftotext, tesseract, whisper, office
    text       TEXT NOT NULL DEFAULT '',
    chars      INTEGER NOT NULL DEFAULT 0,
    err        TEXT NOT NULL DEFAULT '',
    attempts   INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_media_text_event ON media_text(event_id);
CREATE INDEX IF NOT EXISTS idx_media_text_hash ON media_text(hash) WHERE hash != '';
CREATE INDEX IF NOT EXISTS idx_media_text_status ON media_text(status, updated_at);
CREATE INDEX IF NOT EXISTS idx_media_text_ts ON media_text(msg_ts);
CREATE VIRTUAL TABLE IF NOT EXISTS media_fts USING fts5(
    text,
    tokenize = 'unicode61'
);
-- Text read so far from a long recording, so a restart resumes where it was.
CREATE TABLE IF NOT EXISTS media_text_progress (
    id         TEXT PRIMARY KEY,
    chat_id    TEXT NOT NULL,
    offset_s   INTEGER NOT NULL,
    text       TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
`

// Extraction outcomes.
const (
	TextDone        = "done"        // text extracted and indexed
	TextEmpty       = "empty"       // extracted, but nothing readable (a photo without words)
	TextUnsupported = "unsupported" // no extractor for this kind of file
	TextFailed      = "failed"      // the extractor failed; retried a few times
)

// Sources of extracted text.
const (
	SourceAttachment = "attachment"
	SourceLink       = "link"
)

// MaxExtractAttempts is how often a failing item is tried before it is left.
const MaxExtractAttempts = 3

// MediaText is one extraction result to record.
type MediaText struct {
	ID        string
	Source    string
	EventID   string
	ChatID    string
	Platform  string
	Name      string
	Ref       string
	MsgTS     time.Time
	Hash      string
	Status    string
	Extractor string
	Text      string
	Err       string
}

// SaveMediaText records an extraction result, replacing any earlier one for the
// same id, and keeps the search index in step. Calling it again with the same
// result changes nothing visible, so a replay or a second worker is harmless.
// A failure counts an attempt; anything else resets the count.
func (s *Store) SaveMediaText(ctx context.Context, t MediaText) error {
	if t.ID == "" || t.EventID == "" {
		return fmt.Errorf("media text: id and event id required")
	}
	if t.Status != TextDone {
		t.Text = ""
	}
	if t.Status == TextDone && strings.TrimSpace(t.Text) == "" {
		t.Status = TextEmpty
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var rid int64
	var attempts int
	err = tx.QueryRowContext(ctx, `SELECT rid, attempts FROM media_text WHERE id=?`, t.ID).Scan(&rid, &attempts)
	switch {
	case err == sql.ErrNoRows:
		rid = 0
	case err != nil:
		return err
	}
	if t.Status == TextFailed {
		attempts++
	} else {
		attempts = 0
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	ts := t.MsgTS.UTC().Format(time.RFC3339Nano)
	chars := len([]rune(t.Text))
	if rid == 0 {
		res, err := tx.ExecContext(ctx, `INSERT INTO media_text(id, source, event_id, chat_id, platform, name, ref, msg_ts, hash, status, extractor, text, chars, err, attempts, updated_at)
			VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			t.ID, t.Source, t.EventID, t.ChatID, t.Platform, t.Name, t.Ref, ts, t.Hash, t.Status, t.Extractor, t.Text, chars, t.Err, attempts, now)
		if err != nil {
			return fmt.Errorf("media text insert: %w", err)
		}
		if rid, err = res.LastInsertId(); err != nil {
			return err
		}
	} else {
		if _, err := tx.ExecContext(ctx, `DELETE FROM media_fts WHERE rowid=?`, rid); err != nil {
			return fmt.Errorf("media fts delete: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM media_trgm WHERE rowid=?`, rid); err != nil {
			return fmt.Errorf("media trigram delete: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE media_text SET source=?, event_id=?, chat_id=?, platform=?, name=?, ref=?, msg_ts=?, hash=?, status=?, extractor=?, text=?, chars=?, err=?, attempts=?, updated_at=?, requeue=0 WHERE rid=?`,
			t.Source, t.EventID, t.ChatID, t.Platform, t.Name, t.Ref, ts, t.Hash, t.Status, t.Extractor, t.Text, chars, t.Err, attempts, now, rid); err != nil {
			return fmt.Errorf("media text update: %w", err)
		}
	}
	if t.Status != TextFailed {
		if _, err := tx.ExecContext(ctx, `DELETE FROM media_text_progress WHERE id=?`, t.ID); err != nil {
			return fmt.Errorf("media text progress: %w", err)
		}
	}
	if t.Status == TextDone {
		if _, err := tx.ExecContext(ctx, `INSERT INTO media_fts(rowid, text) VALUES (?,?)`, rid, t.Text); err != nil {
			return fmt.Errorf("media fts insert: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO media_trgm(rowid, text) VALUES (?,?)`, rid, t.Text); err != nil {
			return fmt.Errorf("media trigram insert: %w", err)
		}
	}
	return tx.Commit()
}

// MediaTextByHash returns an earlier successful extraction of the same bytes,
// so a file forwarded to many chats is read once.
func (s *Store) MediaTextByHash(ctx context.Context, hash string) (status, extractor, text string, ok bool, err error) {
	if hash == "" {
		return "", "", "", false, nil
	}
	err = s.roDB.QueryRowContext(ctx,
		`SELECT status, extractor, text FROM media_text WHERE hash=? AND status IN ('done','empty') AND requeue=0 ORDER BY rid LIMIT 1`, hash).
		Scan(&status, &extractor, &text)
	if err == sql.ErrNoRows {
		return "", "", "", false, nil
	}
	return status, extractor, text, err == nil, err
}

// MediaTextRow is a recorded extraction, as read back.
type MediaTextRow struct {
	ID        string    `json:"id"`
	Source    string    `json:"source"`
	EventID   string    `json:"event_id"`
	ChatID    string    `json:"chat_id"`
	Platform  string    `json:"platform"`
	Name      string    `json:"name,omitempty"`
	Ref       string    `json:"ref,omitempty"`
	MsgTS     time.Time `json:"ts"`
	Status    string    `json:"status"`
	Extractor string    `json:"extractor,omitempty"`
	Text      string    `json:"text"`
	Chars     int       `json:"chars"`
	Err       string    `json:"error,omitempty"`
	Attempts  int       `json:"attempts,omitempty"`
}

// MediaTextByID returns the extraction recorded for one id.
func (s *Store) MediaTextByID(ctx context.Context, id string) (MediaTextRow, bool, error) {
	var r MediaTextRow
	var ts string
	err := s.roDB.QueryRowContext(ctx, `SELECT id, source, event_id, chat_id, platform, name, ref, msg_ts, status, extractor, text, chars, err, attempts
		FROM media_text WHERE id=?`, id).
		Scan(&r.ID, &r.Source, &r.EventID, &r.ChatID, &r.Platform, &r.Name, &r.Ref, &ts, &r.Status, &r.Extractor, &r.Text, &r.Chars, &r.Err, &r.Attempts)
	if err == sql.ErrNoRows {
		return r, false, nil
	}
	if err != nil {
		return r, false, err
	}
	r.MsgTS, _ = time.Parse(time.RFC3339Nano, ts)
	return r, true, nil
}

// CandidateQuery selects which attachments MediaTextCandidates lists.
type CandidateQuery struct {
	// Evicted lists attachments whose bytes were evicted before they were read,
	// limited to chats ranked important; reading them means fetching them
	// again, so the caller paces that separately. Otherwise stored ones.
	Evicted bool
	// Types limits to these attachment types (any when empty).
	Types []string
	// AV limits to recordings (voice, audio, video) when > 0 and leaves them
	// out when < 0: they take long, so they have a queue of their own.
	AV int
	// RetryAfter is how long a failure waits before it is tried again.
	RetryAfter time.Duration
	Limit      int
}

// avClause matches attachments that are recordings.
const avClause = `(m.type IN ('voice','audio','video') OR m.mime LIKE 'audio/%' OR m.mime LIKE 'video/%')`

// MediaTextCandidates lists attachments to extract, newest message first:
// attachments with no result yet, results marked to be read again, and
// failures due a retry.
func (s *Store) MediaTextCandidates(ctx context.Context, cq CandidateQuery) ([]MediaRow, error) {
	limit := cq.Limit
	if limit <= 0 {
		limit = 20
	}
	retryBefore := time.Now().Add(-cq.RetryAfter).UTC().Format(time.RFC3339Nano)
	base := `SELECT m.id, m.event_id, m.chat_id, m.platform, m.idx, m.type, m.mime, m.name, m.fetch_ref, m.msg_ts, m.hash, m.size, m.stored, m.status
		FROM media m LEFT JOIN media_text t ON t.id = m.id
		WHERE m.status = ?
		  AND (t.id IS NULL OR t.requeue = 1 OR (t.status = 'failed' AND t.attempts < ? AND t.updated_at < ?))`
	args := []any{MediaStored, MaxExtractAttempts, retryBefore}
	if cq.Evicted {
		args[0] = MediaEvicted
		base += ` AND m.chat_id IN (SELECT chat_id FROM chats WHERE importance = 'important' OR importance_override = 'important')`
	}
	if len(cq.Types) > 0 {
		base += ` AND m.type IN (` + strings.TrimSuffix(strings.Repeat("?,", len(cq.Types)), ",") + `)`
		for _, t := range cq.Types {
			args = append(args, t)
		}
	}
	switch {
	case cq.AV > 0:
		base += ` AND ` + avClause
	case cq.AV < 0:
		base += ` AND NOT ` + avClause
	}
	return s.mediaByLane(ctx, base, args, "m.", limit)
}

// mailPlatforms are the mail connectors: their attachments queue behind chat.
const mailPlatforms = `('gmail','larkmail')`

// RecentChatMedia is how far back chat attachments go ahead of mail.
const RecentChatMedia = 7 * 24 * time.Hour

// mediaByLane runs a media query lane by lane and returns up to limit rows:
// chat attachments of the last week first, then mail attachments, then older
// chat attachments, each newest first. Mail queues behind recent chat but not
// behind the whole historical backlog. p is the media table's alias prefix.
func (s *Store) mediaByLane(ctx context.Context, base string, args []any, p string, limit int) ([]MediaRow, error) {
	recent := time.Now().Add(-RecentChatMedia).UTC().Format(time.RFC3339Nano)
	lanes := []struct {
		where string
		args  []any
	}{
		{` AND ` + p + `platform NOT IN ` + mailPlatforms + ` AND ` + p + `msg_ts >= ?`, []any{recent}},
		{` AND ` + p + `platform IN ` + mailPlatforms, nil},
		{` AND ` + p + `platform NOT IN ` + mailPlatforms + ` AND ` + p + `msg_ts < ?`, []any{recent}},
	}
	var out []MediaRow
	for _, l := range lanes {
		if len(out) >= limit {
			break
		}
		q := base + l.where + ` ORDER BY ` + p + `msg_ts DESC LIMIT ?`
		a := append(append(append([]any{}, args...), l.args...), limit-len(out))
		rows, err := s.roDB.QueryContext(ctx, q, a...)
		if err != nil {
			return nil, err
		}
		got, err := scanMediaRows(rows)
		rows.Close()
		if err != nil {
			return nil, err
		}
		out = append(out, got...)
	}
	return out, nil
}

// RequeueMediaText marks attachment results to be read again, once per key:
// recordings transcribed when only their start was read, and recordings left
// unsupported or too large before they could be read. Their text stays
// searchable until the new result replaces it. It returns how many it marked.
func (s *Store) RequeueMediaText(ctx context.Context, key string) (int64, error) {
	meta := "media_text_requeue:" + key
	if v, _ := s.GetMeta(ctx, meta); v != "" {
		return 0, nil
	}
	res, err := s.db.ExecContext(ctx, `UPDATE media_text SET requeue=1 WHERE source='attachment' AND (
		extractor LIKE 'whisper%'
		OR (status='unsupported' AND err IN ('video','too large')))`)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, s.SetMeta(ctx, meta, time.Now().UTC().Format(time.RFC3339))
}

// MediaTextProgress returns how far a long recording was read and the text so far.
func (s *Store) MediaTextProgress(ctx context.Context, id string) (offset int, text string, ok bool, err error) {
	err = s.roDB.QueryRowContext(ctx, `SELECT offset_s, text FROM media_text_progress WHERE id=?`, id).Scan(&offset, &text)
	if err == sql.ErrNoRows {
		return 0, "", false, nil
	}
	return offset, text, err == nil, err
}

// SaveMediaTextProgress records how far a long recording was read.
func (s *Store) SaveMediaTextProgress(ctx context.Context, id, chatID string, offset int, text string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO media_text_progress(id, chat_id, offset_s, text, updated_at) VALUES (?,?,?,?,?)
		ON CONFLICT(id) DO UPDATE SET offset_s=excluded.offset_s, text=excluded.text, updated_at=excluded.updated_at`,
		id, chatID, offset, text, time.Now().UTC().Format(time.RFC3339Nano))
	return err
}

// LinkCandidate is a message that links a document whose text is not yet
// recorded.
type LinkCandidate struct {
	EventID  string
	ChatID   string
	Platform string
	TS       time.Time
	Text     string
}

// MessagesWithLinks lists messages, newest first, whose text contains one of
// the given substrings (document hosts), older than before when before is set.
func (s *Store) MessagesWithLinks(ctx context.Context, hosts []string, before time.Time, limit int) ([]LinkCandidate, error) {
	if len(hosts) == 0 {
		return nil, nil
	}
	q := `SELECT id, chat_id, platform, ts, text FROM messages WHERE (`
	var args []any
	for i, h := range hosts {
		if i > 0 {
			q += ` OR `
		}
		q += `instr(text, ?) > 0`
		args = append(args, h)
	}
	q += `)`
	if !before.IsZero() {
		q += ` AND ts < ?`
		args = append(args, before.UTC().Format(time.RFC3339Nano))
	}
	q += ` ORDER BY ts DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.roDB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LinkCandidate
	for rows.Next() {
		var c LinkCandidate
		var ts string
		if err := rows.Scan(&c.EventID, &c.ChatID, &c.Platform, &ts, &c.Text); err != nil {
			return nil, err
		}
		c.TS, _ = time.Parse(time.RFC3339Nano, ts)
		out = append(out, c)
	}
	return out, rows.Err()
}

// MediaTextExists reports whether a result is recorded for id that needs no
// retry (anything but a failure that still has attempts left).
func (s *Store) MediaTextExists(ctx context.Context, id string, retryAfter time.Duration) (bool, error) {
	var status, updated string
	var attempts int
	err := s.roDB.QueryRowContext(ctx, `SELECT status, attempts, updated_at FROM media_text WHERE id=?`, id).Scan(&status, &attempts, &updated)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if status != TextFailed || attempts >= MaxExtractAttempts {
		return true, nil
	}
	t, _ := time.Parse(time.RFC3339Nano, updated)
	return time.Since(t) < retryAfter, nil
}

// MediaTextStats counts recorded results by source and status.
func (s *Store) MediaTextStats(ctx context.Context) (map[string]int, error) {
	rows, err := s.roDB.QueryContext(ctx, `SELECT source, status, count(*) FROM media_text GROUP BY source, status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var src, st string
		var n int
		if err := rows.Scan(&src, &st, &n); err != nil {
			return nil, err
		}
		out[src+"/"+st] = n
	}
	return out, rows.Err()
}

// MediaTextHit is a search match inside extracted text.
type MediaTextHit struct {
	ID        string
	Source    string
	EventID   string
	Name      string
	Ref       string
	Extractor string
	Snippet   string
	TS        time.Time
}

// Match converts a hit to the annotation carried on a search result.
func (h MediaTextHit) Match() *event.Match {
	m := &event.Match{In: h.Source, Name: h.Name, Extractor: h.Extractor, Snippet: h.Snippet}
	if h.Source == SourceLink {
		m.URL = h.Ref
	} else {
		m.MediaID = h.ID
	}
	return m
}

// SearchMediaText runs full-text search over extracted text, newest message
// first, with the same filters as Search. senders, when given, keeps only
// attachments of messages by those authors.
func (s *Store) SearchMediaText(ctx context.Context, query, platform string, senders []SenderRef, since time.Time, limit int) ([]MediaTextHit, error) {
	fts := ftsQuote(query)
	if fts == "" {
		return nil, nil
	}
	limit = clampSearchLimit(limit)
	q := `SELECT t.id, t.source, t.event_id, t.name, t.ref, t.extractor, t.msg_ts,
		snippet(media_fts, 0, '', '', '…', 24)
		FROM media_fts f JOIN media_text t ON t.rid = f.rowid`
	if len(senders) > 0 {
		q += ` JOIN messages m ON m.id = t.event_id`
	}
	q += ` WHERE media_fts MATCH ?`
	args := []any{fts}
	q, args = mediaTextFilters(q, args, platform, senders, since)
	q += fmt.Sprintf(` ORDER BY t.msg_ts DESC LIMIT %d`, limit)
	rows, err := s.roDB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []MediaTextHit
	for rows.Next() {
		var h MediaTextHit
		var ts string
		if err := rows.Scan(&h.ID, &h.Source, &h.EventID, &h.Name, &h.Ref, &h.Extractor, &ts, &h.Snippet); err != nil {
			return nil, err
		}
		h.TS, _ = time.Parse(time.RFC3339Nano, ts)
		out = append(out, h)
	}
	return out, rows.Err()
}

func mediaTextFilters(q string, args []any, platform string, senders []SenderRef, since time.Time) (string, []any) {
	if platform != "" {
		q += ` AND t.platform = ?`
		args = append(args, platform)
	}
	if len(senders) > 0 {
		clauses := make([]string, 0, len(senders))
		for _, sr := range senders {
			clauses = append(clauses, "(m.platform = ? AND m.sender_id = ?)")
			args = append(args, sr.Platform, sr.SenderID)
		}
		q += " AND (" + strings.Join(clauses, " OR ") + ")"
	}
	if !since.IsZero() {
		q += ` AND t.msg_ts >= ?`
		args = append(args, since.UTC().Format(time.RFC3339Nano))
	}
	return q, args
}

// GrepMediaText runs a regular expression over extracted text, newest first,
// with the same filters and scan cap as Grep.
func (s *Store) GrepMediaText(ctx context.Context, pattern, platform string, senders []SenderRef, since time.Time, limit int) ([]MediaTextHit, bool, error) {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, false, fmt.Errorf("%w: %v", ErrInvalidPattern, err)
	}
	q := `SELECT t.id, t.source, t.event_id, t.name, t.ref, t.extractor, t.msg_ts, t.text FROM media_text t`
	if len(senders) > 0 {
		q += ` JOIN messages m ON m.id = t.event_id`
	}
	q += ` WHERE t.status = 'done'`
	var args []any
	if fts, ok := trigramQuery(pattern); ok {
		// Only rows containing the literal strings the pattern requires.
		q += ` AND t.rid IN (SELECT rowid FROM media_trgm WHERE media_trgm MATCH ?)`
		args = append(args, fts)
	}
	q, args = mediaTextFilters(q, args, platform, senders, since)
	q += ` ORDER BY t.msg_ts DESC`
	rows, err := s.roDB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []MediaTextHit
	scanned := 0
	for rows.Next() {
		if scanned >= grepMaxScan {
			return out, true, nil
		}
		scanned++
		var h MediaTextHit
		var ts, text string
		if err := rows.Scan(&h.ID, &h.Source, &h.EventID, &h.Name, &h.Ref, &h.Extractor, &ts, &text); err != nil {
			return nil, false, err
		}
		loc := re.FindStringIndex(text)
		if loc == nil {
			continue
		}
		h.TS, _ = time.Parse(time.RFC3339Nano, ts)
		h.Snippet = snippetAround(text, loc[0], loc[1], 120)
		out = append(out, h)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, false, rows.Err()
}

// snippetAround cuts up to n bytes of context on each side of text[start:end],
// on rune boundaries, with whitespace collapsed.
func snippetAround(text string, start, end, n int) string {
	a := max(start-n, 0)
	for a > 0 && a < len(text) && !utf8RuneStart(text[a]) {
		a--
	}
	b := min(end+n, len(text))
	for b < len(text) && !utf8RuneStart(text[b]) {
		b++
	}
	s := strings.Join(strings.Fields(text[a:b]), " ")
	if a > 0 {
		s = "…" + s
	}
	if b < len(text) {
		s += "…"
	}
	return s
}

func utf8RuneStart(b byte) bool { return b&0xC0 != 0x80 }

// purgeMediaText removes the extracted text of a chat (PurgeChat).
func purgeMediaText(ctx context.Context, tx *sql.Tx, chatID string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM media_fts WHERE rowid IN (SELECT rid FROM media_text WHERE chat_id=?)`, chatID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM media_trgm WHERE rowid IN (SELECT rid FROM media_text WHERE chat_id=?)`, chatID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM media_text_progress WHERE chat_id=?`, chatID); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `DELETE FROM media_text WHERE chat_id=?`, chatID)
	return err
}
