package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"regexp/syntax"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// The grep index: FTS5 trigram tables over message text and extracted
// attachment text, so a regular expression over the whole archive reads only
// the rows that contain the literal strings it requires.
//
// messages_trgm is contentless (it stores no copy of the text) and keyed by
// messages.rowid. Triggers keep it in step with every write to messages,
// whichever code path makes it: an insert indexes the row, an update of text
// re-indexes it, a delete removes it. An INSERT OR REPLACE gives the message a
// new rowid; the old rowid's entry may stay behind, which is harmless because
// candidates are looked up in messages by rowid. Rows written before the index
// existed are indexed in the background (BuildGrepIndex); until that finishes,
// grep scans.
const grepIndexSchema = `
CREATE VIRTUAL TABLE IF NOT EXISTS messages_trgm USING fts5(
    text, content='', contentless_delete=1, tokenize='trigram'
);
CREATE TRIGGER IF NOT EXISTS messages_trgm_ins AFTER INSERT ON messages WHEN new.text != '' BEGIN
    INSERT INTO messages_trgm(rowid, text) VALUES (new.rowid, new.text);
END;
CREATE TRIGGER IF NOT EXISTS messages_trgm_del AFTER DELETE ON messages BEGIN
    DELETE FROM messages_trgm WHERE rowid = old.rowid;
END;
CREATE TRIGGER IF NOT EXISTS messages_trgm_upd AFTER UPDATE OF text ON messages BEGIN
    DELETE FROM messages_trgm WHERE rowid = old.rowid;
    INSERT INTO messages_trgm(rowid, text) SELECT new.rowid, new.text WHERE new.text != '';
END;
CREATE VIRTUAL TABLE IF NOT EXISTS media_trgm USING fts5(
    text, content='', contentless_delete=1, tokenize='trigram'
);
`

const (
	metaTrgmUpto   = "grep_index_upto"   // rows at or below this rowid predate the triggers
	metaTrgmCursor = "grep_index_cursor" // background build progress
	metaTrgmReady  = "grep_index_ready"
	metaMediaTrgm  = "grep_index_media"
)

// migrateGrepIndex creates the index and its triggers, and records which rows
// predate them. It runs in migrate, before anything else writes.
func (s *Store) migrateGrepIndex() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(grepIndexSchema); err != nil {
		return fmt.Errorf("grep index: %w", err)
	}
	var upto string
	err = tx.QueryRow(`SELECT value FROM meta WHERE key = ?`, metaTrgmUpto).Scan(&upto)
	if err == sql.ErrNoRows {
		var max int64
		if err := tx.QueryRow(`SELECT COALESCE(MAX(rowid), 0) FROM messages`).Scan(&max); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO meta(key, value) VALUES (?, ?), (?, '0')`, metaTrgmUpto, strconv.FormatInt(max, 10), metaTrgmCursor); err != nil {
			return err
		}
		if max == 0 {
			if _, err := tx.Exec(`INSERT INTO meta(key, value) VALUES (?, '1')`, metaTrgmReady); err != nil {
				return err
			}
		}
	} else if err != nil {
		return err
	}
	// Extracted text is small: index it all at once, the first time.
	var media string
	if err := tx.QueryRow(`SELECT value FROM meta WHERE key = ?`, metaMediaTrgm).Scan(&media); err == sql.ErrNoRows {
		if _, err := tx.Exec(`DELETE FROM media_trgm`); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO media_trgm(rowid, text) SELECT rid, text FROM media_text WHERE status = 'done'`); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO meta(key, value) VALUES (?, '1')`, metaMediaTrgm); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	return tx.Commit()
}

// GrepIndexState reports the build progress: rows indexed so far of those that
// predate the index, and whether grep uses it.
func (s *Store) GrepIndexState(ctx context.Context) (cursor, upto int64, ready bool) {
	get := func(k string) string { v, _ := s.GetMeta(ctx, k); return v }
	cursor, _ = strconv.ParseInt(get(metaTrgmCursor), 10, 64)
	upto, _ = strconv.ParseInt(get(metaTrgmUpto), 10, 64)
	return cursor, upto, get(metaTrgmReady) == "1"
}

// BuildGrepIndex indexes, in short batches, the messages written before the
// index existed, then marks it ready. It is resumable and leaves the writer
// free between batches. pause is the wait between batches.
func (s *Store) BuildGrepIndex(ctx context.Context, batch int, pause time.Duration) error {
	if batch <= 0 {
		batch = 2000
	}
	for {
		cursor, upto, ready := s.GrepIndexState(ctx)
		if ready {
			return nil
		}
		if cursor >= upto {
			return s.SetMeta(ctx, metaTrgmReady, "1")
		}
		end := min(cursor+int64(batch), upto)
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		// A row in the range that was updated since has an entry from the
		// trigger already: replace it rather than add a second.
		if _, err := tx.ExecContext(ctx, `DELETE FROM messages_trgm WHERE rowid > ? AND rowid <= ?`, cursor, end); err != nil {
			tx.Rollback()
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO messages_trgm(rowid, text) SELECT rowid, text FROM messages WHERE rowid > ? AND rowid <= ? AND text != ''`, cursor, end); err != nil {
			tx.Rollback()
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE meta SET value = ? WHERE key = ?`, strconv.FormatInt(end, 10), metaTrgmCursor); err != nil {
			tx.Rollback()
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pause):
		}
	}
}

// trigramQuery turns a regular expression into an FTS5 trigram query that
// every match must satisfy: the literal strings of three or more characters
// it requires, combined with AND and OR. ok is false when the expression
// requires no such string (\d{6}, .*), and then the index cannot help.
func trigramQuery(pattern string) (q string, ok bool) {
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return "", false
	}
	e := planRegexp(re)
	if e.any {
		return "", false
	}
	return e.fts(), true
}

// reqExpr is what a match must contain: any (nothing known), a literal, or an
// AND/OR of requirements.
type reqExpr struct {
	any  bool
	lit  string
	and  bool
	kids []reqExpr
}

var reqAny = reqExpr{any: true}

func reqLit(r []rune) reqExpr {
	if len(r) < 3 {
		return reqAny
	}
	return reqExpr{lit: string(r)}
}

func reqAnd(parts []reqExpr) reqExpr {
	var kids []reqExpr
	for _, p := range parts {
		if !p.any {
			kids = append(kids, p)
		}
	}
	switch len(kids) {
	case 0:
		return reqAny
	case 1:
		return kids[0]
	}
	return reqExpr{and: true, kids: kids}
}

func reqOr(parts []reqExpr) reqExpr {
	for _, p := range parts {
		if p.any {
			return reqAny
		}
	}
	if len(parts) == 1 {
		return parts[0]
	}
	return reqExpr{kids: parts}
}

func planRegexp(re *syntax.Regexp) reqExpr {
	switch re.Op {
	case syntax.OpLiteral:
		return reqLit(re.Rune)
	case syntax.OpCapture, syntax.OpPlus:
		return planRegexp(re.Sub[0])
	case syntax.OpRepeat:
		if re.Min >= 1 {
			return planRegexp(re.Sub[0])
		}
		return reqAny
	case syntax.OpConcat:
		var parts []reqExpr
		var run []rune
		for _, sub := range re.Sub {
			if sub.Op == syntax.OpLiteral {
				run = append(run, sub.Rune...)
				continue
			}
			parts = append(parts, reqLit(run))
			run = nil
			parts = append(parts, planRegexp(sub))
		}
		parts = append(parts, reqLit(run))
		return reqAnd(parts)
	case syntax.OpAlternate:
		parts := make([]reqExpr, len(re.Sub))
		for i, sub := range re.Sub {
			parts[i] = planRegexp(sub)
		}
		return reqOr(parts)
	}
	return reqAny
}

func (e reqExpr) fts() string {
	if e.lit != "" {
		return `"` + strings.ReplaceAll(e.lit, `"`, `""`) + `"`
	}
	parts := make([]string, len(e.kids))
	for i, k := range e.kids {
		parts[i] = k.fts()
	}
	if e.and {
		return "(" + strings.Join(parts, " AND ") + ")"
	}
	return "(" + strings.Join(parts, " OR ") + ")"
}

// grepCandidate is a row that may match, with what the filters need.
type grepHit struct {
	rowid int64
	ts    string
}

const (
	grepVerifyBatch = 500
	grepMaxMatches  = 50_000
	// grepScanBudget bounds a scan the index cannot narrow, in time as well as rows.
	grepScanBudget = 8 * time.Second
)

// grepIndexed is Grep through messages_trgm: it reads only rows containing
// the literal strings the pattern requires, verifies the pattern on each, and
// returns the newest matches.
func (s *Store) grepIndexed(ctx context.Context, re *regexp.Regexp, fts, platform string, senders []SenderRef, since time.Time, limit int) (GrepResult, error) {
	rows, err := s.roDB.QueryContext(ctx, `SELECT rowid FROM messages_trgm WHERE messages_trgm MATCH ? ORDER BY rowid DESC LIMIT ?`, fts, grepMaxScan+1)
	if err != nil {
		return GrepResult{}, err
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return GrepResult{}, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return GrepResult{}, err
	}
	res := GrepResult{}
	if len(ids) > grepMaxScan {
		ids, res.Truncated = ids[:grepMaxScan], true
	}
	f := newGrepFilter(re, platform, senders, since)
	var hits []grepHit
	for i := 0; i < len(ids); i += grepVerifyBatch {
		chunk := ids[i:min(i+grepVerifyBatch, len(ids))]
		q := `SELECT rowid, ts, platform, sender_id, text FROM messages WHERE rowid IN (` + strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",") + `)`
		args := make([]any, len(chunk))
		for j, id := range chunk {
			args[j] = id
		}
		n, err := f.scan(ctx, s.roDB, q, args, &hits)
		if err != nil {
			return res, err
		}
		res.Scanned += n
		if len(hits) >= grepMaxMatches {
			res.Truncated = true
			break
		}
	}
	return s.grepFinish(ctx, res, hits, limit)
}

// grepScan is Grep without the index: newest rows first by rowid (no sort of
// the whole table), bounded in rows and time.
func (s *Store) grepScan(ctx context.Context, re *regexp.Regexp, platform string, senders []SenderRef, since time.Time, limit int) (GrepResult, error) {
	q := `SELECT rowid, ts, platform, sender_id, text FROM messages`
	var args []any
	if platform != "" {
		q += ` WHERE platform = ?`
		args = append(args, platform)
	}
	q += ` ORDER BY rowid DESC LIMIT ?`
	args = append(args, grepMaxScan+1)
	f := newGrepFilter(re, platform, senders, since)
	f.deadline = time.Now().Add(grepScanBudget)
	var hits []grepHit
	res := GrepResult{}
	n, err := f.scan(ctx, s.roDB, q, args, &hits)
	res.Scanned = n
	if err != nil {
		return res, err
	}
	res.Truncated = n > grepMaxScan || f.stopped
	if res.Scanned > grepMaxScan {
		res.Scanned = grepMaxScan
	}
	return s.grepFinish(ctx, res, hits, limit)
}

// grepFinish orders matches newest first and loads the first limit.
func (s *Store) grepFinish(ctx context.Context, res GrepResult, hits []grepHit, limit int) (GrepResult, error) {
	sort.Slice(hits, func(i, j int) bool { return hits[i].ts > hits[j].ts })
	if limit > 0 && len(hits) > limit {
		hits = hits[:limit]
	}
	for _, h := range hits {
		var body []byte
		if err := s.roDB.QueryRowContext(ctx, `SELECT body FROM messages WHERE rowid = ?`, h.rowid).Scan(&body); err != nil {
			continue
		}
		var m event.Message
		if json.Unmarshal(body, &m) == nil {
			res.Matches = append(res.Matches, m)
		}
	}
	return res, nil
}

type grepFilter struct {
	re       *regexp.Regexp
	platform string
	senders  map[SenderRef]bool
	since    string
	deadline time.Time
	stopped  bool
}

func newGrepFilter(re *regexp.Regexp, platform string, senders []SenderRef, since time.Time) *grepFilter {
	f := &grepFilter{re: re, platform: platform}
	if len(senders) > 0 {
		f.senders = map[SenderRef]bool{}
		for _, s := range senders {
			f.senders[s] = true
		}
	}
	if !since.IsZero() {
		f.since = since.UTC().Format(time.RFC3339Nano)
	}
	return f
}

// scan reads (rowid, ts, platform, sender_id, text) rows and keeps those that
// pass the filters and match. It returns how many rows it read.
func (f *grepFilter) scan(ctx context.Context, db *sql.DB, q string, args []any, hits *[]grepHit) (int, error) {
	rows, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		n++
		if !f.deadline.IsZero() && n%1000 == 0 && time.Now().After(f.deadline) {
			f.stopped = true
			break
		}
		var h grepHit
		var platform, sender, text string
		if err := rows.Scan(&h.rowid, &h.ts, &platform, &sender, &text); err != nil {
			return n, err
		}
		if f.platform != "" && platform != f.platform || f.since != "" && h.ts < f.since {
			continue
		}
		if f.senders != nil && !f.senders[SenderRef{Platform: platform, SenderID: sender}] {
			continue
		}
		if !f.re.MatchString(text) {
			continue
		}
		*hits = append(*hits, h)
		if len(*hits) >= grepMaxMatches {
			break
		}
	}
	return n, rows.Err()
}
