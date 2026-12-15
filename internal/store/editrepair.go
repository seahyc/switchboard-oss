package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// Repair for Telegram edits that were applied to the wrong message.
//
// Until the connector was fixed (see telegram.asEdit), an edit of a Telegram
// message that was a reply was applied to the message it replied to. The parent
// row took the reply's text, attachments, UI, raw payload and edited_ts, and the
// reply kept its content from before the edit.
//
// The log still holds what is needed to undo that. Each misdirected edit was
// logged with target_id equal to reply_to, which no real edit can have (a message
// does not reply to itself), and its raw payload names the message it belongs to.
// The parent's own payload is logged under the parent's id, and so are the
// parent's own edits. So for every message the bug touched, on either side, the
// repair works out the message's true final state from the log alone and writes
// it if the row differs:
//
//   - its own edits are the edits logged for it that are not misdirected, plus the
//     misdirected edits whose raw payload names it;
//   - the newest of those (by edit time, then by arrival) gives its content;
//   - with no edit of its own, its logged original payload gives its content.
//
// The log is not rewritten. It stays the record of what arrived, so the repair can
// be run again, checked, or improved later. Nothing here goes through the ingest
// pipeline, so no subscriber, webhook or worker sees these rows as new messages.

// Outcomes of the repair for one message.
const (
	// EditRepairRestored: a parent row got its own content back.
	EditRepairRestored = "restored"
	// EditRepairEditApplied: a reply row got the edit that was meant for it.
	EditRepairEditApplied = "edit_applied"
	// EditRepairInserted: a reply had no row at all; one was made from its edit.
	EditRepairInserted = "inserted"
	// EditRepairReplaced: a row the bug made up under the parent's id (the parent
	// was not in the archive when the edit came) was replaced with the parent's
	// own content, which the log does hold.
	EditRepairReplaced = "replaced"
	// EditRepairRemoved: a row the bug made up under the parent's id was removed,
	// because the archive never held that parent. A later backfill can add it.
	EditRepairRemoved = "removed"
	// EditRepairUnchanged: the row is already right.
	EditRepairUnchanged = "unchanged"
	// EditRepairDeleted: the message is deleted; it stays as it is.
	EditRepairDeleted = "deleted"
	// EditRepairUnrecoverable: the log holds nothing of the message's own to
	// restore from. The row is left alone.
	EditRepairUnrecoverable = "unrecoverable"
)

// editRepairBatch is how many messages one transaction repairs. A batch commits
// or rolls back as a whole, and an interrupted run is finished by running again.
// It is a variable so tests can make a run span several batches.
var editRepairBatch = 200

// editRepairSampleText is the rune budget for text in a sample.
const editRepairSampleText = 80

// EditRepairOptions selects what RepairTelegramEdits does.
type EditRepairOptions struct {
	// ChatID limits the repair to one chat. Empty means every Telegram chat.
	ChatID string `json:"chat_id,omitempty"`
	// Apply writes the repair. Without it the run only reports.
	Apply bool `json:"apply,omitempty"`
	// Samples is how many before/after samples to return.
	Samples int `json:"samples,omitempty"`
	// Redact leaves message text out of the samples; lengths stay.
	Redact bool `json:"redact,omitempty"`
}

// EditRepairChat is the per-chat part of a report.
type EditRepairChat struct {
	ChatID string `json:"chat_id"`
	// MisdirectedEvents counts logged edits in this chat that were applied to a parent.
	MisdirectedEvents int `json:"misdirected_events"`
	// Parents counts messages that received someone else's edit.
	Parents int `json:"parents"`
	// Replies counts messages whose edits went to their parent.
	Replies int `json:"replies"`
	// Outcomes counts messages by what the repair does to them.
	Outcomes map[string]int `json:"outcomes"`
}

// EditRepairSide describes a row before or after the repair.
type EditRepairSide struct {
	Exists      bool   `json:"exists"`
	Text        string `json:"text,omitempty"`
	TextLen     int    `json:"text_len"`
	EditedTS    string `json:"edited_ts,omitempty"`
	Attachments int    `json:"attachments"`
}

// EditRepairSample is one message with its row before and after.
type EditRepairSample struct {
	ID      string         `json:"id"`
	Role    string         `json:"role"` // parent | reply | parent+reply
	Outcome string         `json:"outcome"`
	Before  EditRepairSide `json:"before"`
	After   EditRepairSide `json:"after"`
}

// EditRepairReport is what RepairTelegramEdits found and did.
type EditRepairReport struct {
	// Applied is true when the changes were written, false for a dry run.
	Applied bool `json:"applied"`
	// MisdirectedEvents counts logged edits that were applied to a parent.
	MisdirectedEvents int `json:"misdirected_events"`
	// OwnerUnknown counts misdirected edits whose raw payload does not name the
	// message they belong to. Their parent is still restored; the edit itself
	// cannot be given back to its message from the log.
	OwnerUnknown int `json:"owner_unknown"`
	// Messages counts distinct messages involved, parents and replies together.
	Messages int `json:"messages"`
	// Changes counts rows written, or rows a dry run would write.
	Changes int `json:"changes"`
	// TextChanges counts the changes that alter what a reader sees as the
	// message text. The rest change attachments, the raw payload or the edit time.
	TextChanges int `json:"text_changes"`
	// SkippedOtherChat counts parents outside ChatID that a one-chat run left for
	// a run on their own chat.
	SkippedOtherChat int                `json:"skipped_other_chat,omitempty"`
	Outcomes         map[string]int     `json:"outcomes"`
	Chats            []EditRepairChat   `json:"chats"`
	Samples          []EditRepairSample `json:"samples,omitempty"`
	ElapsedMs        int64              `json:"elapsed_ms"`
}

// ErrReadOnlyStore is returned when a write is asked of a store opened read-only.
var ErrReadOnlyStore = errors.New("store is open read-only")

// OpenReadOnly opens an existing database for reading only. It takes no lease and
// changes nothing, so it is safe next to a running daemon. A dry run uses it.
func OpenReadOnly(path string) (*Store, error) {
	if path == "" || path == ":memory:" {
		return nil, fmt.Errorf("open read-only: a database file is required")
	}
	dsn := "file:" + path + "?mode=ro&_pragma=query_only(1)&_pragma=busy_timeout(5000)&_pragma=cache_size(-16384)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite (ro): %w", err)
	}
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("open sqlite (ro): %w", err)
	}
	db.SetMaxOpenConns(4)
	st := &Store{db: db, roDB: db, readOnly: true}
	// A database from before compressed storage has no dictionaries to load.
	if st.dict, err = loadDicts(db); err != nil && !strings.Contains(err.Error(), "no such table") {
		db.Close()
		return nil, err
	}
	trackDB(db, true)
	return st, nil
}

// querier is the read side shared by *sql.DB and *sql.Tx.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// loggedEdit is one edit event in the log, reduced to what ordering needs.
type loggedEdit struct {
	seq     int64
	version time.Time
}

// newer reports whether a is a later state of a message than b: a later edit
// time, or the same edit time and a later arrival. Telegram's edit time has
// one-second resolution and a streamed answer is edited several times a second,
// so arrival order decides between edits of the same second.
func (a loggedEdit) newer(b loggedEdit) bool {
	if !a.version.Equal(b.version) {
		return a.version.After(b.version)
	}
	return a.seq > b.seq
}

// telegramChatOfID returns the chat id inside a Telegram message id, which is the
// chat id followed by ":" and the message number.
func telegramChatOfID(id string) string {
	if i := strings.LastIndexByte(id, ':'); i > 0 {
		return id[:i]
	}
	return id
}

// telegramMsgNumber returns the message number at the end of a Telegram message id.
func telegramMsgNumber(id string) (int64, bool) {
	i := strings.LastIndexByte(id, ':')
	if i < 0 {
		return 0, false
	}
	n, err := strconv.ParseInt(id[i+1:], 10, 64)
	return n, err == nil
}

// misdirectedOwner classifies a logged Telegram edit. An edit is misdirected when
// its target is also its reply parent, unless its raw payload says it really is
// the target. For a misdirected edit it returns the id of the message the edit
// belongs to, or "" when the raw payload does not name one.
func misdirectedOwner(chatID, target, replyTo string, rawID sql.NullInt64) (misdirected bool, owner string) {
	if target == "" || target != replyTo {
		return false, ""
	}
	if !rawID.Valid {
		return true, ""
	}
	if n, ok := telegramMsgNumber(target); ok && n == rawID.Int64 {
		return false, ""
	}
	return true, chatID + ":" + strconv.FormatInt(rawID.Int64, 10)
}

// editScanColumns are the fields read from a logged edit without loading its body.
// sb_body reads a logged body whether or not it is compressed (compress.go).
const editScanColumns = `seq, id, chat_id,
	COALESCE(json_extract(sb_body(body, body_z),'$.target_id'),''),
	COALESCE(json_extract(sb_body(body, body_z),'$.reply_to'),''),
	CASE WHEN json_type(sb_body(body, body_z),'$.raw.ID')='integer' THEN json_extract(sb_body(body, body_z),'$.raw.ID') END,
	COALESCE(json_extract(sb_body(body, body_z),'$.edited_ts'), json_extract(sb_body(body, body_z),'$.ts'), ts)`

type scannedEdit struct {
	seq     int64
	id      string
	chatID  string
	target  string
	replyTo string
	rawID   sql.NullInt64
	version time.Time
}

func scanEdit(rows *sql.Rows) (scannedEdit, error) {
	var e scannedEdit
	var version string
	if err := rows.Scan(&e.seq, &e.id, &e.chatID, &e.target, &e.replyTo, &e.rawID, &version); err != nil {
		return e, err
	}
	e.version, _ = time.Parse(time.RFC3339Nano, version)
	return e, nil
}

// editRepairWork is what the log says was misdirected.
type editRepairWork struct {
	events       int
	ownerUnknown int
	// moved lists, for each message, its own edits that were applied to its parent.
	moved map[string][]loggedEdit
	// parents holds every message that received someone else's edit.
	parents map[string]bool
	// eventsByChat counts misdirected edits per chat.
	eventsByChat map[string]int
}

// findMisdirectedEdits reads the log for Telegram edits that were applied to
// their reply parent.
func findMisdirectedEdits(ctx context.Context, q querier, chatID string) (editRepairWork, error) {
	w := editRepairWork{moved: map[string][]loggedEdit{}, parents: map[string]bool{}, eventsByChat: map[string]int{}}
	// The id range walks only Telegram ids on the unique index, and the ":edit:"
	// test runs on the index too, so bodies are read for edit events alone.
	query := `SELECT ` + editScanColumns + ` FROM event_log
		WHERE id >= 'telegram:' AND id < 'telegram:~' AND instr(id, ':edit:') > 0
		  AND platform = 'telegram'
		  AND json_extract(sb_body(body, body_z),'$.target_id') = json_extract(sb_body(body, body_z),'$.reply_to')`
	args := []any{}
	if chatID != "" {
		query += ` AND chat_id = ?`
		args = append(args, chatID)
	}
	rows, err := q.QueryContext(ctx, query+` ORDER BY seq`, args...)
	if err != nil {
		return w, fmt.Errorf("edit repair: scan log: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		e, err := scanEdit(rows)
		if err != nil {
			return w, fmt.Errorf("edit repair: scan log: %w", err)
		}
		misdirected, owner := misdirectedOwner(e.chatID, e.target, e.replyTo, e.rawID)
		if !misdirected {
			continue
		}
		w.events++
		w.eventsByChat[e.chatID]++
		w.parents[e.target] = true
		if owner == "" {
			w.ownerUnknown++
			continue
		}
		w.moved[owner] = append(w.moved[owner], loggedEdit{seq: e.seq, version: e.version})
	}
	return w, rows.Err()
}

// editRepairPlan is the repair worked out for one message.
type editRepairPlan struct {
	id      string
	parent  bool
	reply   bool
	outcome string

	// The row as it is now.
	curExists bool
	curText   string
	curEdited sql.NullString
	curBody   string
	curRawZ   []byte

	// What to write. full writes the whole row (a new row, or one that replaces
	// a made-up row); otherwise only text, edited_ts and body change.
	write  bool
	remove bool
	full   bool
	msg    event.Message
	body   []byte
	rawZ   any // messages.raw_z: the raw payload when it is not logged under id

	// The message_versions row the message should have (nil = none), and whether
	// the current one differs.
	version      *loggedEdit
	fixVersion   bool
	curHasRow    bool
	insertedChat bool
}

func (p editRepairPlan) role() string {
	switch {
	case p.parent && p.reply:
		return "parent+reply"
	case p.parent:
		return "parent"
	}
	return "reply"
}

func (p editRepairPlan) changes() bool { return p.write || p.remove || p.fixVersion }

// planEditRepair works out the true state of one message from the log and
// compares it with its row. moved are the message's own edits that were applied
// to its parent.
func planEditRepair(ctx context.Context, q querier, dict uint32, id string, isParent bool, moved []loggedEdit) (editRepairPlan, error) {
	p := editRepairPlan{id: id, parent: isParent, reply: len(moved) > 0}

	// The row as it is.
	var curReplyTo string
	var curDeleted int
	err := q.QueryRowContext(ctx, `SELECT text, reply_to, deleted, edited_ts, body, raw_z FROM messages WHERE id=?`, id).
		Scan(&p.curText, &curReplyTo, &curDeleted, &p.curEdited, &p.curBody, &p.curRawZ)
	switch {
	case err == nil:
		p.curExists = true
	case errors.Is(err, sql.ErrNoRows):
	default:
		return p, fmt.Errorf("edit repair %s: read row: %w", id, err)
	}
	var curVersion string
	var versionDeleted int
	err = q.QueryRowContext(ctx, `SELECT version_ts, deleted FROM message_versions WHERE id=?`, id).Scan(&curVersion, &versionDeleted)
	switch {
	case err == nil:
		p.curHasRow = true
	case errors.Is(err, sql.ErrNoRows):
	default:
		return p, fmt.Errorf("edit repair %s: read version: %w", id, err)
	}

	// What the log holds for this message: its original payload under its own id,
	// and under "<id>:" its edits, any deletion, and the edits of its replies that
	// were misdirected to it.
	var origSeq sql.NullInt64
	err = q.QueryRowContext(ctx, `SELECT seq FROM event_log WHERE id=?`, id).Scan(&origSeq)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return p, fmt.Errorf("edit repair %s: read log: %w", id, err)
	}
	rows, err := q.QueryContext(ctx, `SELECT `+editScanColumns+` FROM event_log WHERE id >= ? AND id < ?`, id+":", id+";")
	if err != nil {
		return p, fmt.Errorf("edit repair %s: read log: %w", id, err)
	}
	var final *loggedEdit
	consider := func(e loggedEdit) {
		if final == nil || e.newer(*final) {
			c := e
			final = &c
		}
	}
	deleteLogged := false
	for rows.Next() {
		e, err := scanEdit(rows)
		if err != nil {
			rows.Close()
			return p, fmt.Errorf("edit repair %s: read log: %w", id, err)
		}
		switch {
		case e.id == id+":delete":
			deleteLogged = true
		case strings.HasPrefix(e.id, id+":edit:") && e.target == id:
			if misdirected, _ := misdirectedOwner(e.chatID, e.target, e.replyTo, e.rawID); !misdirected {
				consider(loggedEdit{seq: e.seq, version: e.version})
			}
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return p, fmt.Errorf("edit repair %s: read log: %w", id, err)
	}
	for _, e := range moved {
		consider(e)
	}

	// A deleted message stays deleted and blank, whatever was edited before.
	if curDeleted != 0 || versionDeleted != 0 || deleteLogged {
		p.outcome = EditRepairDeleted
		return p, nil
	}

	// A row whose reply_to is its own id was made up by the bug: the parent was
	// not in the archive, so the misdirected edit became a row under the parent's
	// id with the reply's sender, time and content.
	madeUp := p.curExists && curReplyTo == id

	if final == nil && !origSeq.Valid {
		switch {
		case madeUp:
			p.outcome = EditRepairRemoved
			p.remove = true
			p.fixVersion = p.curHasRow
		case p.curExists:
			p.outcome = EditRepairUnrecoverable
		default:
			p.outcome = EditRepairUnchanged
		}
		return p, nil
	}

	// The content to show: the newest edit of the message's own, else its original.
	var source event.Message
	sourceSeq := origSeq.Int64
	if final != nil {
		sourceSeq = final.seq
	}
	if err := loadLoggedEvent(ctx, q, sourceSeq, &source); err != nil {
		return p, fmt.Errorf("edit repair %s: %w", id, err)
	}

	// The row to put the content in: the row as it is when it is the message's
	// own (the bug changed only the fields an edit changes), else the original
	// payload, else the edit itself, as an edit that arrives before its original
	// is stored.
	var base event.Message
	switch {
	case p.curExists && !madeUp:
		if err := json.Unmarshal([]byte(p.curBody), &base); err != nil {
			return p, fmt.Errorf("edit repair %s: decode row: %w", id, err)
		}
	case origSeq.Valid:
		p.full = true
		if final == nil {
			base = source
		} else if err := loadLoggedEvent(ctx, q, origSeq.Int64, &base); err != nil {
			return p, fmt.Errorf("edit repair %s: %w", id, err)
		}
	default:
		p.full = true
		base = source
		base.Kind = event.KindEdit
	}
	base.ID = id
	base.TargetID = ""
	base.Text = source.Text
	base.Attachments = source.Attachments
	base.UI = source.UI
	base.Raw = source.Raw
	base.EditedTS = nil
	if final != nil {
		edited := final.version.UTC()
		base.EditedTS = &edited
		p.version = final
	}
	p.msg = base

	// Same storage rule as projectLifecycle: the body never keeps the raw
	// payload, and raw_z keeps it when it is not the one logged under id.
	if p.body, err = stripRaw(base); err != nil {
		return p, fmt.Errorf("edit repair %s: encode row: %w", id, err)
	}
	var wantRaw []byte
	if source.ID != id && hasRaw(base.Raw) {
		wantRaw = base.Raw
		if p.rawZ, err = z(dict, base.Raw); err != nil {
			return p, fmt.Errorf("edit repair %s: %w", id, err)
		}
	}
	var curRaw []byte
	if len(p.curRawZ) > 0 {
		if curRaw, err = unz(p.curRawZ); err != nil {
			return p, fmt.Errorf("edit repair %s: %w", id, err)
		}
	}

	// Does the version row match?
	switch {
	case p.version == nil:
		p.fixVersion = p.curHasRow
	case !p.curHasRow:
		p.fixVersion = true
	default:
		old, perr := time.Parse(time.RFC3339Nano, curVersion)
		p.fixVersion = perr != nil || !old.Equal(p.version.version)
	}

	wantEdited := sql.NullString{}
	if base.EditedTS != nil {
		wantEdited = sql.NullString{String: base.EditedTS.Format(time.RFC3339Nano), Valid: true}
	}
	same := p.curExists && !madeUp && p.curText == base.Text && p.curEdited == wantEdited && p.curBody == string(p.body) && bytes.Equal(curRaw, wantRaw)
	switch {
	case same:
		p.outcome = EditRepairUnchanged
		p.full = false
	case !p.curExists:
		p.outcome, p.write, p.insertedChat = EditRepairInserted, true, true
	case madeUp:
		p.outcome, p.write = EditRepairReplaced, true
	case p.reply:
		p.outcome, p.write = EditRepairEditApplied, true
	default:
		p.outcome, p.write = EditRepairRestored, true
	}
	return p, nil
}

func loadLoggedEvent(ctx context.Context, q querier, seq int64, into *event.Message) error {
	var body string
	var bodyZ []byte
	if err := q.QueryRowContext(ctx, `SELECT body, body_z FROM event_log WHERE seq=?`, seq).Scan(&body, &bodyZ); err != nil {
		return fmt.Errorf("read logged event: %w", err)
	}
	b, err := logBody(body, bodyZ)
	if err != nil {
		return fmt.Errorf("read logged event: %w", err)
	}
	if err := json.Unmarshal(b, into); err != nil {
		return fmt.Errorf("decode logged event: %w", err)
	}
	return nil
}

// applyEditRepair writes one plan inside tx, keeping full-text search and the
// version row in step with the message row.
func applyEditRepair(ctx context.Context, tx *sql.Tx, p editRepairPlan, selfIDs map[string]bool) error {
	if err := recordCurrentRevision(ctx, tx, p.id); err != nil {
		return fmt.Errorf("edit repair %s: preserve previous revision: %w", p.id, err)
	}
	switch {
	case p.remove:
		if p.curText != "" {
			if err := deleteFTS(ctx, tx, p.id); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM messages WHERE id=?`, p.id); err != nil {
			return fmt.Errorf("edit repair %s: remove row: %w", p.id, err)
		}
	case p.write && p.full:
		// A message with no text has no full-text row to remove.
		if err := projectMessage(ctx, tx, p.msg, p.body, p.rawZ, selfIDs, p.curExists && p.curText != ""); err != nil {
			return fmt.Errorf("edit repair %s: %w", p.id, err)
		}
		if p.insertedChat {
			if err := projectChat(ctx, tx, p.msg); err != nil {
				return fmt.Errorf("edit repair %s: %w", p.id, err)
			}
		}
	case p.write:
		// The row is the message's own: change only what an edit changes, so
		// columns filled in later (sender names, self mentions) are kept.
		var edited any
		if p.msg.EditedTS != nil {
			edited = p.msg.EditedTS.Format(time.RFC3339Nano)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE messages SET text=?, edited_ts=?, body=?, raw_z=? WHERE id=?`,
			p.msg.Text, edited, string(p.body), p.rawZ, p.id); err != nil {
			return fmt.Errorf("edit repair %s: update row: %w", p.id, err)
		}
		if p.msg.Text != p.curText {
			if err := reindexMessageText(ctx, tx, p.id, p.curText != ""); err != nil {
				return fmt.Errorf("edit repair %s: %w", p.id, err)
			}
		}
	}
	if p.remove || p.write {
		var seq int64
		if p.version != nil {
			seq = p.version.seq
		}
		if p.remove {
			removed := p.msg
			removed.Deleted = true
			removed.Text = ""
			if err := recordRevision(ctx, tx, p.id, revisionTime(removed), seq, removed); err != nil {
				return fmt.Errorf("edit repair %s: record deleted revision: %w", p.id, err)
			}
		} else if err := recordRevision(ctx, tx, p.id, revisionTime(p.msg), seq, p.msg); err != nil {
			return fmt.Errorf("edit repair %s: record restored revision: %w", p.id, err)
		}
	}
	if !p.fixVersion {
		return nil
	}
	if p.version == nil || p.remove {
		if _, err := tx.ExecContext(ctx, `DELETE FROM message_versions WHERE id=?`, p.id); err != nil {
			return fmt.Errorf("edit repair %s: clear version: %w", p.id, err)
		}
		return nil
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO message_versions(id,version_ts,deleted) VALUES(?,?,0)
		ON CONFLICT(id) DO UPDATE SET version_ts=excluded.version_ts,deleted=0`,
		p.id, p.version.version.UTC().Format(time.RFC3339Nano)); err != nil {
		return fmt.Errorf("edit repair %s: set version: %w", p.id, err)
	}
	return nil
}

// reindexMessageText makes the full-text row of a message match its text column.
// hadText says whether the message had text, and so a full-text row, before.
func reindexMessageText(ctx context.Context, tx *sql.Tx, id string, hadText bool) error {
	if hadText {
		if err := deleteFTS(ctx, tx, id); err != nil {
			return err
		}
	}
	var text, chatID, platform, senderName, ts string
	if err := tx.QueryRowContext(ctx, `SELECT text, chat_id, platform, sender_name, ts FROM messages WHERE id=?`, id).
		Scan(&text, &chatID, &platform, &senderName, &ts); err != nil {
		return fmt.Errorf("fts reindex: %w", err)
	}
	if text == "" {
		return nil
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO messages_fts(text, id, chat_id, platform, sender_name) VALUES (?,?,?,?,?)`,
		text, id, chatID, platform, senderName)
	if err != nil {
		return fmt.Errorf("fts insert: %w", err)
	}
	rowid, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("fts rowid: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO fts_meta(fts_rowid, id, ts, platform) VALUES (?,?,?,?)`, rowid, id, ts, platform); err != nil {
		return fmt.Errorf("fts meta: %w", err)
	}
	return nil
}

// refreshChatSummary recounts a chat and re-reads its preview, as an edit or a
// deletion does.
func refreshChatSummary(ctx context.Context, tx *sql.Tx, chatID string) error {
	_, err := tx.ExecContext(ctx, `UPDATE chats SET
   msg_count=(SELECT COUNT(*) FROM messages WHERE chat_id=? AND deleted=0),
   last_text=COALESCE((SELECT text FROM messages WHERE chat_id=? AND deleted=0 ORDER BY ts DESC LIMIT 1),'')
   WHERE chat_id=?`, chatID, chatID, chatID)
	if err != nil {
		return fmt.Errorf("edit repair: refresh chat: %w", err)
	}
	return nil
}

func sampleSide(exists bool, text string, edited string, attachments int, redact bool) EditRepairSide {
	side := EditRepairSide{Exists: exists, TextLen: utf8.RuneCountInString(text), EditedTS: edited, Attachments: attachments}
	if !redact {
		side.Text = truncateSampleText(text)
	}
	return side
}

func truncateSampleText(s string) string {
	count := 0
	for i := range s {
		if count == editRepairSampleText {
			return s[:i] + "…"
		}
		count++
	}
	return s
}

func (p editRepairPlan) sample(redact bool) EditRepairSample {
	s := EditRepairSample{ID: p.id, Role: p.role(), Outcome: p.outcome}
	if p.curExists {
		var cur struct {
			Attachments []json.RawMessage `json:"attachments"`
		}
		_ = json.Unmarshal([]byte(p.curBody), &cur)
		s.Before = sampleSide(true, p.curText, p.curEdited.String, len(cur.Attachments), redact)
	}
	if p.write {
		edited := ""
		if p.msg.EditedTS != nil {
			edited = p.msg.EditedTS.Format(time.RFC3339Nano)
		}
		s.After = sampleSide(true, p.msg.Text, edited, len(p.msg.Attachments), redact)
	} else if !p.remove {
		s.After = s.Before
	}
	return s
}

// RepairTelegramEdits finds Telegram edits that were applied to the message they
// replied to and puts both messages right: the parent gets its own content back
// and the reply gets its edit. It works from the log alone, so it needs no
// connection to Telegram and tells nobody: no event is emitted and nothing is
// sent.
//
// Without opts.Apply it only reports. With it, messages are repaired in batches,
// one transaction each; a run that stops part way is finished by running again,
// and a second run after a full one changes nothing.
func (s *Store) RepairTelegramEdits(ctx context.Context, opts EditRepairOptions) (EditRepairReport, error) {
	start := time.Now()
	rep := EditRepairReport{Outcomes: map[string]int{}, Chats: []EditRepairChat{}}
	if opts.Apply && s.readOnly {
		return rep, ErrReadOnlyStore
	}
	work, err := findMisdirectedEdits(ctx, s.roDB, opts.ChatID)
	if err != nil {
		return rep, err
	}
	rep.MisdirectedEvents = work.events
	rep.OwnerUnknown = work.ownerUnknown

	chats := map[string]*EditRepairChat{}
	chat := func(id string) *EditRepairChat {
		c := chats[id]
		if c == nil {
			c = &EditRepairChat{ChatID: id, Outcomes: map[string]int{}}
			chats[id] = c
		}
		return c
	}
	for id, n := range work.eventsByChat {
		chat(id).MisdirectedEvents = n
	}

	seen := map[string]bool{}
	var ids []string
	add := func(id string) {
		if seen[id] {
			return
		}
		seen[id] = true
		// A one-chat run saw only that chat's events, so it cannot know every edit
		// of a parent in another chat. Leave such a parent to a run on its chat.
		if opts.ChatID != "" && telegramChatOfID(id) != opts.ChatID {
			rep.SkippedOtherChat++
			return
		}
		ids = append(ids, id)
	}
	for id := range work.parents {
		add(id)
	}
	for id := range work.moved {
		add(id)
	}
	sort.Strings(ids)
	rep.Messages = len(ids)

	var selfIDs map[string]bool
	if opts.Apply {
		self, err := s.SelfSenderIDs(ctx)
		if err != nil {
			return rep, fmt.Errorf("edit repair: self ids: %w", err)
		}
		selfIDs = make(map[string]bool, len(self))
		for _, id := range self {
			selfIDs[id] = true
		}
	}

	perOutcome := map[string]int{}
	sampleCap := (opts.Samples + 2) / 3
	tally := func(p editRepairPlan) {
		c := chat(telegramChatOfID(p.id))
		if p.parent {
			c.Parents++
		}
		if p.reply {
			c.Replies++
		}
		c.Outcomes[p.outcome]++
		rep.Outcomes[p.outcome]++
		if !p.changes() {
			return
		}
		rep.Changes++
		if p.remove || (p.write && (!p.curExists || p.msg.Text != p.curText)) {
			rep.TextChanges++
		}
		// Spread the samples over the kinds of change instead of taking the first few.
		if len(rep.Samples) < opts.Samples && perOutcome[p.outcome] < sampleCap {
			perOutcome[p.outcome]++
			rep.Samples = append(rep.Samples, p.sample(opts.Redact))
		}
	}

	for from := 0; from < len(ids); from += editRepairBatch {
		if err := ctx.Err(); err != nil {
			return rep, err
		}
		batch := ids[from:min(from+editRepairBatch, len(ids))]
		plans, err := s.repairEditBatch(ctx, batch, work, opts.Apply, selfIDs)
		if err != nil {
			return rep, err
		}
		for _, p := range plans {
			tally(p)
		}
	}

	for _, c := range chats {
		rep.Chats = append(rep.Chats, *c)
	}
	sort.Slice(rep.Chats, func(i, j int) bool {
		if rep.Chats[i].MisdirectedEvents != rep.Chats[j].MisdirectedEvents {
			return rep.Chats[i].MisdirectedEvents > rep.Chats[j].MisdirectedEvents
		}
		return rep.Chats[i].ChatID < rep.Chats[j].ChatID
	})
	rep.Applied = opts.Apply
	rep.ElapsedMs = time.Since(start).Milliseconds()
	return rep, nil
}

// repairEditBatch plans one batch and, when apply is set, writes it in a single
// transaction. Planning reads inside that transaction, so each plan is made from
// the rows it then changes, with any edit that arrived a moment ago included.
func (s *Store) repairEditBatch(ctx context.Context, ids []string, work editRepairWork, apply bool, selfIDs map[string]bool) ([]editRepairPlan, error) {
	plans := make([]editRepairPlan, 0, len(ids))
	if !apply {
		for _, id := range ids {
			p, err := planEditRepair(ctx, s.roDB, s.dictID(), id, work.parents[id], work.moved[id])
			if err != nil {
				return nil, err
			}
			plans = append(plans, p)
		}
		return plans, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("edit repair: begin: %w", err)
	}
	defer tx.Rollback()
	touched := map[string]bool{}
	for _, id := range ids {
		p, err := planEditRepair(ctx, tx, s.dictID(), id, work.parents[id], work.moved[id])
		if err != nil {
			return nil, err
		}
		if p.changes() {
			if err := applyEditRepair(ctx, tx, p, selfIDs); err != nil {
				return nil, err
			}
			if p.write || p.remove {
				chatID := telegramChatOfID(id)
				if p.write && p.msg.ChatID != "" {
					chatID = p.msg.ChatID
				}
				touched[chatID] = true
			}
		}
		plans = append(plans, p)
	}
	for chatID := range touched {
		if err := refreshChatSummary(ctx, tx, chatID); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("edit repair: commit: %w", err)
	}
	return plans, nil
}
