package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

const revisionsSchema = `CREATE TABLE IF NOT EXISTS message_revisions (
 revision INTEGER PRIMARY KEY,
 id TEXT NOT NULL,
 version_ts TEXT NOT NULL,
 recorded_at TEXT NOT NULL,
 source_seq INTEGER,
 deleted INTEGER NOT NULL DEFAULT 0,
 body TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS message_revisions_by_id ON message_revisions(id, revision);`

func revisionTime(m event.Message) time.Time {
	if m.EditedTS != nil {
		return *m.EditedTS
	}
	return m.TS
}

func revisionEventSeq(ctx context.Context, tx *sql.Tx, id string) (int64, error) {
	var seq int64
	err := tx.QueryRowContext(ctx, `SELECT seq FROM event_log WHERE id=?`, id).Scan(&seq)
	return seq, err
}

// recordRevision appends an applied message snapshot. Event-backed revisions
// are unique by source event and body; repair revisions are unique by their latest body.
func recordRevision(ctx context.Context, tx *sql.Tx, id string, at time.Time, sourceSeq int64, m event.Message) error {
	body, err := stripRaw(m)
	if err != nil {
		return err
	}
	if at.IsZero() {
		at = revisionTime(m)
	}
	if at.IsZero() {
		at = time.Now().UTC()
	}
	var latest string
	var latestDeleted int
	err = tx.QueryRowContext(ctx, `SELECT body,deleted FROM message_revisions WHERE id=? ORDER BY revision DESC LIMIT 1`, id).Scan(&latest, &latestDeleted)
	if err == nil && latest == string(body) && latestDeleted == boolInt(m.Deleted) {
		return nil
	}
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	if sourceSeq > 0 {
		var existing int
		err := tx.QueryRowContext(ctx, `SELECT revision FROM message_revisions WHERE id=? AND source_seq=? AND body=? AND deleted=?`, id, sourceSeq, string(body), boolInt(m.Deleted)).Scan(&existing)
		if err == nil {
			return nil
		}
		if err != sql.ErrNoRows {
			return err
		}
	}
	var seq any
	if sourceSeq > 0 {
		seq = sourceSeq
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO message_revisions(id,version_ts,recorded_at,source_seq,deleted,body) VALUES(?,?,?,?,?,?)`,
		id, at.UTC().Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano), seq, boolInt(m.Deleted), string(body))
	return err
}

// recordCurrentRevision preserves a row that a repair is about to replace.
func recordCurrentRevision(ctx context.Context, tx *sql.Tx, id string) error {
	var body string
	err := tx.QueryRowContext(ctx, `SELECT body FROM messages WHERE id=?`, id).Scan(&body)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	var m event.Message
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		return err
	}
	seq, err := revisionEventSeq(ctx, tx, id)
	if err == sql.ErrNoRows {
		seq = 0
	} else if err != nil {
		return err
	}
	return recordRevision(ctx, tx, id, revisionTime(m), seq, m)
}
