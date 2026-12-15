package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

const lifecycleSchema = `CREATE TABLE IF NOT EXISTS message_versions (
 id TEXT PRIMARY KEY, version_ts TEXT NOT NULL, deleted INTEGER NOT NULL DEFAULT 0
);` + revisionsSchema

// upgradesSender reports whether an edit names the sender of a message stored
// without a verified one. A connector that learns who wrote a message only after
// storing it (gdrive: Google's record of the comment's account can lag the
// comment) stores a placeholder sender, empty or "name:<display name>", and later
// sends an edit with the verified sender. Only a placeholder gives way, and only
// to a real id on the same platform: a known sender is never replaced by an edit.
func upgradesSender(original, edit event.Message) bool {
	placeholder := original.Sender.PlatformUserID == "" || strings.HasPrefix(original.Sender.PlatformUserID, "name:")
	id := edit.Sender.PlatformUserID
	return placeholder && id != "" && !strings.HasPrefix(id, "name:") && edit.Platform == original.Platform
}

func (s *Store) projectLifecycle(ctx context.Context, tx *sql.Tx, m event.Message, selfIDs map[string]bool) error {
	target := m.ID
	if m.TargetID != "" {
		target = m.TargetID
	}
	var version string
	var deleted int
	err := tx.QueryRowContext(ctx, `SELECT version_ts,deleted FROM message_versions WHERE id=?`, target).Scan(&version, &deleted)
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	mutation := m.Kind == event.KindEdit || m.Kind == event.KindDelete
	if err == nil {
		if deleted != 0 || !mutation {
			return nil
		}
		old, _ := time.Parse(time.RFC3339Nano, version)
		changed := m.TS
		if m.EditedTS != nil {
			changed = *m.EditedTS
		}
		// Edits are ordered by edit time, then by arrival. Telegram's edit time has
		// one-second resolution and a bot streams its answer by editing several
		// times a second, so edits of the same second are told apart by the order
		// they reached the log: this event was appended after the one that set the
		// stored version, so at an equal edit time it is the newer state. Only an
		// edit from an earlier second is stale. (A repeat of an edit already applied
		// has the same id and never gets this far.)
		if m.Kind != event.KindDelete && changed.Before(old) {
			return nil
		}
	}
	var original event.Message
	var oldBody string
	originalExists := false
	err = tx.QueryRowContext(ctx, `SELECT body FROM messages WHERE id=?`, target).Scan(&oldBody)
	if err == nil {
		if err = json.Unmarshal([]byte(oldBody), &original); err != nil {
			return err
		}
		originalExists = true
	} else if err != sql.ErrNoRows {
		return err
	}
	projected := m
	projected.ID = target
	projected.TargetID = ""
	if mutation && originalExists {
		projected = original
		if m.Kind == event.KindEdit {
			projected.Text = m.Text
			projected.Attachments = m.Attachments
			projected.UI = m.UI
			projected.EditedTS = m.EditedTS
			projected.Raw = m.Raw
			if upgradesSender(original, m) {
				projected.Sender = m.Sender
			}
		}
	}
	if m.Kind == event.KindDelete {
		projected.Kind = event.KindDelete
		projected.Deleted = true
		projected.Text = ""
		projected.Raw = nil
		projected.Attachments = nil
		projected.UI = event.UI{}
		projected.Reactions = nil
		projected.Mentions = nil
	}
	changed := revisionTime(m)
	if mutation {
		if _, err = tx.ExecContext(ctx, `INSERT INTO message_versions(id,version_ts,deleted) VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET version_ts=excluded.version_ts,deleted=excluded.deleted`, target, changed.UTC().Format(time.RFC3339Nano), boolInt(projected.Deleted)); err != nil {
			return err
		}
	}
	// The raw platform payload already lives in event_log; storing it again in
	// messages.body doubled the database (raw is ~65% of a body) and slowed reads.
	// Store.AttachRaw restores it on request. When the payload came from another
	// event than the one logged under the message's id (an edit), the row keeps
	// it compressed in raw_z.
	body, err := stripRaw(projected)
	if err != nil {
		return err
	}
	var rawZ any
	switch {
	case projected.Deleted:
	case m.ID != target:
		if rawZ, err = s.rawColumn(projected.Raw); err != nil {
			return err
		}
	}
	if err = projectMessage(ctx, tx, projected, body, rawZ, selfIDs, originalExists); err != nil {
		return err
	}
	if !originalExists && !projected.Deleted {
		if err = projectChat(ctx, tx, projected); err != nil {
			return err
		}
	}
	// Edits and deletions must update the chat preview without adding a message.
	if mutation {
		_, err = tx.ExecContext(ctx, `UPDATE chats SET
   msg_count=(SELECT COUNT(*) FROM messages WHERE chat_id=? AND deleted=0),
   last_text=COALESCE((SELECT text FROM messages WHERE chat_id=? AND deleted=0 ORDER BY ts DESC LIMIT 1),'')
   WHERE chat_id=?`, projected.ChatID, projected.ChatID, projected.ChatID)
	}
	seq, err := revisionEventSeq(ctx, tx, m.ID)
	if err != nil {
		return err
	}
	if mutation && originalExists {
		originalSeq, err := revisionEventSeq(ctx, tx, target)
		if err == sql.ErrNoRows {
			originalSeq = 0
		} else if err != nil {
			return err
		}
		if err := recordRevision(ctx, tx, target, revisionTime(original), originalSeq, original); err != nil {
			return err
		}
	}
	return recordRevision(ctx, tx, target, changed, seq, projected)
}
