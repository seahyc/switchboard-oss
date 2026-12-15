package store

import (
	"context"
	"encoding/json"
	"fmt"
)

// The bot inbox is a view of a bot account's feed (GET
// /accounts/<account>/inbox; the daemon's botview.go). Its old table,
// bot_inbox, which the retired /bot/* endpoints read, is no longer written: it
// is kept, renamed bot_inbox_archive, so a reader's cursor into it still moves
// over to the feed (BotInboxAfter), and so its rows stay on record.

// botInboxArchive is the retired table's name once archived.
const botInboxArchive = "bot_inbox_archive"

// archiveBotInbox renames the retired bot_inbox table to bot_inbox_archive,
// with its index, once. A fresh database has neither table and gets neither.
// After a rollback to a binary that made bot_inbox again, both may exist: the
// archive is left as it is and so is the new table.
func (s *Store) archiveBotInbox() error {
	var old, archived int
	err := s.db.QueryRow(`SELECT
		(SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'bot_inbox'),
		(SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = '`+botInboxArchive+`')`).Scan(&old, &archived)
	if err != nil {
		return fmt.Errorf("archive bot inbox: %w", err)
	}
	if old == 0 || archived > 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("archive bot inbox: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, stmt := range []string{
		`ALTER TABLE bot_inbox RENAME TO ` + botInboxArchive,
		`DROP INDEX IF EXISTS bot_inbox_platform_seq`,
		`CREATE INDEX IF NOT EXISTS bot_inbox_archive_platform_seq ON ` + botInboxArchive + `(platform, seq)`,
	} {
		if _, err := tx.Exec(stmt); err != nil {
			return fmt.Errorf("archive bot inbox: %s: %w", stmt, err)
		}
	}
	return tx.Commit()
}

// botInboxArchived reports whether the archived table exists.
func (s *Store) botInboxArchived(ctx context.Context) (bool, error) {
	var n int
	err := s.roDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?`, botInboxArchive).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("bot inbox archive: %w", err)
	}
	return n > 0, nil
}

// BotInboxEntry is one bot inbox item and its position.
type BotInboxEntry struct {
	Seq  int64           `json:"seq"`
	Item json.RawMessage `json:"item"`
	// Class is ClassNeedsApproval for a message from someone not on the allow
	// list (BotFrom.Requests); empty otherwise.
	Class string `json:"class,omitempty"`
}

// ClassNeedsApproval marks a bot inbox entry from someone the bot does not
// serve on its own: a request its owner has to approve first.
const ClassNeedsApproval = "needs_approval"

// BotFrom filters the bot inbox by sender. A nil Senders lets everything through.
type BotFrom struct {
	// Senders are the platform user ids whose messages to the bot are shown.
	Senders []string
	// Groups also shows their group messages that mention the bot, not only
	// their direct messages.
	Groups bool
	// Requests also shows everyone else's direct messages to the bot and group
	// messages that mention it, with Class ClassNeedsApproval.
	Requests bool
}
