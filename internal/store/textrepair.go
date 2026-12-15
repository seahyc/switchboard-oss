package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// Repair for Telegram text messages archived as empty media.
//
// Until the Telegram connector learned rich messages, a formatted message from a
// bot (headings, lists, code blocks) reached it as messageMediaUnsupported with
// no text: the content lives in the message's rich blocks, which the old layer
// could not decode. The archive stored it as kind media with empty text and no
// attachment, and its logged raw payload has an empty Media object and nothing
// else to recover from. Link previews had a smaller problem: the message has its
// text, but the preview made it kind media.
//
// RepairTelegramText puts both right:
//
//   - an empty media message whose logged media is empty is read again from
//     Telegram through the connector, which now maps it to its text; the row
//     takes the new kind, text, attachments, buttons, mentions and raw payload;
//   - a media message whose media is a link preview becomes kind text, from the
//     archive alone.
//
// A message Telegram no longer has, or still sends without content, is left as
// it is. Repaired rows keep their raw payload inline (as edited rows do), since
// the log entry under their id holds the empty one. The log is not rewritten:
// it stays the record of what arrived. Nothing goes through the ingest pipeline,
// so no subscriber, webhook or worker sees these rows as new, and nothing is sent.

// Outcomes of the text repair for one message.
const (
	// TextRepairRestored: read again from Telegram; the row now has its content.
	TextRepairRestored = "restored"
	// TextRepairReclassified: a link-preview message became kind text.
	TextRepairReclassified = "reclassified"
	// TextRepairStillEmpty: Telegram sends the message, still with nothing to show.
	TextRepairStillEmpty = "still_empty"
	// TextRepairGone: Telegram no longer has the message (it was deleted).
	TextRepairGone = "gone"
	// TextRepairFetchFailed: the chat's messages could not be read from Telegram.
	// The rows are left alone; a later run tries again.
	TextRepairFetchFailed = "fetch_failed"
	// TextRepairChanged: the row changed between reading and writing (a live edit
	// or delete arrived); it is left to the newer event.
	TextRepairChanged = "changed_meanwhile"
)

// TelegramFetcher reads messages of one chat from Telegram by id, mapped as the
// connector maps a backfill. Messages Telegram no longer has are left out.
type TelegramFetcher func(ctx context.Context, chatID string, ids []string) ([]event.Message, error)

// textRepairChunk is how many messages one fetch and one transaction cover.
var textRepairChunk = 100

// textRepairFetchPause spaces out fetches so a large repair stays well under
// Telegram's flood limits. A variable so tests can run without it.
var textRepairFetchPause = 500 * time.Millisecond

// TextRepairOptions selects what RepairTelegramText does.
type TextRepairOptions struct {
	// ChatID limits the repair to one chat. Empty means every Telegram chat.
	ChatID string `json:"chat_id,omitempty"`
	// Apply writes the repair. Without it the run only reports; it still reads
	// the messages from Telegram to say what a run would restore.
	Apply bool `json:"apply,omitempty"`
	// Samples is how many before/after samples to return.
	Samples int `json:"samples,omitempty"`
	// Redact leaves message text out of the samples; lengths stay.
	Redact bool `json:"redact,omitempty"`
}

// TextRepairChat is the per-chat part of a report.
type TextRepairChat struct {
	ChatID   string         `json:"chat_id"`
	Outcomes map[string]int `json:"outcomes"`
	// Error is why the chat's messages could not be read, if they could not.
	Error string `json:"error,omitempty"`
}

// TextRepairSide describes a row before or after the repair.
type TextRepairSide struct {
	Kind        string `json:"kind"`
	Text        string `json:"text,omitempty"`
	TextLen     int    `json:"text_len"`
	Attachments int    `json:"attachments"`
}

// TextRepairSample is one message with its row before and after.
type TextRepairSample struct {
	ID      string         `json:"id"`
	Outcome string         `json:"outcome"`
	Before  TextRepairSide `json:"before"`
	After   TextRepairSide `json:"after"`
}

// TextRepairReport is what RepairTelegramText found and did.
type TextRepairReport struct {
	// Applied is true when the changes were written, false for a dry run.
	Applied bool `json:"applied"`
	// Unreadable counts empty media rows whose logged media is empty: the ones
	// read again from Telegram.
	Unreadable int `json:"unreadable"`
	// LinkPreviews counts media rows whose media is a link preview.
	LinkPreviews int `json:"link_previews"`
	// Changes counts rows written, or rows a dry run would write.
	Changes  int                `json:"changes"`
	Outcomes map[string]int     `json:"outcomes"`
	Chats    []TextRepairChat   `json:"chats"`
	Samples  []TextRepairSample `json:"samples,omitempty"`
	// ElapsedMs is the run's wall time.
	ElapsedMs int64 `json:"elapsed_ms"`
}

// textRepairCandidate is a row the repair looks at.
type textRepairCandidate struct {
	id      string
	chatID  string
	text    string
	preview bool // link preview: reclassify; otherwise read again
}

// findTextRepairCandidates lists Telegram media rows without attachments whose
// media is empty (an unreadable message with no text) or a link preview. The
// media is read from the row's own raw payload when it keeps one (raw_z, or
// inline in rows written before raw_z), else from the logged original.
func findTextRepairCandidates(ctx context.Context, q querier, chatID string) ([]textRepairCandidate, error) {
	query := `SELECT id, chat_id, text, media FROM (
		SELECT m.id, m.chat_id, m.text, m.ts,
		       COALESCE(json_extract(m.body,'$.raw.Media'),
		                json_extract(sb_unz(m.raw_z),'$.Media'),
		                (SELECT json_extract(sb_body(e.body, e.body_z),'$.raw.Media') FROM event_log e WHERE e.id = m.id)) AS media
		FROM messages m
		WHERE m.kind = 'media' AND m.platform = 'telegram' AND m.deleted = 0
		  AND COALESCE(json_array_length(m.body,'$.attachments'), 0) = 0`
	args := []any{}
	if chatID != "" {
		query += ` AND m.chat_id = ?`
		args = append(args, chatID)
	}
	query += `) WHERE media IS NOT NULL ORDER BY chat_id, ts, id`
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("text repair: scan: %w", err)
	}
	defer rows.Close()
	var out []textRepairCandidate
	for rows.Next() {
		var c textRepairCandidate
		var media string
		if err := rows.Scan(&c.id, &c.chatID, &c.text, &media); err != nil {
			return nil, fmt.Errorf("text repair: scan: %w", err)
		}
		var fields map[string]json.RawMessage
		if json.Unmarshal([]byte(media), &fields) != nil {
			continue
		}
		switch {
		case len(fields) == 0 && c.text == "":
			// messageMediaUnsupported (or empty): nothing in the archive to show.
		case fields["Webpage"] != nil:
			c.preview = true
		default:
			continue // a real media without a file (location, contact, dice...)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// textRepairPlan is the repair worked out for one message.
type textRepairPlan struct {
	cand    textRepairCandidate
	outcome string
	before  TextRepairSide
	after   TextRepairSide
	msg     event.Message // the row to write (restored or reclassified)
	write   bool
}

func (p textRepairPlan) sample(redact bool) TextRepairSample {
	s := TextRepairSample{ID: p.cand.id, Outcome: p.outcome, Before: p.before, After: p.after}
	if redact {
		s.Before.Text, s.After.Text = "", ""
	}
	return s
}

func textRepairSide(kind, text string, attachments int) TextRepairSide {
	return TextRepairSide{Kind: kind, Text: truncateSampleText(text), TextLen: utf8.RuneCountInString(text), Attachments: attachments}
}

// hasContent reports whether a fetched message has anything to show.
func hasContent(m event.Message) bool {
	return m.Text != "" || len(m.Attachments) > 0 || len(m.UI.Buttons) > 0 || len(m.UI.Poll) > 0
}

// RepairTelegramText restores Telegram messages that were archived as empty
// media (see the comment at the top of this file). fetch reads messages from
// Telegram; it is needed for the unreadable rows, and a nil fetch leaves those
// to a run that has one.
//
// Without opts.Apply it only reports. With it, each chunk of messages is
// written in one transaction; a run that stops part way is finished by running
// again, and a second run after a full one finds nothing left to do.
func (s *Store) RepairTelegramText(ctx context.Context, opts TextRepairOptions, fetch TelegramFetcher) (TextRepairReport, error) {
	start := time.Now()
	rep := TextRepairReport{Outcomes: map[string]int{}, Chats: []TextRepairChat{}}
	if opts.Apply && s.readOnly {
		return rep, ErrReadOnlyStore
	}
	cands, err := findTextRepairCandidates(ctx, s.roDB, opts.ChatID)
	if err != nil {
		return rep, err
	}

	var selfIDs map[string]bool
	if opts.Apply {
		self, err := s.SelfSenderIDs(ctx)
		if err != nil {
			return rep, fmt.Errorf("text repair: self ids: %w", err)
		}
		selfIDs = make(map[string]bool, len(self))
		for _, id := range self {
			selfIDs[id] = true
		}
	}

	chats := map[string]*TextRepairChat{}
	chat := func(id string) *TextRepairChat {
		c := chats[id]
		if c == nil {
			c = &TextRepairChat{ChatID: id, Outcomes: map[string]int{}}
			chats[id] = c
		}
		return c
	}
	perOutcome := map[string]int{}
	sampleCap := (opts.Samples + 1) / 2
	tally := func(p textRepairPlan) {
		chat(p.cand.chatID).Outcomes[p.outcome]++
		rep.Outcomes[p.outcome]++
		if !p.write {
			return
		}
		rep.Changes++
		if len(rep.Samples) < opts.Samples && perOutcome[p.outcome] < sampleCap {
			perOutcome[p.outcome]++
			rep.Samples = append(rep.Samples, p.sample(opts.Redact))
		}
	}

	// Group by chat: a fetch reads one chat.
	var order []string
	byChat := map[string][]textRepairCandidate{}
	for _, c := range cands {
		if c.preview {
			rep.LinkPreviews++
		} else {
			rep.Unreadable++
		}
		if byChat[c.chatID] == nil {
			order = append(order, c.chatID)
		}
		byChat[c.chatID] = append(byChat[c.chatID], c)
	}

	fetched := false
	for _, chatID := range order {
		list := byChat[chatID]
		for from := 0; from < len(list); from += textRepairChunk {
			if err := ctx.Err(); err != nil {
				return rep, err
			}
			chunk := list[from:min(from+textRepairChunk, len(list))]
			got := map[string]event.Message{}
			var fetchErr error
			var want []string
			for _, c := range chunk {
				if !c.preview {
					want = append(want, c.id)
				}
			}
			if len(want) > 0 {
				switch {
				case fetch == nil:
					fetchErr = fmt.Errorf("no Telegram connection to read messages from")
				default:
					if fetched && textRepairFetchPause > 0 {
						select {
						case <-ctx.Done():
							return rep, ctx.Err()
						case <-time.After(textRepairFetchPause):
						}
					}
					fetched = true
					msgs, err := fetch(ctx, chatID, want)
					if err != nil {
						if ctx.Err() != nil {
							return rep, ctx.Err()
						}
						fetchErr = err
					}
					for _, m := range msgs {
						got[m.ID] = m
					}
				}
				if fetchErr != nil {
					chat(chatID).Error = fetchErr.Error()
				}
			}
			plans, err := s.repairTextChunk(ctx, chunk, got, fetchErr, opts.Apply, selfIDs)
			if err != nil {
				return rep, err
			}
			for _, p := range plans {
				tally(p)
			}
		}
	}

	for _, c := range chats {
		rep.Chats = append(rep.Chats, *c)
	}
	sort.Slice(rep.Chats, func(i, j int) bool { return rep.Chats[i].ChatID < rep.Chats[j].ChatID })
	rep.Applied = opts.Apply
	rep.ElapsedMs = time.Since(start).Milliseconds()
	return rep, nil
}

// repairTextChunk plans one chunk and, when apply is set, writes it in a single
// transaction. Each row is read again inside that transaction and written only
// if it is still the broken row the scan found.
func (s *Store) repairTextChunk(ctx context.Context, chunk []textRepairCandidate, got map[string]event.Message, fetchErr error, apply bool, selfIDs map[string]bool) ([]textRepairPlan, error) {
	var q querier = s.roDB
	var tx *sql.Tx
	if apply {
		var err error
		tx, err = s.db.BeginTx(ctx, nil)
		if err != nil {
			return nil, fmt.Errorf("text repair: begin: %w", err)
		}
		defer tx.Rollback()
		q = tx
	}
	plans := make([]textRepairPlan, 0, len(chunk))
	touched := map[string]bool{}
	for _, c := range chunk {
		p, err := planTextRepair(ctx, q, c, got, fetchErr)
		if err != nil {
			return nil, err
		}
		if p.write && apply {
			if err := applyTextRepair(ctx, tx, s.dictID(), p, selfIDs); err != nil {
				return nil, err
			}
			touched[c.chatID] = true
		}
		plans = append(plans, p)
	}
	if !apply {
		return plans, nil
	}
	for chatID := range touched {
		if err := refreshChatSummary(ctx, tx, chatID); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("text repair: commit: %w", err)
	}
	return plans, nil
}

func planTextRepair(ctx context.Context, q querier, c textRepairCandidate, got map[string]event.Message, fetchErr error) (textRepairPlan, error) {
	p := textRepairPlan{cand: c}
	var kind, text, body string
	var deleted int
	var rawZ []byte
	err := q.QueryRowContext(ctx, `SELECT kind, text, deleted, body, raw_z FROM messages WHERE id=?`, c.id).
		Scan(&kind, &text, &deleted, &body, &rawZ)
	if err == sql.ErrNoRows {
		p.outcome = TextRepairChanged
		return p, nil
	}
	if err != nil {
		return p, fmt.Errorf("text repair %s: %w", c.id, err)
	}
	var cur event.Message
	if err := json.Unmarshal([]byte(body), &cur); err != nil {
		return p, fmt.Errorf("text repair %s: decode row: %w", c.id, err)
	}
	// The body never keeps the raw payload: an edited row keeps its own in raw_z.
	// Carry it over, or a reclassified row would lose it (raw_z written empty) and
	// fall back to the logged original from before the edit.
	if !hasRaw(cur.Raw) && len(rawZ) > 0 {
		raw, err := unz(rawZ)
		if err != nil {
			return p, fmt.Errorf("text repair %s: raw payload: %w", c.id, err)
		}
		cur.Raw = raw
	}
	p.before = textRepairSide(kind, text, len(cur.Attachments))
	p.after = p.before
	if kind != event.KindMedia || deleted != 0 || text != c.text || len(cur.Attachments) > 0 {
		p.outcome = TextRepairChanged
		return p, nil
	}

	if c.preview {
		next := cur
		next.Kind = event.KindText
		p.outcome, p.write, p.msg = TextRepairReclassified, true, next
		p.after = textRepairSide(next.Kind, next.Text, 0)
		return p, nil
	}

	f, ok := got[c.id]
	switch {
	case fetchErr != nil && !ok:
		p.outcome = TextRepairFetchFailed
		return p, nil
	case !ok:
		p.outcome = TextRepairGone
		return p, nil
	case !hasContent(f):
		p.outcome = TextRepairStillEmpty
		return p, nil
	}
	// The row keeps who sent it, when, what it replied to and where it came
	// from; the content is Telegram's current one.
	next := cur
	next.Kind = f.Kind
	next.Text = f.Text
	next.Attachments = f.Attachments
	next.UI = f.UI
	next.Mentions = f.Mentions
	next.Reactions = f.Reactions
	next.Raw = f.Raw
	if f.EditedTS != nil {
		next.EditedTS = f.EditedTS
	}
	p.outcome, p.write, p.msg = TextRepairRestored, true, next
	p.after = textRepairSide(next.Kind, next.Text, len(next.Attachments))
	return p, nil
}

// applyTextRepair writes one plan inside tx. Only what the repair changes is
// written, so columns filled in later (sender names, self mentions) are kept,
// and full-text search follows the text.
func applyTextRepair(ctx context.Context, tx *sql.Tx, dict uint32, p textRepairPlan, selfIDs map[string]bool) error {
	m := p.msg
	// The payload read again from Telegram is not the logged one, so the row
	// keeps it, compressed, in raw_z; the body never carries it.
	body, err := stripRaw(m)
	if err != nil {
		return fmt.Errorf("text repair %s: %w", m.ID, err)
	}
	var rawZ any
	if hasRaw(m.Raw) {
		if rawZ, err = z(dict, m.Raw); err != nil {
			return fmt.Errorf("text repair %s: %w", m.ID, err)
		}
	}
	var edited any
	if m.EditedTS != nil {
		edited = m.EditedTS.UTC().Format(time.RFC3339Nano)
	}
	mentions, _ := json.Marshal(m.Mentions)
	mentionsSelf := 0
	for _, id := range m.Mentions {
		if selfIDs[id] {
			mentionsSelf = 1
			break
		}
	}
	if err := recordCurrentRevision(ctx, tx, p.cand.id); err != nil {
		return fmt.Errorf("text repair %s: preserve previous revision: %w", p.cand.id, err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE messages SET kind=?, text=?, mentions=?, mentions_self=MAX(mentions_self, ?), edited_ts=?, body=?, raw_z=?
		WHERE id=? AND kind='media' AND deleted=0`,
		m.Kind, m.Text, string(mentions), mentionsSelf, edited, string(body), rawZ, p.cand.id)
	if err != nil {
		return fmt.Errorf("text repair %s: update row: %w", p.cand.id, err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return fmt.Errorf("text repair %s: row changed while being repaired", p.cand.id)
	}
	if m.Text != p.cand.text {
		if err := reindexMessageText(ctx, tx, p.cand.id, p.cand.text != ""); err != nil {
			return fmt.Errorf("text repair %s: %w", p.cand.id, err)
		}
	}
	if m.EditedTS != nil {
		if _, err := tx.ExecContext(ctx, `INSERT INTO message_versions(id,version_ts,deleted) VALUES(?,?,0)
			ON CONFLICT(id) DO UPDATE SET version_ts=excluded.version_ts WHERE message_versions.version_ts < excluded.version_ts`,
			p.cand.id, m.EditedTS.UTC().Format(time.RFC3339Nano)); err != nil {
			return fmt.Errorf("text repair %s: advance edit watermark: %w", p.cand.id, err)
		}
	}
	if err := recordRevision(ctx, tx, p.cand.id, revisionTime(m), 0, m); err != nil {
		return fmt.Errorf("text repair %s: record restored revision: %w", p.cand.id, err)
	}
	return nil
}
