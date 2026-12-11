package store

// Compressed storage for the event log and for the raw payloads of edited messages.
//
// event_log.body holds each event as the platform sent it, wrapped in the
// canonical JSON, and is the largest part of the database. New rows are written
// zstd-compressed to event_log.body_z with body left as ''; rows written before
// compression existed keep their JSON in body (body_z IS NULL) until CompressLog
// rewrites them. Readers go through logBody / the SQL function sb_body(body,
// body_z), so both forms read the same.
//
// Event bodies are small and alike, so they compress several times better with
// a dictionary trained on the database's own rows. Dictionaries live in
// log_dicts and never leave the database; each compressed frame names the
// dictionary it was written with, so a newer dictionary never breaks older rows.
//
// messages.body no longer carries the raw payload. When a message's current raw
// payload is not the one logged under its own id (an edit, a repair that read
// the message again), the row keeps it in messages.raw_z, compressed.

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/dict"
	"github.com/klauspost/compress/zstd"
	"modernc.org/sqlite"

	"github.com/seahyc/switchboard-oss/internal/event"
)

const logDictSchema = `CREATE TABLE IF NOT EXISTS log_dicts (
    id         INTEGER PRIMARY KEY,   -- the zstd dictionary id named in each frame
    dict       BLOB NOT NULL,
    created_at TEXT NOT NULL
);`

// zstdMagic starts every zstd frame.
var zstdMagic = []byte{0x28, 0xb5, 0x2f, 0xfd}

// codec holds every dictionary seen by this process and the coders built from
// them. Dictionary ids are random 31-bit numbers and a dictionary's id is part
// of its content, so one registry serves every open database.
var codec struct {
	mu    sync.RWMutex
	dicts map[uint32][]byte
	dec   *zstd.Decoder
	enc   map[uint32]*zstd.Encoder // 0 = no dictionary
}

func init() {
	codec.dicts = map[uint32][]byte{}
	codec.enc = map[uint32]*zstd.Encoder{}
	if err := rebuildDecoderLocked(); err != nil {
		panic(err)
	}
	// sb_body(body, body_z) returns an event_log row's JSON whichever way it is
	// stored, for SQL that reads event bodies (json_extract and friends).
	sqlite.MustRegisterDeterministicScalarFunction("sb_body", 2, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		z, _ := args[1].([]byte)
		if len(z) == 0 {
			switch v := args[0].(type) {
			case string:
				return v, nil
			case []byte:
				return string(v), nil
			case nil:
				return nil, nil
			}
			return fmt.Sprint(args[0]), nil
		}
		out, err := unz(z)
		if err != nil {
			return nil, err
		}
		return string(out), nil
	})
	// sb_unz(blob) decompresses a compressed column such as messages.raw_z.
	sqlite.MustRegisterDeterministicScalarFunction("sb_unz", 1, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		z, _ := args[0].([]byte)
		if len(z) == 0 {
			return nil, nil
		}
		out, err := unz(z)
		if err != nil {
			return nil, err
		}
		return string(out), nil
	})
}

func rebuildDecoderLocked() error {
	opts := []zstd.DOption{zstd.WithDecoderConcurrency(0), zstd.WithDecoderMaxMemory(256 << 20)}
	if len(codec.dicts) > 0 {
		ds := make([][]byte, 0, len(codec.dicts))
		for _, d := range codec.dicts {
			ds = append(ds, d)
		}
		opts = append(opts, zstd.WithDecoderDicts(ds...))
	}
	dec, err := zstd.NewReader(nil, opts...)
	if err != nil {
		return fmt.Errorf("zstd decoder: %w", err)
	}
	// The replaced decoder is never closed: a decode may still be running on it
	// (Close would make it panic). The garbage collector frees it.
	codec.dec = dec
	return nil
}

// registerDict makes a dictionary usable for reading and writing.
func registerDict(id uint32, d []byte) error {
	codec.mu.Lock()
	defer codec.mu.Unlock()
	if _, ok := codec.dicts[id]; ok {
		return nil
	}
	codec.dicts[id] = d
	if err := rebuildDecoderLocked(); err != nil {
		delete(codec.dicts, id)
		return err
	}
	return nil
}

func encoderFor(id uint32) (*zstd.Encoder, error) {
	codec.mu.RLock()
	enc := codec.enc[id]
	codec.mu.RUnlock()
	if enc != nil {
		return enc, nil
	}
	codec.mu.Lock()
	defer codec.mu.Unlock()
	if enc = codec.enc[id]; enc != nil {
		return enc, nil
	}
	// SpeedBetterCompression: about 0.2 ms for a typical event body, and some
	// 10% smaller than the default level with a dictionary.
	opts := []zstd.EOption{zstd.WithEncoderLevel(zstd.SpeedBetterCompression), zstd.WithEncoderConcurrency(1), zstd.WithEncoderCRC(true)}
	if id != 0 {
		d, ok := codec.dicts[id]
		if !ok {
			return nil, fmt.Errorf("zstd dictionary %d not loaded", id)
		}
		opts = append(opts, zstd.WithEncoderDict(d))
	}
	enc, err := zstd.NewWriter(nil, opts...)
	if err != nil {
		return nil, fmt.Errorf("zstd encoder: %w", err)
	}
	codec.enc[id] = enc
	return enc, nil
}

// z compresses b with dictionary id (0 = none).
func z(id uint32, b []byte) ([]byte, error) {
	enc, err := encoderFor(id)
	if err != nil {
		return nil, err
	}
	return enc.EncodeAll(b, make([]byte, 0, len(b)/3+16)), nil
}

// unz decompresses a frame written by z.
func unz(b []byte) ([]byte, error) {
	if !bytes.HasPrefix(b, zstdMagic) {
		return nil, errors.New("not a zstd frame")
	}
	codec.mu.RLock()
	dec := codec.dec
	codec.mu.RUnlock()
	out, err := dec.DecodeAll(b, nil)
	if err != nil && errors.Is(err, zstd.ErrUnknownDictionary) && reloadDicts() {
		// Another process (the daemon) added a dictionary after this one
		// opened the database: load it and try again.
		codec.mu.RLock()
		dec = codec.dec
		codec.mu.RUnlock()
		out, err = dec.DecodeAll(b, nil)
	}
	if err != nil {
		return nil, fmt.Errorf("zstd decode: %w", err)
	}
	return out, nil
}

// openDBs are the databases this process has open, so a frame naming an
// unknown dictionary can be resolved by reading their log_dicts again.
var openDBs struct {
	mu  sync.Mutex
	dbs map[*sql.DB]bool
}

func trackDB(db *sql.DB, open bool) {
	openDBs.mu.Lock()
	defer openDBs.mu.Unlock()
	if openDBs.dbs == nil {
		openDBs.dbs = map[*sql.DB]bool{}
	}
	if open {
		openDBs.dbs[db] = true
	} else {
		delete(openDBs.dbs, db)
	}
}

// reloadDicts reads every open database's dictionaries again and reports
// whether any was new.
func reloadDicts() bool {
	openDBs.mu.Lock()
	dbs := make([]*sql.DB, 0, len(openDBs.dbs))
	for db := range openDBs.dbs {
		dbs = append(dbs, db)
	}
	openDBs.mu.Unlock()
	codec.mu.RLock()
	before := len(codec.dicts)
	codec.mu.RUnlock()
	for _, db := range dbs {
		_, _ = loadDicts(db)
	}
	codec.mu.RLock()
	defer codec.mu.RUnlock()
	return len(codec.dicts) > before
}

// logBody returns an event_log row's JSON from its two columns.
func logBody(body string, bodyZ []byte) ([]byte, error) {
	if len(bodyZ) == 0 {
		return []byte(body), nil
	}
	return unz(bodyZ)
}

// loadDicts registers the database's dictionaries and returns the newest id
// (0 when the database has none yet).
func loadDicts(db *sql.DB) (uint32, error) {
	rows, err := db.Query(`SELECT id, dict FROM log_dicts ORDER BY created_at, id`)
	if err != nil {
		return 0, fmt.Errorf("load dictionaries: %w", err)
	}
	defer rows.Close()
	var newest uint32
	for rows.Next() {
		var id int64
		var d []byte
		if err := rows.Scan(&id, &d); err != nil {
			return 0, err
		}
		if err := registerDict(uint32(id), d); err != nil {
			return 0, err
		}
		newest = uint32(id)
	}
	return newest, rows.Err()
}

// encodeLogBody compresses an event body with the store's current dictionary.
func (s *Store) encodeLogBody(body []byte) ([]byte, error) {
	return z(s.dictID(), body)
}

func (s *Store) dictID() uint32 {
	s.dictMu.RLock()
	defer s.dictMu.RUnlock()
	return s.dict
}

func hasRaw(raw json.RawMessage) bool {
	return len(raw) > 0 && string(raw) != "null"
}

// rawColumn is the messages.raw_z value for a message whose raw payload is not
// the one logged under its own id: nil when there is nothing to keep.
func (s *Store) rawColumn(raw json.RawMessage) (any, error) {
	if !hasRaw(raw) {
		return nil, nil
	}
	b, err := z(s.dictID(), raw)
	if err != nil {
		return nil, err
	}
	return b, nil
}

// stripRaw returns the messages.body JSON for m: the message without its raw
// payload, which lives in event_log (or messages.raw_z).
func stripRaw(m event.Message) ([]byte, error) {
	m.Raw = nil
	return json.Marshal(m)
}

// CompressOptions steers CompressLog.
type CompressOptions struct {
	// Batch is how many rows one transaction rewrites (default 500).
	Batch int `json:"batch,omitempty"`
	// PauseMs is the pause between batches, which lets live ingestion take the
	// writer (default 50).
	PauseMs int `json:"pause_ms,omitempty"`
	// MaxBatches stops the run after this many batches (0 = run to the end).
	MaxBatches int `json:"max_batches,omitempty"`
	// DictSamples is how many rows a new dictionary is trained on (default 4000).
	DictSamples int `json:"dict_samples,omitempty"`
	// Dict is a zstd-format dictionary to use from now on instead of training
	// one, e.g. made by `zstd --train` from sample event bodies, which compresses
	// these bodies noticeably better than the built-in trainer.
	Dict []byte `json:"dict,omitempty"`
}

// CompressReport says what CompressLog did.
type CompressReport struct {
	DictID          uint32 `json:"dict_id"`
	DictTrained     bool   `json:"dict_trained"`
	EventsRewritten int    `json:"events_rewritten"`
	EventsLeft      int    `json:"events_left"`
	EventBytesIn    int64  `json:"event_bytes_in"`
	EventBytesOut   int64  `json:"event_bytes_out"`
	MessagesRaw     int    `json:"messages_raw_moved"`
	Batches         int    `json:"batches"`
	Done            bool   `json:"done"`
	ElapsedMs       int64  `json:"elapsed_ms"`
}

const (
	metaCompressSeq   = "compress_log_seq"
	metaCompressRowid = "compress_messages_rowid"
)

// CompressLog rewrites the database's older rows into the compressed form:
// event bodies into event_log.body_z, and raw payloads kept inline in
// messages.body out of the body (into messages.raw_z when the log does not
// already hold the same payload under the message's id). It trains the
// database's dictionary first if there is none.
//
// It works in small transactions with a pause between them, so live ingestion
// never waits long for the writer, and it records its position: a run that is
// stopped (or limited with MaxBatches) continues where it left off. Reads are
// unaffected at every point, since both forms read the same.
func (s *Store) CompressLog(ctx context.Context, opts CompressOptions) (CompressReport, error) {
	start := time.Now()
	rep := CompressReport{}
	defer func() { rep.ElapsedMs = time.Since(start).Milliseconds() }()
	if s.readOnly {
		return rep, errors.New("compress: database opened read-only")
	}
	if opts.Batch <= 0 {
		opts.Batch = 500
	}
	if opts.PauseMs < 0 {
		opts.PauseMs = 0
	} else if opts.PauseMs == 0 {
		opts.PauseMs = 50
	}
	if opts.DictSamples <= 0 {
		opts.DictSamples = 4000
	}
	if len(opts.Dict) > 0 {
		if err := s.UseDict(ctx, opts.Dict); err != nil {
			return rep, err
		}
	} else if s.dictID() == 0 {
		trained, err := s.TrainDict(ctx, opts.DictSamples)
		if err != nil {
			return rep, err
		}
		rep.DictTrained = trained
	}
	rep.DictID = s.dictID()
	pause := time.Duration(opts.PauseMs) * time.Millisecond

	limited := func() bool { return opts.MaxBatches > 0 && rep.Batches >= opts.MaxBatches }
	wait := func() error {
		if pause == 0 {
			return ctx.Err()
		}
		t := time.NewTimer(pause)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			return nil
		}
	}

	// 1. Event bodies.
	for !limited() {
		n, in, out, err := s.compressEventBatch(ctx, opts.Batch)
		if err != nil {
			return rep, err
		}
		if n == 0 {
			break
		}
		rep.Batches++
		rep.EventsRewritten += n
		rep.EventBytesIn += in
		rep.EventBytesOut += out
		if err := wait(); err != nil {
			return rep, err
		}
	}
	// 2. Raw payloads kept inline in messages.
	for !limited() {
		n, scanned, err := s.compressMessageBatch(ctx, opts.Batch)
		if err != nil {
			return rep, err
		}
		if scanned == 0 {
			break
		}
		rep.Batches++
		rep.MessagesRaw += n
		if err := wait(); err != nil {
			return rep, err
		}
	}
	if err := s.roDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM event_log WHERE body_z IS NULL AND seq > ?`, s.metaInt(ctx, metaCompressSeq)).Scan(&rep.EventsLeft); err != nil {
		return rep, err
	}
	rep.Done = !limited()
	return rep, nil
}

func (s *Store) metaInt(ctx context.Context, key string) int64 {
	var v int64
	_ = s.db.QueryRowContext(ctx, `SELECT CAST(value AS INTEGER) FROM meta WHERE key = ?`, key).Scan(&v)
	return v
}

// compressEventBatch compresses the next batch of plain event bodies. The rows
// are read and compressed outside the write transaction; the transaction only
// swaps them in, skipping any row that changed meanwhile.
func (s *Store) compressEventBatch(ctx context.Context, batch int) (n int, in, out int64, err error) {
	after := s.metaInt(ctx, metaCompressSeq)
	rows, err := s.roDB.QueryContext(ctx, `SELECT seq, body FROM event_log WHERE seq > ? AND body_z IS NULL ORDER BY seq LIMIT ?`, after, batch)
	if err != nil {
		return 0, 0, 0, err
	}
	type item struct {
		seq  int64
		body string
		z    []byte
	}
	var items []item
	for rows.Next() {
		var it item
		if err := rows.Scan(&it.seq, &it.body); err != nil {
			rows.Close()
			return 0, 0, 0, err
		}
		items = append(items, it)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, 0, 0, err
	}
	if len(items) == 0 {
		return 0, 0, 0, nil
	}
	for i := range items {
		if items[i].z, err = s.encodeLogBody([]byte(items[i].body)); err != nil {
			return 0, 0, 0, err
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, 0, err
	}
	defer tx.Rollback()
	for _, it := range items {
		res, err := tx.ExecContext(ctx, `UPDATE event_log SET body = '', body_z = ? WHERE seq = ? AND body_z IS NULL AND body = ?`, it.z, it.seq, it.body)
		if err != nil {
			return 0, 0, 0, fmt.Errorf("compress event %d: %w", it.seq, err)
		}
		if k, _ := res.RowsAffected(); k == 1 {
			n++
			in += int64(len(it.body))
			out += int64(len(it.z))
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		metaCompressSeq, fmt.Sprint(items[len(items)-1].seq)); err != nil {
		return 0, 0, 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, 0, err
	}
	// A row passed over because it changed was rewritten by the current code,
	// which writes it compressed; nothing is left behind.
	return n, in, out, nil
}

// compressMessageBatch moves inline raw payloads out of the next batch of
// messages rows. It returns how many rows it changed and how many it looked at.
func (s *Store) compressMessageBatch(ctx context.Context, batch int) (changed, scanned int, err error) {
	after := s.metaInt(ctx, metaCompressRowid)
	rows, err := s.roDB.QueryContext(ctx, `SELECT m.rowid, m.id, m.body, e.body, e.body_z
		FROM (SELECT rowid, id, body FROM messages WHERE rowid > ? ORDER BY rowid LIMIT ?) m
		LEFT JOIN event_log e ON e.id = m.id
		ORDER BY m.rowid`, after, batch)
	if err != nil {
		return 0, 0, err
	}
	type item struct {
		rowid   int64
		id      string
		oldBody string
		body    []byte
		rawZ    any
	}
	var items []item
	var last int64
	for rows.Next() {
		var it item
		var logBodyText sql.NullString
		var logBodyZ []byte
		if err := rows.Scan(&it.rowid, &it.id, &it.oldBody, &logBodyText, &logBodyZ); err != nil {
			rows.Close()
			return 0, 0, err
		}
		scanned++
		last = it.rowid
		var m event.Message
		if json.Unmarshal([]byte(it.oldBody), &m) != nil || !hasRaw(m.Raw) {
			continue
		}
		if it.body, err = stripRaw(m); err != nil {
			rows.Close()
			return 0, 0, err
		}
		same := false
		if logBodyText.Valid || len(logBodyZ) > 0 {
			lb, lerr := logBody(logBodyText.String, logBodyZ)
			if lerr != nil {
				rows.Close()
				return 0, 0, fmt.Errorf("compress message %s: %w", it.id, lerr)
			}
			var logged struct {
				Raw json.RawMessage `json:"raw"`
			}
			if json.Unmarshal(lb, &logged) == nil && bytes.Equal(logged.Raw, m.Raw) {
				same = true
			}
		}
		if !same {
			if it.rawZ, err = s.rawColumn(m.Raw); err != nil {
				rows.Close()
				return 0, 0, err
			}
		}
		items = append(items, it)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, 0, err
	}
	if scanned == 0 {
		return 0, 0, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()
	for _, it := range items {
		res, err := tx.ExecContext(ctx, `UPDATE messages SET body = ?, raw_z = ? WHERE rowid = ? AND body = ?`, string(it.body), it.rawZ, it.rowid, it.oldBody)
		if err != nil {
			return 0, 0, fmt.Errorf("compress message %s: %w", it.id, err)
		}
		if k, _ := res.RowsAffected(); k == 1 {
			changed++
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		metaCompressRowid, fmt.Sprint(last)); err != nil {
		return 0, 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	return changed, scanned, nil
}

// TrainDict trains a dictionary on up to samples event bodies spread over the
// whole log, stores it and makes it the one new rows are written with. It
// reports false, changing nothing, when the log is too small to train on.
func (s *Store) TrainDict(ctx context.Context, samples int) (bool, error) {
	var lo, hi, count int64
	if err := s.roDB.QueryRowContext(ctx, `SELECT COALESCE(MIN(seq),0), COALESCE(MAX(seq),0), COUNT(*) FROM event_log`).Scan(&lo, &hi, &count); err != nil {
		return false, err
	}
	const minRows = 200
	if count < minRows {
		return false, nil
	}
	step := (hi - lo + 1) / int64(samples)
	if step < 1 {
		step = 1
	}
	// Point lookups spread over the log: a filtered scan would read every row.
	var input [][]byte
	for chunk := lo; chunk <= hi && len(input) < samples; {
		var seqs []any
		marks := make([]string, 0, 200)
		for ; chunk <= hi && len(marks) < 200; chunk += step {
			seqs = append(seqs, chunk)
			marks = append(marks, "?")
		}
		rows, err := s.roDB.QueryContext(ctx, `SELECT body, body_z FROM event_log WHERE seq IN (`+strings.Join(marks, ",")+`)`, seqs...)
		if err != nil {
			return false, err
		}
		for rows.Next() {
			var body string
			var bz []byte
			if err := rows.Scan(&body, &bz); err != nil {
				rows.Close()
				return false, err
			}
			b, err := logBody(body, bz)
			if err != nil {
				rows.Close()
				return false, err
			}
			if len(b) > 0 {
				input = append(input, b)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return false, err
		}
	}
	if len(input) < minRows {
		return false, nil
	}
	d, err := buildDict(input)
	if err != nil {
		return false, err
	}
	if err := s.UseDict(ctx, d); err != nil {
		return false, err
	}
	return true, nil
}

// buildDict trains a dictionary. The trainer can panic on unusual input, which
// must not take the daemon down; very large bodies are left out (they set off
// that panic, and a dictionary is for the many small rows anyway).
func buildDict(input [][]byte) (d []byte, err error) {
	small := input[:0:0]
	for _, b := range input {
		if len(b) <= maxDictSample {
			small = append(small, b)
		}
	}
	defer func() {
		if r := recover(); r != nil {
			d, err = nil, fmt.Errorf("train dictionary: %v", r)
		}
	}()
	d, err = dict.BuildZstdDict(small, dict.Options{MaxDictSize: 112 << 10, HashBytes: 6, ZstdLevel: zstd.SpeedDefault})
	if err != nil {
		return nil, fmt.Errorf("train dictionary: %w", err)
	}
	return d, nil
}

const maxDictSample = 16 << 10

// UseDict stores a zstd-format dictionary and makes it the one new rows are
// compressed with. Rows already written keep the dictionary they name.
func (s *Store) UseDict(ctx context.Context, d []byte) error {
	if s.readOnly {
		return ErrReadOnlyStore
	}
	id, err := zstdDictID(d)
	if err != nil {
		return err
	}
	// Prove the dictionary round-trips before anything is written with it.
	probe := []byte(`{"id":"probe","text":"dictionary check"}`)
	if err := registerDict(id, d); err != nil {
		return err
	}
	zb, err := z(id, probe)
	if err != nil {
		return fmt.Errorf("dictionary %d: %w", id, err)
	}
	if back, err := unz(zb); err != nil || !bytes.Equal(back, probe) {
		return fmt.Errorf("dictionary %d does not round-trip: %v", id, err)
	}
	if _, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO log_dicts(id, dict, created_at) VALUES (?,?,?)`,
		int64(id), d, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return fmt.Errorf("store dictionary: %w", err)
	}
	var stored []byte
	if err := s.db.QueryRowContext(ctx, `SELECT dict FROM log_dicts WHERE id = ?`, int64(id)).Scan(&stored); err != nil {
		return err
	}
	if !bytes.Equal(stored, d) {
		return fmt.Errorf("a different dictionary with id %d is already stored", id)
	}
	s.dictMu.Lock()
	s.dict = id
	s.dictMu.Unlock()
	return nil
}

// zstdDictID reads the id from a zstd-format dictionary.
func zstdDictID(d []byte) (uint32, error) {
	if len(d) < 8 || !bytes.Equal(d[:4], []byte{0x37, 0xa4, 0x30, 0xec}) {
		return 0, errors.New("not a zstd dictionary")
	}
	id := uint32(d[4]) | uint32(d[5])<<8 | uint32(d[6])<<16 | uint32(d[7])<<24
	if id == 0 {
		return 0, errors.New("zstd dictionary without an id")
	}
	return id, nil
}
