package main

import (
	"context"
	"fmt"
	"os"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// cmdCompressLog rewrites the archive's older rows into the compressed storage
// form: event bodies compressed with a dictionary trained on the archive, and
// raw payloads moved out of message rows. New rows are already written that
// way. It works in small transactions with a pause between them, so the daemon
// keeps ingesting, and it resumes where it stopped: run it again after an
// interruption. The file does not shrink until it is rewritten (VACUUM); the
// freed pages are reused by new rows until then.
//
// A dictionary trained by the zstd command line tool compresses event bodies
// noticeably better than the built-in trainer; pass one with --dict before the
// first run. Train it on the machine that holds the archive and delete the
// samples afterwards: they are messages.
//
// By default it asks the running daemon to do the work, one chunk of batches
// per request, printing progress after each. With --db it works on a database
// file directly, which needs the daemon stopped.
func cmdCompressLog(ctx context.Context, args []string) error {
	fs, addr := newFS("compress-log")
	db := fs.String("db", "", "work on this database file directly (the daemon must be stopped)")
	batch := fs.Int("batch", 500, "rows per transaction")
	pause := fs.Int("pause-ms", 50, "pause between transactions, in milliseconds")
	chunk := fs.Int("chunk", 200, "batches per daemon request (progress is printed after each)")
	dictFile := fs.String("dict", "", "use this zstd dictionary from now on (e.g. made with `zstd --train` from sample event bodies) instead of training one")
	fs.Parse(args)
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if *batch <= 0 || *chunk <= 0 || *pause < 0 {
		return fmt.Errorf("--batch and --chunk must be positive, --pause-ms not negative")
	}
	pauseMs := *pause
	if pauseMs == 0 {
		pauseMs = -1 // CompressOptions: 0 means the default, negative means none
	}
	opts := store.CompressOptions{Batch: *batch, PauseMs: pauseMs, MaxBatches: *chunk}
	if *dictFile != "" {
		d, err := os.ReadFile(*dictFile)
		if err != nil {
			return err
		}
		opts.Dict = d
	}

	run := func(ctx context.Context, o store.CompressOptions) (store.CompressReport, error) {
		return client(*addr).CompressLog(ctx, o)
	}
	if *db != "" {
		if _, err := os.Stat(*db); err != nil {
			return fmt.Errorf("existing database required: %w", err)
		}
		st, err := store.Open(*db)
		if err != nil {
			return err
		}
		defer st.Close()
		run = st.CompressLog
	}
	var total store.CompressReport
	for {
		rep, err := run(ctx, opts)
		opts.Dict = nil // stored by the first request
		total.DictID = rep.DictID
		total.DictTrained = total.DictTrained || rep.DictTrained
		total.EventsRewritten += rep.EventsRewritten
		total.EventBytesIn += rep.EventBytesIn
		total.EventBytesOut += rep.EventBytesOut
		total.MessagesRaw += rep.MessagesRaw
		total.Batches += rep.Batches
		total.ElapsedMs += rep.ElapsedMs
		total.EventsLeft = rep.EventsLeft
		if err != nil {
			return fmt.Errorf("%w (finished batches are kept; run again to continue)", err)
		}
		fmt.Fprintf(os.Stderr, "compress-log: %d events (%d -> %d bytes), %d message payloads moved, %d events left\n",
			total.EventsRewritten, total.EventBytesIn, total.EventBytesOut, total.MessagesRaw, rep.EventsLeft)
		if rep.Done {
			total.Done = true
			return emit(total)
		}
	}
}
