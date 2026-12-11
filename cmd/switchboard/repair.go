package main

import (
	"context"
	"fmt"
	"os"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// cmdRepairTelegramEdits puts right the messages an old Telegram connector
// damaged: it applied each edit of a reply to the message replied to. The
// repair works from the archive's own log, sends nothing and tells no
// subscriber. It is a dry run unless --apply is given.
//
// By default it asks the running daemon to do the work on its own database.
// With --db it works on a database file directly: a dry run opens the file
// read-only and is safe next to a running daemon; --apply needs the daemon
// stopped, like purge-chat.
func cmdRepairTelegramEdits(ctx context.Context, args []string) error {
	fs, addr := newFS("repair-telegram-edits")
	db := fs.String("db", "", "work on this database file directly instead of asking the daemon (--apply then needs the daemon stopped)")
	chat := fs.String("chat", "", "limit the repair to one chat id")
	apply := fs.Bool("apply", false, "write the repair; without it only a report is printed")
	samples := fs.Int("samples", 5, "how many before/after samples to print")
	redact := fs.Bool("redact", false, "leave message text out of the samples (lengths only)")
	fs.Parse(args)
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if *samples < 0 {
		return fmt.Errorf("--samples must not be negative")
	}
	opts := store.EditRepairOptions{ChatID: *chat, Apply: *apply, Samples: *samples, Redact: *redact}

	if *db == "" {
		rep, err := client(*addr).RepairTelegramEdits(ctx, opts)
		if err != nil {
			return err
		}
		return emit(rep)
	}

	if _, err := os.Stat(*db); err != nil {
		return fmt.Errorf("existing database required: %w", err)
	}
	open := store.OpenReadOnly
	if *apply {
		open = store.Open
	}
	st, err := open(*db)
	if err != nil {
		return err
	}
	defer st.Close()
	rep, err := st.RepairTelegramEdits(ctx, opts)
	if err != nil {
		if rep.Changes > 0 && *apply {
			return fmt.Errorf("%w (stopped part way: finished batches are kept; run again to finish)", err)
		}
		return err
	}
	return emit(rep)
}

// cmdRepairTelegramText restores Telegram messages that an old connector
// archived as empty media: formatted messages it could not read, and link
// previews it filed as media. The daemon reads the unreadable ones again from
// Telegram and writes the result to its database; nothing is sent and no
// subscriber is told. It is a dry run unless --apply is given. It needs the
// running daemon (and its Telegram login), so there is no --db mode.
func cmdRepairTelegramText(ctx context.Context, args []string) error {
	fs, addr := newFS("repair-telegram-text")
	chat := fs.String("chat", "", "limit the repair to one chat id")
	apply := fs.Bool("apply", false, "write the repair; without it only a report is printed")
	samples := fs.Int("samples", 5, "how many before/after samples to print")
	redact := fs.Bool("redact", false, "leave message text out of the samples (lengths only)")
	fs.Parse(args)
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if *samples < 0 {
		return fmt.Errorf("--samples must not be negative")
	}
	rep, err := client(*addr).RepairTelegramText(ctx, store.TextRepairOptions{ChatID: *chat, Apply: *apply, Samples: *samples, Redact: *redact})
	if err != nil {
		return err
	}
	return emit(rep)
}
