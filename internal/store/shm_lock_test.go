//go:build unix

package store

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// SQLite's WAL-index "dead man switch" lock: byte 128 of the -shm file
// (UNIX_SHM_BASE 120 + 8). Every live connection holds a shared lock on it; a new
// process that can take it exclusively assumes nobody else is attached and
// truncates the -shm, which SIGBUSes any process still mapping it.
const shmDMSOffset = 128

// TestOpenKeepsShmDMSLock regresses the production SIGBUS in walFindFrame:
// Open must not close a stray fd on the db/-wal/-shm after SQLite has them open,
// because close(2) silently releases every POSIX lock this process holds on them.
func TestOpenKeepsShmDMSLock(t *testing.T) {
	if os.Getenv("SB_SHM_PROBE") != "" {
		t.Skip("helper mode")
	}
	path := filepath.Join(t.TempDir(), "sb.db")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer s.Close()
	if _, err := s.Append(context.Background(), mkMsg("whatsapp", "m1", "c1", "hi", time.Now()), nil); err != nil {
		t.Fatalf("append: %v", err)
	}
	// Probe from ANOTHER process: F_GETLK only reports conflicts with other processes.
	cmd := exec.Command(os.Args[0], "-test.run=^TestShmDMSProbeHelper$")
	cmd.Env = append(os.Environ(), "SB_SHM_PROBE="+path+"-shm")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("probe failed: %v\n%s", err, out)
	}
}

func TestShmDMSProbeHelper(t *testing.T) {
	shm := os.Getenv("SB_SHM_PROBE")
	if shm == "" {
		t.Skip("only runs as a subprocess of TestOpenKeepsShmDMSLock")
	}
	f, err := os.OpenFile(shm, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open shm: %v", err)
	}
	defer f.Close() // safe: this probe process holds no locks of its own
	lk := syscall.Flock_t{Type: syscall.F_WRLCK, Whence: 0, Start: shmDMSOffset, Len: 1}
	if err := syscall.FcntlFlock(f.Fd(), syscall.F_GETLK, &lk); err != nil {
		t.Fatalf("F_GETLK: %v", err)
	}
	if lk.Type == syscall.F_UNLCK {
		t.Fatalf("writer process no longer holds the -shm DMS lock: a new opener would truncate -shm under its mmap (SIGBUS)")
	}
}
