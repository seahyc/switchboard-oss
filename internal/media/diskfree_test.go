//go:build unix

package media

import (
	"context"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

// The real disk must never influence tests: default every Manager to an ample
// fake probe. Floor tests install their own.
func TestMain(m *testing.M) {
	pkgStatfs = func(string) (uint64, uint64, error) { return 1 << 40, 1 << 40, nil }
	os.Exit(m.Run())
}

const gib = int64(1 << 30)

// diskFake models a disk of `total` bytes holding `other` non-media bytes plus
// whatever is under root, so evicting blobs genuinely frees space.
type diskFake struct {
	mu           sync.Mutex
	total        int64
	other        int64
	root         string
	bfreeExtra   int64 // root-reserved blocks: in Bfree but NOT in Bavail
	minAvailSeen int64
}

func (d *diskFake) statfs(string) (uint64, uint64, error) {
	// De-dup by inode: a concurrent tmp->blob rename can otherwise be walked twice.
	var used int64
	seen := map[uint64]bool{}
	_ = filepath.WalkDir(d.root, func(_ string, e fs.DirEntry, err error) error {
		if err == nil && !e.IsDir() {
			if fi, ierr := e.Info(); ierr == nil {
				if st, ok := fi.Sys().(*syscall.Stat_t); ok {
					if seen[uint64(st.Ino)] {
						return nil
					}
					seen[uint64(st.Ino)] = true
				}
				used += fi.Size()
			}
		}
		return nil
	})
	d.mu.Lock()
	defer d.mu.Unlock()
	avail := d.total - d.other - used - d.bfreeExtra
	if d.minAvailSeen == 0 || avail < d.minAvailSeen {
		d.minAvailSeen = avail
	}
	return uint64(d.total), uint64(avail), nil
}

func floorCfg() Config {
	return Config{CapBytes: 100 * gib, PerFileMax: 1 << 20, MinFreeFraction: 0.15, MinFreeBytes: 1}
}

// TestFloor_NeverStartsDownloadBelowFloor: with free space at/below the floor and
// nothing evictable, the downloader is never called and the row stays pending.
func TestFloor_NeverStartsDownloadBelowFloor(t *testing.T) {
	m, st, fd := newMgr(t, floorCfg())
	// total 1000 B, floor 150 B, free 100 B -> below floor.
	m.statfs = func(string) (uint64, uint64, error) { return 1000, 100, nil }
	ctx := context.Background()
	seedChat(t, st, "whatsapp:imp", "important")
	fd.data["r1"] = make([]byte, 10)
	enqueue(t, st, "m1", "whatsapp:imp", "r1", time.Now())
	m.drain(ctx)
	if fd.calls != 0 {
		t.Fatalf("downloader called %d times below floor; must be 0", fd.calls)
	}
	row, _, _ := st.MediaByID(ctx, "m1")
	if row.Status != "pending" {
		t.Fatalf("status = %q, want pending (retryable)", row.Status)
	}
	var e string
	_ = st.DB().QueryRow(`SELECT err FROM media WHERE id='m1'`).Scan(&e)
	if e != errBelowFloor {
		t.Fatalf("err = %q, want %q", e, errBelowFloor)
	}
}

// TestFloor_ItemSizeAccounted: free is above the floor, but the item's known size
// would cross it -> no download. A smaller item that fits is admitted.
func TestFloor_ItemSizeAccounted(t *testing.T) {
	m, st, fd := newMgr(t, floorCfg())
	m.statfs = func(string) (uint64, uint64, error) { return 1000, 200, nil } // floor 150, headroom 50
	ctx := context.Background()
	if rel, err := m.reserveSpace(ctx, 60); err == nil {
		rel()
		t.Fatal("60B item admitted with only 50B of headroom above floor")
	}
	rel, err := m.reserveSpace(ctx, 50)
	if err != nil {
		t.Fatalf("50B item should fit exactly at the floor: %v", err)
	}
	// Concurrent in-flight reservation shrinks headroom to 0.
	if r2, err := m.reserveSpace(ctx, 1); err == nil {
		r2()
		t.Fatal("second download admitted though in-flight reservation uses all headroom")
	}
	rel()
	if r3, err := m.reserveSpace(ctx, 1); err != nil {
		t.Fatalf("after release headroom should return: %v", err)
	} else {
		r3()
	}
	_, _ = st, fd
}

// TestFloor_EvictsThenDownloads: below floor with stored media -> evict oldest
// until above floor, then download; free space never ends below the floor.
func TestFloor_EvictsThenDownloads(t *testing.T) {
	cfg := floorCfg()
	cfg.PerFileMax = 100
	m, st, fd := newMgr(t, cfg)
	disk := &diskFake{total: 1000, other: 600, root: m.cfg.Root} // floor 150
	m.statfs = disk.statfs
	ctx := context.Background()
	seedChat(t, st, "whatsapp:imp", "important")
	base := time.Now().Add(-48 * time.Hour)
	// Pre-store three 100B blobs (oldest first) -> used 300, free 100 (< floor).
	for i, id := range []string{"a", "b", "c"} {
		fd.data["r"+id] = append(make([]byte, 99), byte(i))
		enqueue(t, st, id, "whatsapp:imp", "r"+id, base.Add(time.Duration(i)*time.Hour))
		if err := m.fetchStoreNoFloor(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	fd.data["rnew"] = append(make([]byte, 99), 9)
	enqueue(t, st, "new", "whatsapp:imp", "rnew", time.Now())
	m.drain(ctx)

	row, _, _ := st.MediaByID(ctx, "new")
	if row.Status != "stored" {
		t.Fatalf("new item status = %q, want stored after eviction made room", row.Status)
	}
	a, _, _ := st.MediaByID(ctx, "a")
	if a.Stored {
		t.Fatal("oldest media should have been evicted to make room")
	}
	_, avail, _ := disk.statfs("")
	if int64(avail) < 150 {
		t.Fatalf("final free %d below floor 150", avail)
	}
}

// fetchStoreNoFloor pre-seeds a stored blob while the floor is disabled.
func (m *Manager) fetchStoreNoFloor(ctx context.Context, id string) error {
	cfg := m.cfg
	m.cfg.MinFreeFraction, m.cfg.MinFreeBytes = 0, 0
	defer func() { m.cfg = cfg }()
	row, _, _ := m.st.MediaByID(ctx, id)
	return m.fetchStore(ctx, row, true)
}

// TestFloor_UsesBavailNotBfree: the probe contract is unprivileged-available
// blocks. The fake returns avail already excluding root-reserved space; a gate
// built on Bfree would admit this item, Bavail correctly defers it.
func TestFloor_UsesBavailNotBfree(t *testing.T) {
	m, _, _ := newMgr(t, floorCfg())
	d := &diskFake{total: 1000, other: 800, root: m.cfg.Root, bfreeExtra: 100} // Bfree=200, Bavail=100
	m.statfs = d.statfs
	if rel, err := m.reserveSpace(context.Background(), 1); err == nil {
		rel()
		t.Fatal("admitted based on Bfree-style free space (200) instead of Bavail (100)")
	}
	// And the real probe uses Bavail: sanity check it returns avail <= total.
	total, avail, err := realStatfs(m.cfg.Root)
	if err != nil || avail > total || total == 0 {
		t.Fatalf("realStatfs total=%d avail=%d err=%v", total, avail, err)
	}
}

// TestFloor_ConcurrentDownloadsNeverBreachFloor: many concurrent downloads with
// limited headroom; the minimum free space ever observed stays >= floor.
func TestFloor_ConcurrentDownloadsNeverBreachFloor(t *testing.T) {
	cfg := floorCfg()
	cfg.PerFileMax = 100
	cfg.Concurrency = 8
	m, st, fd := newMgr(t, cfg)
	disk := &diskFake{total: 1000, other: 700, root: m.cfg.Root} // floor 150, free 300 -> room for 1 at 100? 150 headroom
	m.statfs = disk.statfs
	seedChat(t, st, "whatsapp:imp", "important")
	for i := 0; i < 8; i++ {
		id := string(rune('a' + i))
		fd.data["r"+id] = append(make([]byte, 99), byte(i))
		enqueue(t, st, id, "whatsapp:imp", "r"+id, time.Now().Add(time.Duration(i)*time.Minute))
	}
	m.drain(context.Background())
	if disk.minAvailSeen < 150 {
		t.Fatalf("free space dipped to %d, below floor 150", disk.minAvailSeen)
	}
	_, avail, _ := disk.statfs("")
	if int64(avail) < 150 {
		t.Fatalf("final free %d < floor", avail)
	}
}

// TestFloor_EffectiveCap: effective cap = min(cap, usage + free - floor).
func TestFloor_EffectiveCap(t *testing.T) {
	m, _, _ := newMgr(t, Config{CapBytes: 40 * gib, MinFreeFraction: 0.15, MinFreeBytes: 5 * gib})
	m.statfs = func(string) (uint64, uint64, error) { return uint64(460 * gib), uint64(30 * gib), nil }
	// floor = 69 GiB; usage 10 + free 30 - 69 < 0 -> 0
	if got := m.effectiveCap(10 * gib); got != 0 {
		t.Fatalf("cap = %d, want 0", got)
	}
	m.statfs = func(string) (uint64, uint64, error) { return uint64(460 * gib), uint64(100 * gib), nil }
	// usage 10 + 100 - 69 = 41 -> min(40, 41) = 40
	if got := m.effectiveCap(10 * gib); got != 40*gib {
		t.Fatalf("cap = %d, want 40GiB", got)
	}
	m.statfs = func(string) (uint64, uint64, error) { return uint64(460 * gib), uint64(80 * gib), nil }
	// 10 + 80 - 69 = 21
	if got := m.effectiveCap(10 * gib); got != 21*gib {
		t.Fatalf("cap = %d, want 21GiB", got)
	}
	// Floor is the larger of fraction and bytes.
	small := Config{CapBytes: 40 * gib, MinFreeFraction: 0.01, MinFreeBytes: 5 * gib}
	m2, _, _ := newMgr(t, small)
	if f := m2.floorBytes(uint64(100 * gib)); f != 5*gib {
		t.Fatalf("floor = %d, want 5GiB", f)
	}
}

// TestFloor_WarnRateLimited: at most one WARN per minute.
func TestFloor_WarnRateLimited(t *testing.T) {
	m, _, _ := newMgr(t, floorCfg())
	var buf countWriter
	m.log = newCountLogger(&buf)
	m.statfs = func(string) (uint64, uint64, error) { return 1000, 0, nil }
	for i := 0; i < 5; i++ {
		_, _ = m.reserveSpace(context.Background(), 1)
	}
	if buf.n != 1 {
		t.Fatalf("warn lines = %d, want 1", buf.n)
	}
}

// TestFloor_DisabledAndAmple: floor disabled or ample space doesn't gate.
func TestFloor_DisabledAndAmple(t *testing.T) {
	m, _, _ := newMgr(t, Config{CapBytes: gib, MinFreeFraction: 0.15, MinFreeBytes: 1})
	m.statfs = func(string) (uint64, uint64, error) { return 1 << 40, 1 << 39, nil }
	rel, err := m.reserveSpace(context.Background(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	rel()
	m.cfg.MinFreeFraction, m.cfg.MinFreeBytes = 0, 0
	m.statfs = func(string) (uint64, uint64, error) { return 1000, 0, nil }
	if _, err := m.reserveSpace(context.Background(), 1<<20); err != nil {
		t.Fatalf("disabled floor must not gate: %v", err)
	}
}

var _ = io.Discard

type countWriter struct{ n int }

func (c *countWriter) Write(p []byte) (int, error) {
	for _, b := range p {
		if b == '\n' {
			c.n++
		}
	}
	return len(p), nil
}

func newCountLogger(w io.Writer) *slog.Logger { return slog.New(slog.NewTextHandler(w, nil)) }
