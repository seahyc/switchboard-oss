package media

import (
	"context"
	"sync"
	"time"
)

// Free-disk-space floor. Media downloads must never push the filesystem that
// holds the media root below max(minFreeFraction*total, minFreeBytes) available
// to unprivileged users (Bavail, not Bfree: root-reserved blocks aren't ours).
const (
	defaultMinFreeFraction = 0.15
	defaultMinFreeBytes    = 5 << 30 // 5 GiB
	floorWarnEvery         = time.Minute
	errBelowFloor          = "disk free below floor"
)

// statfsFunc reports total and unprivileged-available bytes of the filesystem
// containing path. Injectable so tests don't depend on the real disk.
type statfsFunc func(path string) (total, avail uint64, err error)

// Process-wide defaults, used when Config leaves the floor fields zero. They stay
// zero (floor off) until SetMinFree is called, so only the daemon entrypoint
// (whose flags default to 15% / 5 GiB) opts in; other packages' tests that build
// a Manager are unaffected by the host disk. They let
// the daemon entrypoint set the floor from flags without every intermediate
// config struct carrying the fields. Set once at startup, before NewManager.
var (
	pkgMinFreeFraction float64 // 0 until SetMinFree: embedders/tests that don't opt in see no floor
	pkgMinFreeBytes    int64
	pkgStatfs          = statfsFunc(realStatfs)
)

// SetMinFree sets the process-wide floor defaults (call before NewManager).
// fraction in [0,1) and bytes >= 0; a negative value leaves that term at its
// default. Zero for both terms disables the floor.
func SetMinFree(fraction float64, bytes int64) {
	if fraction >= 0 && fraction < 1 {
		pkgMinFreeFraction = fraction
	}
	if bytes >= 0 {
		pkgMinFreeBytes = bytes
	}
}

type diskState struct {
	mu       sync.Mutex
	inflight int64 // bytes reserved by downloads currently in progress
	lastWarn time.Time
}

// floorBytes is the free-space floor for a filesystem of the given total size.
func (m *Manager) floorBytes(total uint64) int64 {
	f := int64(m.cfg.MinFreeFraction * float64(total))
	if m.cfg.MinFreeBytes > f {
		f = m.cfg.MinFreeBytes
	}
	return f
}

func (m *Manager) floorEnabled() bool {
	return m.cfg.MinFreeFraction > 0 || m.cfg.MinFreeBytes > 0
}

// probe returns total, avail and the floor for the media root's filesystem.
func (m *Manager) probe() (total, avail uint64, floor int64, err error) {
	total, avail, err = m.statfs(m.cfg.Root)
	if err != nil {
		return 0, 0, 0, err
	}
	return total, avail, m.floorBytes(total), nil
}

// effectiveCap = min(configured cap, usage + free - floor), clamped at 0. The
// disk can't hold more media than that without breaching the floor. On probe
// failure (or floor disabled) the configured cap is returned.
func (m *Manager) effectiveCap(usage int64) int64 {
	if !m.floorEnabled() {
		return m.cfg.CapBytes
	}
	_, avail, floor, err := m.probe()
	if err != nil {
		return m.cfg.CapBytes
	}
	c := usage + int64(avail) - floor
	if c < 0 {
		c = 0
	}
	return min(m.cfg.CapBytes, c)
}

// warnFloor logs a WARN at most once per minute.
func (m *Manager) warnFloor(msg string, args ...any) {
	m.disk.mu.Lock()
	ok := time.Since(m.disk.lastWarn) >= floorWarnEvery
	if ok {
		m.disk.lastWarn = time.Now()
	}
	m.disk.mu.Unlock()
	if ok {
		m.log.Warn(msg, args...)
	}
}

// reserveSpace admits a download only if, after accounting for every download
// already in flight plus this item's size (row size when known, otherwise the
// per-file ceiling as the worst case), free space stays at or above the floor.
// If short, it first evicts oldest-by-recency media (same policy as the cap) and
// re-checks. On success the caller MUST call release when the download ends
// (the bytes then show up in the real statfs). A probe error fails closed.
func (m *Manager) reserveSpace(ctx context.Context, size int64) (release func(), err error) {
	if !m.floorEnabled() {
		return func() {}, nil
	}
	need := size
	if need <= 0 || need > m.cfg.PerFileMax {
		need = m.cfg.PerFileMax
	}
	evicted := false
	for {
		m.disk.mu.Lock()
		total, avail, floor, perr := m.probe()
		if perr != nil {
			m.disk.mu.Unlock()
			m.warnFloor("media: statfs failed; deferring downloads", "err", perr)
			return nil, errDeferred
		}
		short := floor + need + m.disk.inflight - int64(avail)
		if short <= 0 {
			m.disk.inflight += need
			m.disk.mu.Unlock()
			return func() {
				m.disk.mu.Lock()
				m.disk.inflight -= need
				m.disk.mu.Unlock()
			}, nil
		}
		m.disk.mu.Unlock()
		if evicted || ctx.Err() != nil {
			m.warnFloor("media: "+errBelowFloor+"; download deferred",
				"avail_bytes", avail, "total_bytes", total, "floor_bytes", floor, "need_bytes", need)
			return nil, errDeferred
		}
		evicted = true
		if m.evictBytes(ctx, short) == 0 {
			// nothing evictable: loop once more only to produce the warning
			continue
		}
	}
}

// evictBytes evicts oldest-by-message media to free at least n bytes of stored
// blobs; returns bytes actually freed.
func (m *Manager) evictBytes(ctx context.Context, n int64) int64 {
	total, err := m.st.StoredBytes(ctx)
	if err != nil || total <= 0 {
		return 0
	}
	return m.evictTo(ctx, max(0, total-n), "free disk below floor")
}

// deferMedia keeps a pending row pending (so the worker retries it once space
// frees up) and records why. Only touches rows still pending.
func (m *Manager) deferMedia(ctx context.Context, id string) {
	_, _ = m.st.DB().ExecContext(ctx,
		`UPDATE media SET err=? WHERE id=? AND status='pending'`, errBelowFloor, id)
}
