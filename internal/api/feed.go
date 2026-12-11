package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// principal is who presented the request's credential: a name that keys its
// feed cursors, and the scope of what it may see (nil: everything).
type principal struct {
	Name  string
	Scope *store.Scope
}

type principalKey struct{}

func withPrincipal(ctx context.Context, p principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// principalOf returns the request's principal. A request that did not pass
// through SecureHandler (in-process tests) is the unscoped "local".
func principalOf(r *http.Request) principal {
	if p, ok := r.Context().Value(principalKey{}).(principal); ok {
		return p
	}
	return principal{Name: "local"}
}

// maxFeedWait bounds a long poll.
const maxFeedWait = 30 * time.Second

// handleFeed reads the durable feed: GET /feed?after=<seq>&limit=<n>&wait=<seconds>.
// Without after, a named cursor (cursor=<name>) supplies the position; a cursor
// never acknowledged starts at the head (start=latest, the default) or at the
// beginning (start=earliest). wait long-polls up to 30 seconds when nothing is
// new. The response's next is what to acknowledge once the page is processed.
func (s *Server) handleFeed(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	p := principalOf(r)
	st := s.be.Store()
	var after int64
	switch {
	case q.Get("after") != "":
		n, err := strconv.ParseInt(q.Get("after"), 10, 64)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("after must be a seq (a whole number, 0 or more)"))
			return
		}
		after = n
	case q.Get("cursor") != "":
		seq, ok, err := st.FeedCursor(r.Context(), p.Name, q.Get("cursor"))
		if errors.Is(err, store.ErrBadCursor) {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
		switch {
		case ok:
			after = seq
		case q.Get("start") == "earliest":
			after = 0
		case q.Get("start") == "" || q.Get("start") == "latest":
			head, err := st.FeedHead(r.Context())
			if err != nil {
				writeErr(w, http.StatusInternalServerError, err)
				return
			}
			after = head
		default:
			writeErr(w, http.StatusBadRequest, fmt.Errorf("start is earliest or latest"))
			return
		}
	default:
		writeErr(w, http.StatusBadRequest, fmt.Errorf("after or cursor required"))
		return
	}
	limit := parseInt(q.Get("limit"), 100)
	wait := time.Duration(parseInt(q.Get("wait"), 0)) * time.Second
	wait = min(max(wait, 0), maxFeedWait)

	changed := st.FeedChanged() // before reading, so a write in between still wakes us
	page, err := st.Feed(r.Context(), after, limit, p.Scope)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if len(page.Entries) == 0 && wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-changed:
			page, err = st.Feed(r.Context(), page.Next, limit, p.Scope)
			if err != nil {
				writeErr(w, http.StatusInternalServerError, err)
				return
			}
		case <-timer.C:
		case <-r.Context().Done():
			return
		}
	}
	writeJSON(w, page)
}

// FeedAck is the body of POST /feed/ack.
type FeedAck struct {
	Cursor string `json:"cursor"`
	Seq    int64  `json:"seq"`
}

// handleFeedAck stores the caller's named cursor: POST /feed/ack {"cursor","seq"}.
// A cursor belongs to the credential that set it; setting an earlier seq replays.
func (s *Server) handleFeedAck(w http.ResponseWriter, r *http.Request) {
	var body FeedAck
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("body: %w", err))
		return
	}
	st := s.be.Store()
	head, err := st.FeedHead(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if body.Seq > head {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("seq %d is past the feed head %d", body.Seq, head))
		return
	}
	if err := st.SetFeedCursor(r.Context(), principalOf(r).Name, body.Cursor, body.Seq); err != nil {
		if errors.Is(err, store.ErrBadCursor) {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, map[string]int64{"seq": body.Seq})
}

// handleFeedCursors lists cursors and their lag: the caller's own, or every
// subscriber's for the administrator.
func (s *Server) handleFeedCursors(w http.ResponseWriter, r *http.Request) {
	p := principalOf(r)
	who := p.Name
	if p.Name == RoleAdmin || p.Name == "local" {
		who = r.URL.Query().Get("subscriber")
	}
	cs, err := s.be.Store().FeedCursors(r.Context(), who)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, cs)
}

// handleAccounts lists the connected accounts the archive has events from,
// limited to the caller's scope.
func (s *Server) handleAccounts(w http.ResponseWriter, r *http.Request) {
	accs, err := s.be.Store().Accounts(r.Context(), principalOf(r).Scope)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, accs)
}
