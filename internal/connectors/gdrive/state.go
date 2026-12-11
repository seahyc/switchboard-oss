package gdrive

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/seahyc/switchboard-oss/internal/privatefs"
)

// DefaultStatePath is where the connector keeps its cursors.
func DefaultStatePath() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".switchboard", "gdrive-state.json")
}

// fileState is what the connector remembers about one watched file.
type fileState struct {
	Name     string `json:"name,omitempty"`
	MimeType string `json:"mime,omitempty"`
	// Activity is the newest edit or comment activity seen: it decides how often
	// the file is polled, and when it is dropped from the watch set.
	Activity time.Time `json:"activity"`
	// Since: posts created before it were already there when the file was first
	// watched. They are remembered, not emitted (Backfill is the history path).
	Since time.Time `json:"since"`
	// Cursor is when the last successful comment poll started.
	Cursor   time.Time `json:"cursor,omitzero"`
	LastFull time.Time `json:"last_full,omitzero"`
	// Posts maps each post (comment id, or comment/reply id) to the fingerprint
	// of the text last emitted for it: a changed fingerprint is an edit.
	Posts map[string]string `json:"posts,omitempty"`
	// Authors maps a post to the Google account that wrote it ("people/<id>"),
	// as the Drive Activity API told it (authors.go).
	Authors map[string]string `json:"authors,omitempty"`
	// Held: new posts not emitted yet while their author is looked up, with their
	// creation time.
	Held map[string]time.Time `json:"held,omitempty"`
	// Unverified: posts emitted without a verified author, with their creation
	// time; looked up again until ReresolveFor has passed.
	Unverified map[string]time.Time `json:"unverified,omitempty"`
	// LastLookup is when the unverified posts were last looked up.
	LastLookup time.Time `json:"last_lookup,omitzero"`
}

// oldestPending is the creation time of the oldest post still held or being
// looked up; zero when there is none.
func (fs *fileState) oldestPending() time.Time {
	var oldest time.Time
	for _, m := range []map[string]time.Time{fs.Held, fs.Unverified} {
		for _, t := range m {
			if oldest.IsZero() || t.Before(oldest) {
				oldest = t
			}
		}
	}
	return oldest
}

type accountState struct {
	PageToken string                `json:"page_token,omitempty"`
	Files     map[string]*fileState `json:"files,omitempty"`
	// LastChanges is when the changes feed was last read: a share newer than
	// it (less a little skew) is new.
	LastChanges time.Time `json:"last_changes,omitzero"`
	// Shared: files already reported shared with the account, by when.
	Shared map[string]time.Time `json:"shared,omitempty"`
	// Edited: when a "modified" event was last emitted per file (edits are
	// coalesced to one per EditEvery).
	Edited map[string]time.Time `json:"edited,omitempty"`
}

type stateFile struct {
	Accounts map[string]*accountState `json:"accounts"`
}

// stateStore persists every account's cursors in one private file. It has no
// lock of its own: the connector's lock guards every read and write of it.
type stateStore struct {
	path string
	sf   stateFile
}

func newStateStore(path string) (*stateStore, error) {
	if path == "" {
		path = DefaultStatePath()
	}
	s := &stateStore{path: path, sf: stateFile{Accounts: map[string]*accountState{}}}
	b, err := privatefs.ReadSecret(path)
	if err != nil {
		if os.IsNotExist(err) {
			return s, nil
		}
		return nil, fmt.Errorf("gdrive: read state %s: %w", path, err)
	}
	if err := json.Unmarshal(b, &s.sf); err != nil {
		return nil, fmt.Errorf("gdrive: parse state %s: %w", path, err)
	}
	if s.sf.Accounts == nil {
		s.sf.Accounts = map[string]*accountState{}
	}
	return s, nil
}

// account returns an account's state, created empty on first use. The caller
// holds the connector's lock.
func (s *stateStore) account(addr string) *accountState {
	a := s.sf.Accounts[addr]
	if a == nil {
		a = &accountState{}
		s.sf.Accounts[addr] = a
	}
	if a.Files == nil {
		a.Files = map[string]*fileState{}
	}
	return a
}

// marshal encodes the state; the caller holds the connector's lock.
func (s *stateStore) marshal() ([]byte, error) { return json.Marshal(s.sf) }

// write stores an encoded state atomically.
func (s *stateStore) write(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	if dir := filepath.Dir(s.path); dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	return privatefs.WriteFile(s.path, b)
}
