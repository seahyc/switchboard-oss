package larktask

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/seahyc/switchboard-oss/internal/privatefs"
)

// DefaultStatePath is where the connector remembers the tasks it has seen.
func DefaultStatePath() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".switchboard", "larktask-state.json")
}

// taskState is what the connector remembers about one task.
type taskState struct {
	Summary string `json:"summary,omitempty"`
	URL     string `json:"url,omitempty"`
	// Listed: the list fingerprint (tasklist listings carry no updated_at).
	Listed    string `json:"listed,omitempty"`
	UpdatedAt string `json:"updated_at,omitempty"`
	// Fields: the version last emitted (fields()); nil until the task was read in full.
	Fields map[string]string `json:"fields,omitempty"`
	// Comments: comment id -> updated_at of the version last emitted.
	Comments map[string]string `json:"comments,omitempty"`
	// Quiet: first seen in a source's first listing. The task and the comments it
	// has when they are first read are remembered, not emitted (Backfill is the history path).
	Quiet bool `json:"quiet,omitempty"`
	Open  bool `json:"open"`
	// Activity: the newest change or comment seen. It decides how often the task is polled.
	Activity     time.Time `json:"activity,omitzero"`
	LastRead     time.Time `json:"last_read,omitzero"`
	LastComments time.Time `json:"last_comments,omitzero"`
	Gone         bool      `json:"gone,omitempty"`
}

type stateFile struct {
	// Self: the account the state belongs to. Another account's state is not reused.
	Self string `json:"self,omitempty"`
	// Bootstrapped: sources ("tasklist:<guid>", "my_tasks") whose first listing was remembered.
	Bootstrapped map[string]bool `json:"bootstrapped,omitempty"`
	// Cursor: the update time (microseconds) up to which changes were read (API.Updated).
	Cursor string                `json:"cursor,omitempty"`
	Tasks  map[string]*taskState `json:"tasks,omitempty"`
}

type stateStore struct {
	path string
	sf   stateFile
}

func newStateStore(path string) (*stateStore, error) {
	if path == "" {
		path = DefaultStatePath()
	}
	s := &stateStore{path: path}
	b, err := privatefs.ReadSecret(path)
	switch {
	case os.IsNotExist(err):
	case err != nil:
		return nil, fmt.Errorf("larktask: read state %s: %w", path, err)
	default:
		if err := json.Unmarshal(b, &s.sf); err != nil {
			return nil, fmt.Errorf("larktask: parse state %s: %w", path, err)
		}
	}
	if s.sf.Bootstrapped == nil {
		s.sf.Bootstrapped = map[string]bool{}
	}
	if s.sf.Tasks == nil {
		s.sf.Tasks = map[string]*taskState{}
	}
	return s, nil
}

// forSelf resets the state when it belongs to another account.
func (s *stateStore) forSelf(self string) {
	if s.sf.Self != self {
		s.sf = stateFile{Self: self, Bootstrapped: map[string]bool{}, Tasks: map[string]*taskState{}}
	}
}

func (s *stateStore) task(guid string) *taskState {
	t := s.sf.Tasks[guid]
	if t == nil {
		t = &taskState{Comments: map[string]string{}}
		s.sf.Tasks[guid] = t
	}
	if t.Comments == nil {
		t.Comments = map[string]string{}
	}
	return t
}

func (s *stateStore) save() error {
	b, err := json.Marshal(s.sf)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return err
	}
	return privatefs.WriteFile(s.path, b)
}

// prune forgets closed or deleted tasks with no activity for a long time.
func (s *stateStore) prune(now time.Time, keep time.Duration) {
	for g, t := range s.sf.Tasks {
		last := t.Activity
		if t.LastRead.After(last) {
			last = t.LastRead
		}
		if (!t.Open || t.Gone) && now.Sub(last) > keep {
			delete(s.sf.Tasks, g)
		}
	}
}
