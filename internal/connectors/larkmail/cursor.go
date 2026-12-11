package larkmail

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/seahyc/switchboard-oss/internal/privatefs"
)

// cursor is the per-folder record of message ids already read, newest first.
// Lark Mail's list has no change token or date filter, so the ids are the
// position: a poll pages back until it meets one it knows.
type cursor struct {
	path string
	mu   sync.Mutex

	Version int                 `json:"version"`
	Folders map[string][]string `json:"folders"`
}

func loadCursor(path string) (*cursor, error) {
	c := &cursor{path: path, Version: 1, Folders: map[string][]string{}}
	if path == "" {
		return c, nil
	}
	b, err := privatefs.ReadSecret(path)
	if err != nil {
		if os.IsNotExist(err) {
			return c, nil
		}
		return nil, fmt.Errorf("larkmail: read cursor %s: %w", path, err)
	}
	if err := json.Unmarshal(b, c); err != nil {
		return nil, fmt.Errorf("larkmail: parse cursor %s: %w", path, err)
	}
	if c.Folders == nil {
		c.Folders = map[string][]string{}
	}
	return c, nil
}

// has reports whether the folder has been read before.
func (c *cursor) has(folder string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.Folders[folder]
	return ok
}

// record puts ids (newest first) in front of the folder's list, keeps the
// newest cursorPerFolder, and saves.
func (c *cursor) record(folder string, ids []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.Folders[folder]
	have := make(map[string]bool, len(ids))
	merged := make([]string, 0, len(ids)+len(old))
	for _, list := range [][]string{ids, old} {
		for _, id := range list {
			if !have[id] {
				have[id] = true
				merged = append(merged, id)
			}
		}
	}
	if len(merged) > cursorPerFolder {
		merged = merged[:cursorPerFolder]
	}
	c.Folders[folder] = merged
	if c.path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(c.path), 0o700); err != nil {
		return err
	}
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	return privatefs.WriteFile(c.path, b)
}
