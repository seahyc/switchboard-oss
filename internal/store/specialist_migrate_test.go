package store

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

// A store from before Dec 2026 (outcome columns role and role_model, a watcher spec with the role keys) is migrated
// at open: the columns are renamed with their values, the live spec gets a new version with the new keys, and a
// deleted spec is left alone.
func TestSpecialistMigration(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sb.db")
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`ALTER TABLE watch_outcomes RENAME COLUMN specialist TO role`,
		`ALTER TABLE watch_outcomes RENAME COLUMN specialist_model TO role_model`,
		`INSERT INTO watch_outcomes(subscriber, source, seq, event_id, watcher, outcome, role, role_model, at) VALUES ('bot','feed',1,'e1','w','wake','base-verifier','opus','2026-12-15T00:00:00Z')`,
	} {
		if _, err := st.DB().Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	old := `{"description":"Starts a task (role x)","priority":2,"match":"true","action":"wake","role":"base-verifier","role_model":"opus"}`
	if _, err := st.PutWatchObject(ctx, "bot", WatchKindWatcher, "verifier", []byte(old), false, "bot", "create", "", -1); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutWatchObject(ctx, "bot", WatchKindWatcher, "gone", []byte(old), true, "bot", "delete", "", -1); err != nil {
		t.Fatal(err)
	}
	st.Close()

	for round := 0; round < 2; round++ { // the second open finds nothing to do
		st, err = Open(path)
		if err != nil {
			t.Fatal(err)
		}
		cols, _ := st.columnsOf("watch_outcomes")
		if cols["role"] || cols["role_model"] || !cols["specialist"] || !cols["specialist_model"] {
			t.Fatalf("columns: %v", cols)
		}
		outs, err := st.Outcomes(ctx, OutcomeQuery{Subscriber: "bot"})
		if err != nil || len(outs) != 1 || outs[0].Specialist != "base-verifier" || outs[0].SpecialistModel != "opus" {
			t.Fatalf("outcomes: %+v %v", outs, err)
		}
		objs, _ := st.WatchObjects(ctx, "bot", WatchKindWatcher, true)
		if len(objs) != 2 {
			t.Fatalf("objects: %d", len(objs))
		}
		for _, o := range objs {
			switch o.Name {
			case "verifier":
				want := `{"description":"Starts a task (role x)","priority":2,"match":"true","action":"wake","specialist":"base-verifier","specialist_model":"opus"}`
				if string(o.Spec) != want || o.Version != 2 {
					t.Fatalf("round %d: v%d %s", round, o.Version, o.Spec)
				}
			case "gone":
				if !strings.Contains(string(o.Spec), `"role":"base-verifier"`) {
					t.Fatalf("deleted spec rewritten: %s", o.Spec)
				}
			}
		}
		st.Close()
	}
}

func TestRenameSpecialistKeys(t *testing.T) {
	for in, want := range map[string]string{
		`{"match":"true","role":"a"}`:                    `{"match":"true","specialist":"a"}`,
		`{"role":"a","specialist":"b","role_model":"x"}`: `{"specialist":"b","specialist_model":"x"}`,
		`{"match":".role == \"role\""}`:                  `{"match":".role == \"role\""}`,
	} {
		out, _, err := RenameSpecialistKeys([]byte(in))
		if err != nil || string(out) != want {
			t.Fatalf("%s → %s (%v), want %s", in, out, err, want)
		}
	}
}
