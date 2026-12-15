package store

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

// A store from before Dec 2026 (outcome columns role and role_model, watcher specs with the role or specialist keys)
// is migrated at open: the columns are renamed with their values, each spec gets a new version with the subagent
// keys (a deleted one stays deleted), and earlier versions are left as history.
func TestSubagentMigration(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sb.db")
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`ALTER TABLE watch_outcomes RENAME COLUMN subagent TO role`,
		`ALTER TABLE watch_outcomes RENAME COLUMN subagent_model TO role_model`,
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
	mid := `{"match":"true","action":"wake","specialist":"base-verifier","specialist_model":"opus"}`
	if _, err := st.PutWatchObject(ctx, "bot", WatchKindWatcher, "mid", []byte(mid), false, "bot", "create", "", -1); err != nil {
		t.Fatal(err)
	}
	st.Close()

	for round := 0; round < 2; round++ { // the second open finds nothing to do
		st, err = Open(path)
		if err != nil {
			t.Fatal(err)
		}
		cols, _ := st.columnsOf("watch_outcomes")
		if cols["role"] || cols["role_model"] || cols["specialist"] || cols["specialist_model"] || !cols["subagent"] || !cols["subagent_model"] {
			t.Fatalf("columns: %v", cols)
		}
		outs, err := st.Outcomes(ctx, OutcomeQuery{Subscriber: "bot"})
		if err != nil || len(outs) != 1 || outs[0].Subagent != "base-verifier" || outs[0].SubagentModel != "opus" {
			t.Fatalf("outcomes: %+v %v", outs, err)
		}
		objs, _ := st.WatchObjects(ctx, "bot", WatchKindWatcher, true)
		if len(objs) != 3 {
			t.Fatalf("objects: %d", len(objs))
		}
		for _, o := range objs {
			switch o.Name {
			case "verifier":
				want := `{"description":"Starts a task (role x)","priority":2,"match":"true","action":"wake","subagent":"base-verifier","subagent_model":"opus"}`
				if string(o.Spec) != want || o.Version != 2 {
					t.Fatalf("round %d: v%d %s", round, o.Version, o.Spec)
				}
			case "gone":
				if !o.Deleted || o.Version != 2 || !strings.Contains(string(o.Spec), `"subagent":"base-verifier"`) {
					t.Fatalf("round %d deleted: v%d deleted=%v %s", round, o.Version, o.Deleted, o.Spec)
				}
			case "mid":
				if string(o.Spec) != `{"match":"true","action":"wake","subagent":"base-verifier","subagent_model":"opus"}` || o.Version != 2 {
					t.Fatalf("round %d: v%d %s", round, o.Version, o.Spec)
				}
			}
		}
		st.Close()
	}
}

func TestRenameSubagentKeys(t *testing.T) {
	for in, want := range map[string]string{
		`{"match":"true","role":"a"}`:                  `{"match":"true","subagent":"a"}`,
		`{"role":"a","subagent":"b","role_model":"x"}`: `{"subagent":"b","subagent_model":"x"}`,
		`{"match":".role == \"role\""}`:                `{"match":".role == \"role\""}`,
		`{"specialist":"a","specialist_model":"x"}`:    `{"subagent":"a","subagent_model":"x"}`,
		`{"role":"a","specialist":"b"}`:                `{"subagent":"a"}`,
	} {
		out, _, err := RenameSubagentKeys([]byte(in))
		if err != nil || string(out) != want {
			t.Fatalf("%s → %s (%v), want %s", in, out, err, want)
		}
	}
}
