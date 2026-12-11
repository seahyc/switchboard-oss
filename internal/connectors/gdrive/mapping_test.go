package gdrive

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestMentions(t *testing.T) {
	got := Mentions("@ana@example.com can you check? +Bot@Example.com please, cc @ana@example.com. mail me at x@example.com")
	want := []string{"ana@example.com", "bot@example.com"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Mentions = %v, want %v", got, want)
	}
	if got := Mentions("no tags here, just a@b"); got != nil {
		t.Fatalf("Mentions = %v", got)
	}
}

func TestChatIDRoundTrip(t *testing.T) {
	id := chatID("bot@example.com", "1AbC-d_e")
	acc, f, ok := parseChatID(id)
	if !ok || acc != "bot@example.com" || f != "1AbC-d_e" {
		t.Fatalf("parse(%q) = %q %q %v", id, acc, f, ok)
	}
	for _, bad := range []string{"gmail:a:b", "gdrive:", "gdrive:nofile", "gdrive:a:"} {
		if _, _, ok := parseChatID(bad); ok {
			t.Fatalf("parsed %q", bad)
		}
	}
}

func TestLink(t *testing.T) {
	cases := map[string]string{
		"application/vnd.google-apps.presentation": "https://docs.google.com/presentation/d/F/edit?disco=C",
		"application/pdf":                          "https://drive.google.com/file/d/F/view?disco=C",
	}
	for mime, want := range cases {
		if got := Link("F", mime, "C"); got != want {
			t.Fatalf("Link(%s) = %s", mime, got)
		}
	}
}

func TestEmailByName(t *testing.T) {
	list := []Permission{
		{Type: "user", Email: "ana@example.com", DisplayName: "Ana"},
		{Type: "user", Email: "cy@example.com", DisplayName: "Cy"},
		{Type: "user", Email: "cy2@example.com", DisplayName: "cy"},
		{Type: "user", Email: "old@example.com", DisplayName: "Old", Deleted: true},
		{Type: "anyone", DisplayName: "Anyone"},
	}
	for name, want := range map[string]string{"Ana": "ana@example.com", " ana ": "ana@example.com", "Cy": "", "Old": "", "Anyone": "", "": ""} {
		if got := emailByName(list, name); got != want {
			t.Fatalf("emailByName(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestLoadCredentials(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	one := write("one.json", `{"type":"authorized_user","email":"Bot@Example.com","refresh_token":"r","client_id":"i","client_secret":"s","token_uri":"https://oauth2.googleapis.com/token","scopes":["https://www.googleapis.com/auth/drive"]}`)
	got, err := loadCredentials(one)
	if err != nil || len(got) != 1 || got[0].Email != "bot@example.com" || !got[0].hasDriveReadScope() {
		t.Fatalf("authorized_user: %+v %v", got, err)
	}
	list := write("list.json", `[{"email":"a@example.com","refresh_token":"r","client_id":"i","client_secret":"s","scopes":["https://www.googleapis.com/auth/drive.readonly"]},{"email":"b@example.com","refresh_token":"r","client_id":"i","client_secret":"s"}]`)
	got, err = loadCredentials(list)
	if err != nil || len(got) != 2 || got[0].TokenURI != defaultTokenURI || !got[1].hasDriveReadScope() {
		t.Fatalf("list: %+v %v", got, err)
	}
	for name, body := range map[string]string{
		"uri.json":  `[{"email":"a@example.com","refresh_token":"r","client_id":"i","client_secret":"s","token_uri":"https://evil.example.com/token"}]`,
		"dup.json":  `[{"email":"a@example.com","refresh_token":"r","client_id":"i","client_secret":"s"},{"email":"A@example.com","refresh_token":"r","client_id":"i","client_secret":"s"}]`,
		"miss.json": `[{"email":"a@example.com","client_id":"i","client_secret":"s"}]`,
		"none.json": `[]`,
	} {
		if _, err := loadCredentials(write(name, body)); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	open := filepath.Join(dir, "open.json")
	_ = os.WriteFile(open, []byte(`[]`), 0o644)
	if _, err := loadCredentials(open); err == nil {
		t.Fatal("a world-readable credentials file accepted")
	}
}
