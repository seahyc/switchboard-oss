package gdrive

import (
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

func TestFileActivitySharesEditsRemovals(t *testing.T) {
	d := newFakeDrive(bot)
	h := newHarness(t, Config{}, d)
	h.tick(t, bot) // stores the cursor: nothing reported for what came before

	at := h.clock.add(time.Minute)
	ana := Person{Name: "Ana", Email: "ana@example.com"}
	d.change(File{ID: "deck", Name: "Board deck", MimeType: "application/vnd.google-apps.presentation", Modified: at, SharedWithMe: at, SharingUser: ana}, at)
	d.change(File{ID: "pic", Name: "photo.png", MimeType: "image/png", Modified: at, LastModifier: Person{Name: "Bot", Email: bot, Me: true}}, at)
	got := activityOnly(h.tick(t, bot))
	if len(got) != 2 {
		t.Fatalf("want a share and an edit, got %v", ids(got))
	}
	share, edit := got[0], got[1]
	if !strings.Contains(share.ID, ":deck:shared:") || share.Sender.Email != "ana@example.com" || share.Sender.PlatformUserID != "ana@example.com" || share.Kind != event.KindSystem ||
		share.Text != `Ana shared the presentation "Board deck" with you` || share.ChatID != "gdrive:"+bot+":deck" {
		t.Fatalf("share: %+v", share)
	}
	if r := gotRaw(t, share); r.Change != "shared_with_me" || r.FileName != "Board deck" {
		t.Fatalf("share raw: %+v", r)
	}
	if !strings.Contains(edit.ID, ":pic:modified:") || !edit.Sender.IsSelf || gotRaw(t, edit).Change != "modified" {
		t.Fatalf("edit by the account itself: %+v", edit)
	}

	// Autosave: further edits within EditEvery are coalesced; a later one is reported.
	at = h.clock.add(time.Minute)
	d.change(File{ID: "deck", Name: "Board deck", MimeType: "application/vnd.google-apps.presentation", Modified: at, SharedWithMe: at.Add(-time.Minute), SharingUser: ana, LastModifier: ana}, at)
	if got := activityOnly(h.tick(t, bot)); len(got) != 1 || !strings.Contains(got[0].ID, ":deck:modified:") {
		t.Fatalf("first edit after the share is reported once, got %v", ids(got))
	}
	at = h.clock.add(time.Minute)
	d.change(File{ID: "deck", Name: "Board deck", MimeType: "application/vnd.google-apps.presentation", Modified: at, LastModifier: ana}, at)
	if got := activityOnly(h.tick(t, bot)); len(got) != 0 {
		t.Fatalf("an edit within EditEvery is coalesced, got %v", ids(got))
	}
	at = h.clock.add(EditEvery)
	d.change(File{ID: "deck", Name: "Board deck", MimeType: "application/vnd.google-apps.presentation", Modified: at, LastModifier: ana}, at)
	if got := activityOnly(h.tick(t, bot)); len(got) != 1 {
		t.Fatalf("an edit after EditEvery is reported, got %v", ids(got))
	}
	// Removal.
	at = h.clock.add(time.Minute)
	d.change(File{ID: "deck", Name: "Board deck", MimeType: "application/vnd.google-apps.presentation", Trashed: true}, at)
	if got := activityOnly(h.tick(t, bot)); len(got) != 1 || !strings.Contains(got[0].ID, ":deck:removed:") {
		t.Fatalf("removal: %v", ids(got))
	}
	// Nothing is emitted twice.
	if got := activityOnly(h.tick(t, bot)); len(got) != 0 {
		t.Fatalf("repeat: %v", ids(got))
	}
}

func activityOnly(msgs []event.Message) []event.Message {
	var out []event.Message
	for _, m := range msgs {
		if m.Kind == event.KindSystem && strings.Contains(string(m.Raw), `"change"`) {
			out = append(out, m)
		}
	}
	return out
}
