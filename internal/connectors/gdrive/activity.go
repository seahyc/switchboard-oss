package gdrive

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// File activity: besides comments, the changes feed says when a file is shared
// with the account, edited, or removed. Each becomes a system message in the
// file's chat, so a subscriber's watchers see shares and edits like any event:
//
//	gdrive:<account>:<fileId>:shared:<shared time>     a file shared with the account
//	gdrive:<account>:<fileId>:modified:<modified time> an edit (one per EditEvery per file)
//	gdrive:<account>:<fileId>:removed:<change time>    removed or trashed
//
// The actor is who Drive names in the file's metadata (sharingUser,
// lastModifyingUser), an account address Google supplies, never a display name.

// EditEvery coalesces a file's edits: autosave changes a file many times a
// minute, so at most one "modified" event per file per EditEvery.
const EditEvery = 15 * time.Minute

// shareSkew: Drive's sharedWithMeTime can trail the change a little.
const shareSkew = 5 * time.Minute

const (
	keepShared = 2000
	keepEdited = 24 * time.Hour
)

// activity turns one poll's changes into events, updating the account's
// memory of what it reported. The first poll after a fresh cursor reports
// nothing (prev is zero).
func activity(account string, st *accountState, changes []Change, prev, now time.Time) []event.Message {
	if st.Shared == nil {
		st.Shared = map[string]time.Time{}
	}
	if st.Edited == nil {
		st.Edited = map[string]time.Time{}
	}
	if prev.IsZero() {
		return nil
	}
	// The newest change per file wins: autosave makes many in one poll.
	last := map[string]int{}
	for i, c := range changes {
		last[c.FileID] = i
	}
	var out []event.Message
	for i, c := range changes {
		if last[c.FileID] != i {
			continue
		}
		at := c.Time
		if at.IsZero() {
			at = now
		}
		f := c.File
		if c.Removed || f == nil || f.Trashed {
			name, mime := "", ""
			if f != nil {
				name, mime = f.Name, f.MimeType
			}
			delete(st.Edited, c.FileID)
			out = append(out, activityMessage(account, c.FileID, name, mime, "removed", at, Person{}, now))
			continue
		}
		if !f.SharedWithMe.IsZero() && f.SharedWithMe.After(prev.Add(-shareSkew)) {
			if _, done := st.Shared[f.ID]; !done {
				st.Shared[f.ID] = f.SharedWithMe
				who := f.SharingUser
				if who.Email == "" && len(f.OwnerAccounts) > 0 {
					who = Person{Email: f.OwnerAccounts[0]}
				}
				out = append(out, activityMessage(account, f.ID, f.Name, f.MimeType, "shared_with_me", f.SharedWithMe, who, now))
				continue
			}
		}
		mod := f.Modified
		if mod.IsZero() {
			mod = at
		}
		if t, ok := st.Edited[f.ID]; ok && mod.Sub(t) < EditEvery {
			continue
		}
		st.Edited[f.ID] = mod
		out = append(out, activityMessage(account, f.ID, f.Name, f.MimeType, "modified", mod, f.LastModifier, now))
	}
	for id, t := range st.Edited {
		if now.Sub(t) > keepEdited {
			delete(st.Edited, id)
		}
	}
	for len(st.Shared) > keepShared {
		var oldID string
		var oldT time.Time
		for id, t := range st.Shared {
			if oldID == "" || t.Before(oldT) {
				oldID, oldT = id, t
			}
		}
		delete(st.Shared, oldID)
	}
	return out
}

func typeLabel(mime string) string {
	switch mime {
	case "application/vnd.google-apps.spreadsheet":
		return "spreadsheet"
	case "application/vnd.google-apps.document":
		return "document"
	case "application/vnd.google-apps.presentation":
		return "presentation"
	case "application/vnd.google-apps.folder":
		return "folder"
	case "application/pdf":
		return "PDF"
	case "":
		return "file"
	}
	if i := strings.LastIndexAny(mime, "./"); i >= 0 && i < len(mime)-1 {
		return mime[i+1:]
	}
	return "file"
}

func activityMessage(account, fileID, name, mime, kind string, at time.Time, who Person, now time.Time) event.Message {
	label := typeLabel(mime)
	if name == "" {
		name = fileID
	}
	actor := who.Name
	if actor == "" {
		actor = who.Email
	}
	if actor == "" {
		actor = "Someone"
	}
	var text string
	switch kind {
	case "shared_with_me":
		text = actor + " shared the " + label + " \"" + name + "\" with you"
	case "modified":
		text = actor + " edited the " + label + " \"" + name + "\""
	default:
		text = "The " + label + " \"" + name + "\" was removed or trashed"
	}
	ts := at.UTC()
	m := event.Message{
		Platform:  event.PlatformGDrive,
		AccountID: event.PlatformGDrive + ":" + account,
		ChatID:    chatID(account, fileID),
		ChatType:  event.ChatGroup,
		Sender: event.Sender{
			PlatformUserID: who.Email,
			Email:          who.Email,
			DisplayName:    who.Name,
			IsSelf:         who.Me,
		},
		TS:         ts,
		Kind:       event.KindSystem,
		Text:       text,
		Source:     event.SourceLive,
		IngestedAt: now,
	}
	m.ID = event.MakeID(event.PlatformGDrive, account+":"+fileID+":"+strings.TrimSuffix(kind, "_with_me")+":"+ts.Format(time.RFC3339Nano))
	m.Raw = mustJSON(raw{FileID: fileID, FileName: name, MimeType: mime, Change: kind, Link: Link(fileID, mime, "")})
	return m
}

func mustJSON(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}
