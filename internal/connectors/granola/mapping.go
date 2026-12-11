package granola

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

// User is a note's owner or attendee.
type User struct {
	Name  *string `json:"name"`
	Email string  `json:"email"`
}

// NoteSummary is one entry of GET /v1/notes.
type NoteSummary struct {
	ID        string  `json:"id"`
	Title     *string `json:"title"`
	Owner     User    `json:"owner"`
	CreatedAt string  `json:"created_at"`
	UpdatedAt string  `json:"updated_at"`
	DeletedAt *string `json:"deleted_at"`
}

type listPage struct {
	Notes   []NoteSummary `json:"notes"`
	HasMore bool          `json:"hasMore"`
	Cursor  *string       `json:"cursor"`
}

// Speaker is who said a transcript item.
type Speaker struct {
	Source      string `json:"source"`                // microphone | speaker
	Attribution string `json:"attribution,omitempty"` // me | them
	Diarization string `json:"diarization_label,omitempty"`
	Name        string `json:"name,omitempty"`
}

// TranscriptItem is one stretch of speech.
type TranscriptItem struct {
	Speaker   Speaker `json:"speaker"`
	Text      string  `json:"text"`
	StartTime string  `json:"start_time"`
	EndTime   string  `json:"end_time"`
}

type transcriptPage struct {
	Transcript []TranscriptItem `json:"transcript"`
	HasMore    bool             `json:"hasMore"`
	Cursor     *string          `json:"cursor"`
}

// CalendarEvent is the calendar entry a note was taken for.
type CalendarEvent struct {
	Title          *string `json:"event_title"`
	Organiser      *string `json:"organiser"`
	CalendarID     *string `json:"calendar_event_id"`
	ScheduledStart *string `json:"scheduled_start_time"`
	ScheduledEnd   *string `json:"scheduled_end_time"`
	Invitees       []struct {
		Email string `json:"email"`
	} `json:"invitees"`
}

// Note is GET /v1/notes/{id}?include=transcript.
type Note struct {
	NoteSummary
	WebURL          string           `json:"web_url"`
	CalendarEvent   *CalendarEvent   `json:"calendar_event"`
	Attendees       []User           `json:"attendees"`
	SummaryText     string           `json:"summary_text"`
	SummaryMarkdown *string          `json:"summary_markdown"`
	PrivateNotes    *string          `json:"private_notes_markdown"`
	Transcript      []TranscriptItem `json:"transcript"`
}

func chatID(noteID string) string { return event.PlatformGranola + ":" + noteID }

func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func parseTime(s string) (time.Time, bool) {
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC(), true
	}
	return time.Time{}, false
}

func chatTitle(n Note) string {
	if t := strings.TrimSpace(str(n.Title)); t != "" {
		return t
	}
	if n.CalendarEvent != nil {
		if t := strings.TrimSpace(str(n.CalendarEvent.Title)); t != "" {
			return t
		}
	}
	return "Granola note " + n.ID
}

func sortByUpdated(notes []NoteSummary) {
	sort.SliceStable(notes, func(i, j int) bool { return notes[i].UpdatedAt < notes[j].UpdatedAt })
}

// start is when the meeting began: the calendar's start, else the note's creation.
func start(n Note) time.Time {
	if n.CalendarEvent != nil {
		if t, ok := parseTime(str(n.CalendarEvent.ScheduledStart)); ok {
			return t
		}
	}
	if t, ok := parseTime(n.CreatedAt); ok {
		return t
	}
	return time.Now().UTC()
}

func speakerName(s Speaker) (name string, self bool) {
	self = s.Attribution == "me" || (s.Attribution == "" && s.Source == "microphone")
	switch {
	case s.Name != "":
		return s.Name, self
	case self:
		return "me", true
	case s.Diarization != "":
		return s.Diarization, false
	}
	return "them", false
}

// turns joins consecutive items of the same speaker.
type turn struct {
	name  string
	self  bool
	start string
	parts []string
	items []TranscriptItem
}

func turns(items []TranscriptItem) []turn {
	var out []turn
	for _, it := range items {
		text := strings.TrimSpace(it.Text)
		if text == "" {
			continue
		}
		name, self := speakerName(it.Speaker)
		if k := len(out) - 1; k >= 0 && out[k].name == name && out[k].self == self {
			out[k].parts = append(out[k].parts, text)
			out[k].items = append(out[k].items, it)
			continue
		}
		out = append(out, turn{name: name, self: self, start: it.StartTime, parts: []string{text}, items: []TranscriptItem{it}})
	}
	return out
}

// transcriptSig identifies a transcript's turns ("<hash>:<turn count>"), so a
// refetched note whose transcript changed re-sends its turns as edits.
func transcriptSig(trs []turn) string {
	h := sha256.New()
	for _, tr := range trs {
		fmt.Fprintf(h, "%s\x00%t\x00%s\x00%s\x00", tr.name, tr.self, tr.start, strings.Join(tr.parts, " "))
	}
	return hex.EncodeToString(h.Sum(nil)[:8]) + ":" + fmt.Sprint(len(trs))
}

// toMessages maps a note to its summary message and one message per speaker
// turn. self is the configured owner of the API key: the account is
// granola:<self> for every note, and only a note self owns speaks as self.
// The key also lists notes colleagues shared with its owner; those are the
// colleague's words ("me" in their transcript is them). prevSig is the
// transcript signature sent last time ("" for a note not seen before): when it
// differs, the turns go out as edits of the turns already stored. It returns
// the messages and the transcript's signature now.
func toMessages(n Note, source, self, prevSig string) ([]event.Message, string) {
	if n.ID == "" {
		return nil, prevSig
	}
	now := time.Now().UTC()
	account := AccountID(self)
	chat := chatID(n.ID)
	began := start(n)
	mine := strings.EqualFold(strings.TrimSpace(n.Owner.Email), strings.TrimSpace(self))
	owner := event.Sender{PlatformUserID: n.Owner.Email, DisplayName: str(n.Owner.Name), Email: n.Owner.Email, IsSelf: mine}

	var head []string
	head = append(head, "Meeting notes: "+chatTitle(n))
	if n.CalendarEvent != nil {
		if s, ok := parseTime(str(n.CalendarEvent.ScheduledStart)); ok {
			line := "When: " + s.Format(time.RFC3339)
			if e, ok := parseTime(str(n.CalendarEvent.ScheduledEnd)); ok {
				line += " to " + e.Format(time.RFC3339)
			}
			head = append(head, line)
		}
	}
	var who []string
	for _, a := range n.Attendees {
		if nm := strings.TrimSpace(str(a.Name)); nm != "" {
			who = append(who, nm+" <"+a.Email+">")
		} else if a.Email != "" {
			who = append(who, a.Email)
		}
	}
	if len(who) > 0 {
		head = append(head, "Attendees: "+strings.Join(who, ", "))
	}
	if n.WebURL != "" {
		head = append(head, "Granola: "+n.WebURL)
	}
	body := strings.TrimSpace(str(n.SummaryMarkdown))
	if body == "" {
		body = strings.TrimSpace(n.SummaryText)
	}
	text := strings.Join(head, "\n") + "\n\n" + body
	if p := strings.TrimSpace(str(n.PrivateNotes)); p != "" {
		label := "My notes:"
		if !mine {
			label = "Notes by " + noteOwnerName(n) + ":"
		}
		text += "\n\n" + label + "\n" + p
	}
	summaryRaw := n
	summaryRaw.Transcript = nil
	raw, _ := json.Marshal(summaryRaw)
	msgs := []event.Message{{
		ID:         chat + ":summary",
		Platform:   event.PlatformGranola,
		AccountID:  account,
		ChatID:     chat,
		ChatType:   event.ChatMeeting,
		Sender:     owner,
		TS:         began,
		Kind:       event.KindText,
		Text:       text,
		Source:     source,
		IngestedAt: now,
		Raw:        raw,
	}}
	if t, ok := parseTime(n.UpdatedAt); ok && !t.Equal(began) && t.After(began) {
		msgs[0].EditedTS = &t
	}
	trs := turns(n.Transcript)
	sig := transcriptSig(trs)
	// Turn ids are positions, and the store keeps the first message under an
	// id: a changed transcript is therefore sent as edits (at the note's
	// update time), which replace the stored turns' text.
	var editedAt *time.Time
	if prevSig != "" && prevSig != sig {
		t := now
		if u, ok := parseTime(n.UpdatedAt); ok {
			t = u
		}
		editedAt = &t
	}
	for i, tr := range trs {
		ts, ok := parseTime(tr.start)
		if !ok {
			ts = began.Add(time.Duration(i) * time.Second)
		}
		// "me" is whoever recorded the note: its owner, self only if that is us.
		sender := event.Sender{DisplayName: tr.name}
		if tr.self {
			sender = owner
		}
		raw, _ := json.Marshal(tr.items)
		msgs = append(msgs, event.Message{
			ID:         fmt.Sprintf("%s:t%d", chat, i),
			Platform:   event.PlatformGranola,
			AccountID:  account,
			ChatID:     chat,
			ChatType:   event.ChatMeeting,
			Sender:     sender,
			TS:         ts,
			Kind:       event.KindText,
			Text:       strings.Join(tr.parts, " "),
			ReplyTo:    chat + ":summary",
			EditedTS:   editedAt,
			Source:     source,
			IngestedAt: now,
			Raw:        raw,
		})
	}
	return msgs, sig
}

// AccountID is the account a key's notes are filed under.
func AccountID(owner string) string {
	return event.PlatformGranola + ":" + strings.ToLower(strings.TrimSpace(owner))
}

func noteOwnerName(n Note) string {
	if nm := strings.TrimSpace(str(n.Owner.Name)); nm != "" {
		return nm
	}
	if n.Owner.Email != "" {
		return n.Owner.Email
	}
	return "the note's owner"
}
