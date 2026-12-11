package openenvelope

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
)

func accountID(member string) string { return event.PlatformOpenEnvelope + ":" + member }

func chatID(member, which string) string {
	return event.PlatformOpenEnvelope + ":" + member + ":" + which
}

type locationData struct {
	Lat      float64  `json:"lat"`
	Lng      float64  `json:"lng"`
	Accuracy *float64 `json:"accuracyM"`
	Place    *string  `json:"place"`
	Motion   *string  `json:"motion"`
	Battery  *float64 `json:"battery"`
}

type answerData struct {
	PromptID string  `json:"promptId"`
	AskedBy  string  `json:"askedBy"`
	Title    *string `json:"title"`
	Question string  `json:"question"`
	Place    *string `json:"place"`
	Answer   struct {
		Kind        string  `json:"kind"`
		Option      *string `json:"option"`
		OptionLabel *string `json:"optionLabel"`
		Text        *string `json:"text"`
	} `json:"answer"`
}

func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// toMessage maps one feed event. Unknown kinds are skipped (a newer server may add some).
func toMessage(member string, e Event) (event.Message, bool) {
	if e.ID == "" {
		return event.Message{}, false
	}
	ts := time.UnixMilli(e.RecordedAt).UTC()
	if e.RecordedAt == 0 {
		ts = time.UnixMilli(e.At).UTC()
	}
	raw, _ := json.Marshal(e)
	m := event.Message{
		ID:         event.PlatformOpenEnvelope + ":" + e.ID,
		Platform:   event.PlatformOpenEnvelope,
		AccountID:  accountID(member),
		ChatType:   event.ChatContext,
		TS:         ts,
		Source:     event.SourceLive,
		IngestedAt: time.Now().UTC(),
		Raw:        raw,
	}
	switch e.Kind {
	case "location.arrived", "location.left", "location.point":
		var d locationData
		if err := json.Unmarshal(e.Data, &d); err != nil {
			return event.Message{}, false
		}
		m.ChatID = chatID(member, "location")
		m.Kind = event.KindSystem
		m.Sender = event.Sender{PlatformUserID: member, IsSelf: true}
		where := fmt.Sprintf("%.5f, %.5f", d.Lat, d.Lng)
		if p := str(d.Place); p != "" {
			where = p + " (" + where + ")"
		}
		verb := map[string]string{"location.arrived": "Arrived at", "location.left": "Left", "location.point": "At"}[e.Kind]
		var extra []string
		if mo := str(d.Motion); mo != "" {
			extra = append(extra, mo)
		}
		if d.Battery != nil {
			extra = append(extra, fmt.Sprintf("battery %.0f%%", *d.Battery))
		}
		if d.Accuracy != nil && *d.Accuracy > 100 {
			extra = append(extra, fmt.Sprintf("±%.0f m", *d.Accuracy))
		}
		m.Text = verb + " " + where
		if len(extra) > 0 {
			m.Text += " · " + strings.Join(extra, ", ")
		}
	case "phone.answer":
		var d answerData
		if err := json.Unmarshal(e.Data, &d); err != nil {
			return event.Message{}, false
		}
		m.ChatID = chatID(member, "phone")
		m.Kind = event.KindText
		m.Sender = event.Sender{PlatformUserID: member, IsSelf: true}
		var answer string
		switch d.Answer.Kind {
		case "option":
			answer = str(d.Answer.OptionLabel)
			if answer == "" {
				answer = str(d.Answer.Option)
			}
		case "text":
			answer = str(d.Answer.Text)
		case "never_here":
			answer = "(never ask here)"
		case "dismissed":
			answer = "(dismissed)"
		default:
			answer = "(" + d.Answer.Kind + ")"
		}
		m.Text = fmt.Sprintf("Answered %s's question %q: %s", d.AskedBy, d.Question, answer)
	default:
		return event.Message{}, false
	}
	return m, true
}
