package telegram

import (
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/seahyc/switchboard-oss/internal/event"
)

func plain(s string) tg.RichTextClass { return &tg.TextPlain{Text: s} }

// A bot's formatted answer: a heading, a paragraph with styling and a link, a
// bulleted list with a nested list, a checklist, numbered steps, a code block,
// a quote and a table.
func formattedAnswer() tg.RichMessage {
	return tg.RichMessage{Blocks: []tg.PageBlockClass{
		&tg.PageBlockHeader{Text: plain("Plan for today")},
		&tg.PageBlockParagraph{Text: &tg.TextConcat{Texts: []tg.RichTextClass{
			plain("Three things, "),
			&tg.TextBold{Text: plain("in order")},
			plain(". Details in "),
			&tg.TextURL{Text: plain("the doc"), URL: "https://example.com/doc"},
			plain("."),
		}}},
		&tg.PageBlockList{Items: []tg.PageListItemClass{
			&tg.PageListItemText{Text: &tg.TextItalic{Text: plain("Review the draft")}},
			&tg.PageListItemBlocks{Blocks: []tg.PageBlockClass{
				&tg.PageBlockParagraph{Text: plain("Book the room")},
				&tg.PageBlockList{Items: []tg.PageListItemClass{
					&tg.PageListItemText{Text: plain("north wing")},
				}},
			}},
		}},
		&tg.PageBlockList{Items: []tg.PageListItemClass{
			&tg.PageListItemText{Checkbox: true, Checked: true, Text: plain("tests pass")},
			&tg.PageListItemText{Checkbox: true, Text: plain("deploy")},
		}},
		&tg.PageBlockOrderedList{Items: []tg.PageListOrderedItemClass{
			&tg.PageListOrderedItemText{Text: plain("pull")},
			&tg.PageListOrderedItemText{Text: plain("build")},
		}},
		&tg.PageBlockPreformatted{Language: "go", Text: &tg.TextFixed{Text: plain("func main() {\n\tprintln(\"hi\")\n}")}},
		&tg.PageBlockBlockquote{Text: plain("Ship it\nthen rest"), Caption: &tg.TextEmpty{}},
		&tg.PageBlockTable{Title: &tg.TextEmpty{}, Rows: []tg.PageTableRow{
			{Cells: []tg.PageTableCell{{Header: true, Text: plain("Step")}, {Header: true, Text: plain("Owner")}}},
			{Cells: []tg.PageTableCell{{Text: plain("build")}, {Text: &tg.TextCustomEmoji{Alt: "🤖"}}}},
		}},
		&tg.PageBlockDivider{},
		&tg.PageBlockFooter{Text: &tg.TextFixed{Text: plain("v2")}},
	}}
}

const formattedAnswerText = "Plan for today\n\n" +
	"Three things, in order. Details in the doc.\n\n" +
	"- Review the draft\n" +
	"- Book the room\n" +
	"  - north wing\n\n" +
	"- [x] tests pass\n" +
	"- [ ] deploy\n\n" +
	"1. pull\n" +
	"2. build\n\n" +
	"func main() {\n\tprintln(\"hi\")\n}\n\n" +
	"> Ship it\n> then rest\n\n" +
	"Step | Owner\n" +
	"build | 🤖\n\n" +
	"---\n\n" +
	"v2"

func TestRichMessageText(t *testing.T) {
	if got := richMessageText(formattedAnswer()); got != formattedAnswerText {
		t.Errorf("rich text:\n%s\n--- want:\n%s", got, formattedAnswerText)
	}
}

// A formatted bot reply is a rich message with no plain text and, for older
// clients, a placeholder media. It must be archived as a text message carrying
// the whole text, not as an empty media message.
func TestMapMessage_RichMessageIsText(t *testing.T) {
	m := &tg.Message{
		ID:     700,
		PeerID: &tg.PeerUser{UserID: aliceID},
		Date:   int(time.Date(2026, 6, 9, 9, 0, 0, 0, time.UTC).Unix()),
	}
	m.SetRichMessage(formattedAnswer())

	// The message must survive the wire: a client whose layer predates rich
	// messages decodes this as messageMediaUnsupported and loses the text.
	var buf bin.Buffer
	if err := m.Encode(&buf); err != nil {
		t.Fatal(err)
	}
	var decoded tg.Message
	if err := decoded.Decode(&buf); err != nil {
		t.Fatal(err)
	}

	for name, media := range map[string]tg.MessageMediaClass{
		"no media":          nil,
		"unsupported media": &tg.MessageMediaUnsupported{},
	} {
		t.Run(name, func(t *testing.T) {
			msg := decoded
			if media != nil {
				msg.SetMedia(media)
			}
			got := mapMessage(&msg, testIndex(), event.SourceLive, ingestT)
			if got.Kind != event.KindText {
				t.Errorf("Kind = %q, want %q", got.Kind, event.KindText)
			}
			if got.Text != formattedAnswerText {
				t.Errorf("Text = %q", got.Text)
			}
			if len(got.Attachments) != 0 {
				t.Errorf("Attachments = %+v", got.Attachments)
			}
		})
	}
}

// Without a rich message, unsupported media stays an (empty) media message:
// there is nothing to show as text.
func TestMapMessage_UnsupportedMediaWithoutRichMessage(t *testing.T) {
	m := &tg.Message{ID: 701, PeerID: &tg.PeerUser{UserID: aliceID}, Date: int(ingestT.Unix())}
	m.SetMedia(&tg.MessageMediaUnsupported{})
	got := mapMessage(m, testIndex(), event.SourceLive, ingestT)
	if got.Kind != event.KindMedia || got.Text != "" {
		t.Errorf("Kind=%q Text=%q", got.Kind, got.Text)
	}
}

// A message with a link preview is a text message.
func TestMapMessage_LinkPreviewIsText(t *testing.T) {
	m := &tg.Message{ID: 702, PeerID: &tg.PeerUser{UserID: aliceID}, Date: int(ingestT.Unix()), Message: "see https://example.com"}
	m.SetMedia(&tg.MessageMediaWebPage{Webpage: &tg.WebPageEmpty{ID: 1}})
	got := mapMessage(m, testIndex(), event.SourceLive, ingestT)
	if got.Kind != event.KindText || got.Text != "see https://example.com" || len(got.Attachments) != 0 {
		t.Errorf("Kind=%q Text=%q Attachments=%v", got.Kind, got.Text, got.Attachments)
	}
}
