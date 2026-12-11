package telegram

import (
	"strconv"
	"strings"

	"github.com/gotd/td/tg"
)

// Rich messages.
//
// A bot can send a formatted message (headings, lists, code blocks, tables) as
// a rich message: Message.Message is empty and the content is a list of page
// blocks in Message.RichMessage. A client on a layer from before rich messages
// receives it as messageMediaUnsupported with no text at all, which is how such
// replies used to reach the archive: kind media, empty text.
//
// richMessageText flattens the blocks to the plain text a reader would see, so
// the message can be searched and read like any other. Structure that plain
// text can carry is kept (paragraph breaks, list markers, checkboxes, quote
// markers, table cells, code as written); styling is dropped. The full block
// tree stays in the message's raw payload.

// richMessageText returns the plain text of a rich message.
func richMessageText(rm tg.RichMessage) string {
	var b richWriter
	b.blocks(rm.Blocks, "")
	return strings.TrimSpace(b.String())
}

type richWriter struct {
	strings.Builder
	// gap makes the next line start a new paragraph (a list after a paragraph).
	gap bool
}

// para writes one paragraph-level piece of text, separated from what came
// before by a blank line. prefix starts every line (list indent, quote marker).
func (w *richWriter) para(text, prefix string) {
	text = strings.TrimRight(text, "\n")
	if strings.TrimSpace(text) == "" {
		return
	}
	if w.Len() > 0 {
		w.WriteString("\n\n")
	}
	w.gap = false
	w.WriteString(prefixLines(text, prefix))
}

// line writes text on the line after what came before, with no blank line:
// list items and table rows.
func (w *richWriter) line(text, prefix string) {
	text = strings.TrimRight(text, "\n")
	if strings.TrimSpace(text) == "" {
		return
	}
	switch {
	case w.Len() == 0:
	case w.gap:
		w.WriteString("\n\n")
	default:
		w.WriteString("\n")
	}
	w.gap = false
	w.WriteString(prefixLines(text, prefix))
}

func prefixLines(text, prefix string) string {
	if prefix == "" {
		return text
	}
	return prefix + strings.ReplaceAll(text, "\n", "\n"+prefix)
}

func (w *richWriter) blocks(blocks []tg.PageBlockClass, prefix string) {
	for _, b := range blocks {
		w.block(b, prefix)
	}
}

func (w *richWriter) block(b tg.PageBlockClass, prefix string) {
	switch v := b.(type) {
	case *tg.PageBlockPreformatted:
		w.para(richText(v.Text), prefix)
	case *tg.PageBlockDivider:
		w.para("---", prefix)
	case *tg.PageBlockAuthorDate:
		w.para(richText(v.Author), prefix)
	case *tg.PageBlockList:
		w.gap = true // a blank line before the list; items follow line by line
		for _, it := range v.Items {
			w.listItem(it, prefix)
		}
	case *tg.PageBlockOrderedList:
		w.gap = true
		for i, it := range v.Items {
			w.orderedItem(it, i, v.Start, prefix)
		}
	case *tg.PageBlockBlockquote:
		w.para(richText(v.Text), prefix+"> ")
		w.para(richText(v.Caption), prefix)
	case *tg.PageBlockBlockquoteBlocks:
		var inner richWriter
		inner.blocks(v.Blocks, "")
		w.para(inner.String(), prefix+"> ")
		w.para(richText(v.Caption), prefix)
	case *tg.PageBlockPullquote:
		w.para(richText(v.Text), prefix+"> ")
		w.para(richText(v.Caption), prefix)
	case *tg.PageBlockTable:
		w.para(richText(v.Title), prefix)
		w.gap = true
		for _, row := range v.Rows {
			cells := make([]string, 0, len(row.Cells))
			for _, c := range row.Cells {
				cells = append(cells, strings.ReplaceAll(richText(c.Text), "\n", " "))
			}
			w.line(strings.Join(cells, " | "), prefix)
		}
	case *tg.PageBlockDetails:
		w.para(richText(v.Title), prefix)
		w.blocks(v.Blocks, prefix)
	case *tg.PageBlockMath:
		w.para(v.Source, prefix)
	case *tg.PageBlockCover:
		w.block(v.Cover, prefix)
	case *tg.PageBlockEmbedPost:
		w.blocks(v.Blocks, prefix)
		w.caption(v.Caption, prefix)
	case *tg.PageBlockCollage:
		w.blocks(v.Items, prefix)
		w.caption(v.Caption, prefix)
	case *tg.PageBlockSlideshow:
		w.blocks(v.Items, prefix)
		w.caption(v.Caption, prefix)
	case *tg.PageBlockPhoto:
		w.caption(v.Caption, prefix)
	case *tg.PageBlockVideo:
		w.caption(v.Caption, prefix)
	case *tg.PageBlockAudio:
		w.caption(v.Caption, prefix)
	case *tg.PageBlockDocument:
		w.caption(v.Caption, prefix)
	case *tg.PageBlockEmbed:
		w.caption(v.Caption, prefix)
	case *tg.PageBlockMap:
		w.caption(v.Caption, prefix)
	case *tg.PageBlockRelatedArticles:
		w.para(richText(v.Title), prefix)
	case interface{ GetText() tg.RichTextClass }:
		// Title, subtitle, header, subheader, kicker, paragraph, footer, thinking.
		w.para(richText(v.GetText()), prefix)
	}
}

func (w *richWriter) caption(c tg.PageCaption, prefix string) {
	w.para(richText(c.Text), prefix)
}

func checkbox(has, checked bool) string {
	switch {
	case !has:
		return ""
	case checked:
		return "[x] "
	default:
		return "[ ] "
	}
}

// itemLines writes one list item: marker on its first line, the rest of the
// item indented under it.
func (w *richWriter) itemLines(marker, text, prefix string) {
	// An item is one entry of the list: keep its paragraphs and nested lists
	// together under the marker.
	text = strings.TrimSpace(strings.ReplaceAll(text, "\n\n", "\n"))
	if text == "" {
		return
	}
	indent := strings.Repeat(" ", len([]rune(marker)))
	w.line(marker+strings.ReplaceAll(text, "\n", "\n"+prefix+indent), prefix)
}

func (w *richWriter) listItem(it tg.PageListItemClass, prefix string) {
	switch v := it.(type) {
	case *tg.PageListItemText:
		w.itemLines("- "+checkbox(v.Checkbox, v.Checked), richText(v.Text), prefix)
	case *tg.PageListItemBlocks:
		w.itemLines("- "+checkbox(v.Checkbox, v.Checked), blocksText(v.Blocks), prefix)
	}
}

func (w *richWriter) orderedItem(it tg.PageListOrderedItemClass, i, start int, prefix string) {
	num := func(n string, value int) string {
		switch {
		case n != "":
			return n + ". "
		case value != 0:
			return strconv.Itoa(value) + ". "
		case start != 0:
			return strconv.Itoa(start+i) + ". "
		default:
			return strconv.Itoa(i+1) + ". "
		}
	}
	switch v := it.(type) {
	case *tg.PageListOrderedItemText:
		w.itemLines(num(v.Num, v.Value)+checkbox(v.Checkbox, v.Checked), richText(v.Text), prefix)
	case *tg.PageListOrderedItemBlocks:
		w.itemLines(num(v.Num, v.Value)+checkbox(v.Checkbox, v.Checked), blocksText(v.Blocks), prefix)
	}
}

func blocksText(blocks []tg.PageBlockClass) string {
	var inner richWriter
	inner.blocks(blocks, "")
	return inner.String()
}

// richText flattens styled text to its characters.
func richText(t tg.RichTextClass) string {
	var b strings.Builder
	writeRichText(&b, t)
	return b.String()
}

func writeRichText(b *strings.Builder, t tg.RichTextClass) {
	switch v := t.(type) {
	case nil, *tg.TextEmpty, *tg.TextImage:
	case *tg.TextPlain:
		b.WriteString(v.Text)
	case *tg.TextConcat:
		for _, x := range v.Texts {
			writeRichText(b, x)
		}
	case *tg.TextURL:
		if label := richText(v.Text); label != "" {
			b.WriteString(label)
		} else {
			b.WriteString(v.URL)
		}
	case *tg.TextMath:
		b.WriteString(v.Source)
	case *tg.TextCustomEmoji:
		b.WriteString(v.Alt)
	case interface{ GetText() tg.RichTextClass }:
		// Bold, italic, code, links to mail or phone, mentions, dates, diffs (the
		// new text), buttons and every other wrapper: the wrapped text is the text.
		writeRichText(b, v.GetText())
	}
}
