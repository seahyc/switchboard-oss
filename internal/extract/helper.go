package extract

import (
	"archive/zip"
	"bufio"
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"os"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/net/html"
)

// The Go parsers run inside the sandbox as `<daemon> __extract-helper KIND FILE`
// and print the text. They read with hard limits, so a zip bomb or a huge
// document stops at the cap instead of exhausting memory.

// HelperArg is the hidden first argument that runs a parser.
const HelperArg = "__extract-helper"

const (
	helperMaxEntries   = 4000
	helperMaxEntryRead = 64 << 20 // decompressed bytes read from one zip entry
	helperMaxTotalRead = 256 << 20
	helperMaxOut       = 2 << 20
	helperMaxTextFile  = 8 << 20
)

// HelperMain runs one parser over a file and writes its text to stdout.
// It returns the process exit code.
func HelperMain(args []string) int {
	if len(args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: __extract-helper office|text|html FILE")
		return 2
	}
	w := &limitWriter{w: bufio.NewWriter(os.Stdout), left: helperMaxOut}
	var err error
	switch args[0] {
	case "office":
		err = officeText(args[1], w)
	case "text":
		err = plainText(args[1], w, false)
	case "html":
		err = plainText(args[1], w, true)
	default:
		err = fmt.Errorf("unknown kind %q", args[0])
	}
	_ = w.w.Flush()
	if err != nil && err != errOutputFull {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

var errOutputFull = fmt.Errorf("output limit reached")

type limitWriter struct {
	w    *bufio.Writer
	left int
}

func (l *limitWriter) WriteString(s string) error {
	if l.left <= 0 {
		return errOutputFull
	}
	if len(s) > l.left {
		s = s[:l.left]
	}
	l.left -= len(s)
	_, err := l.w.WriteString(s)
	if err == nil && l.left <= 0 {
		return errOutputFull
	}
	return err
}

func plainText(file string, w *limitWriter, isHTML bool) error {
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, helperMaxTextFile))
	if err != nil {
		return err
	}
	if isHTML {
		return htmlText(bytes.NewReader(b), w)
	}
	if !utf8.Valid(b) {
		b = []byte(strings.ToValidUTF8(string(b), ""))
	}
	return w.WriteString(string(b))
}

// htmlText writes the visible text of an HTML document, one block per line.
func htmlText(r io.Reader, w *limitWriter) error {
	z := html.NewTokenizer(r)
	skip := 0
	for {
		switch z.Next() {
		case html.ErrorToken:
			if z.Err() == io.EOF {
				return nil
			}
			return z.Err()
		case html.StartTagToken, html.SelfClosingTagToken:
			name, _ := z.TagName()
			switch string(name) {
			case "script", "style", "noscript", "template", "svg":
				skip++
			case "br", "p", "div", "li", "tr", "h1", "h2", "h3", "h4", "h5", "h6", "td", "th":
				if err := w.WriteString("\n"); err != nil {
					return err
				}
			}
		case html.EndTagToken:
			name, _ := z.TagName()
			switch string(name) {
			case "script", "style", "noscript", "template", "svg":
				if skip > 0 {
					skip--
				}
			}
		case html.TextToken:
			if skip == 0 {
				t := strings.TrimSpace(string(z.Text()))
				if t != "" {
					if err := w.WriteString(strings.ToValidUTF8(t, "") + " "); err != nil {
						return err
					}
				}
			}
		}
	}
}

// officeText reads OOXML (docx, xlsx, pptx), OpenDocument (odt, ods, odp) and
// EPUB files by their contents, whatever their name says.
func officeText(file string, w *limitWriter) error {
	zr, err := zip.OpenReader(file)
	if err != nil {
		return fmt.Errorf("not a zip document: %w", err)
	}
	defer zr.Close()
	if len(zr.File) > helperMaxEntries {
		return fmt.Errorf("too many entries (%d)", len(zr.File))
	}
	files := map[string]*zip.File{}
	for _, f := range zr.File {
		files[f.Name] = f
	}
	budget := int64(helperMaxTotalRead)
	read := func(f *zip.File) ([]byte, error) {
		if budget <= 0 {
			return nil, errOutputFull
		}
		rc, err := f.Open()
		if err != nil {
			return nil, err
		}
		defer rc.Close()
		n := min(int64(helperMaxEntryRead), budget)
		b, err := io.ReadAll(io.LimitReader(rc, n))
		budget -= int64(len(b))
		return b, err
	}
	numbered := func(re *regexp.Regexp) []*zip.File {
		var out []*zip.File
		for name, f := range files {
			if re.MatchString(name) {
				out = append(out, f)
			}
		}
		sort.Slice(out, func(i, j int) bool { return natLess(out[i].Name, out[j].Name) })
		return out
	}
	switch {
	case files["word/document.xml"] != nil: // docx
		b, err := read(files["word/document.xml"])
		if err != nil {
			return err
		}
		return xmlText(b, w, set("t"), set("p", "tab", "br"))
	case files["xl/workbook.xml"] != nil: // xlsx
		var shared []string
		if f := files["xl/sharedStrings.xml"]; f != nil {
			b, err := read(f)
			if err != nil {
				return err
			}
			shared = sharedStrings(b)
		}
		for i, f := range numbered(regexp.MustCompile(`^xl/worksheets/sheet\d+\.xml$`)) {
			if i > 0 {
				if err := w.WriteString("\n"); err != nil {
					return err
				}
			}
			b, err := read(f)
			if err != nil {
				return err
			}
			if err := sheetText(b, shared, w); err != nil {
				return err
			}
		}
		return nil
	case files["ppt/presentation.xml"] != nil: // pptx
		for _, f := range numbered(regexp.MustCompile(`^ppt/(slides/slide|notesSlides/notesSlide)\d+\.xml$`)) {
			b, err := read(f)
			if err != nil {
				return err
			}
			if err := xmlText(b, w, set("t"), set("p")); err != nil {
				return err
			}
			if err := w.WriteString("\n"); err != nil {
				return err
			}
		}
		return nil
	case files["content.xml"] != nil: // OpenDocument
		b, err := read(files["content.xml"])
		if err != nil {
			return err
		}
		return xmlText(b, w, nil, set("p", "h", "table-row", "tab", "line-break"))
	case files["META-INF/container.xml"] != nil: // EPUB
		for _, f := range numbered(regexp.MustCompile(`(?i)\.x?html?$`)) {
			b, err := read(f)
			if err != nil {
				return err
			}
			if err := htmlText(bytes.NewReader(b), w); err != nil {
				return err
			}
		}
		return nil
	}
	return fmt.Errorf("unsupported zip document")
}

func set(names ...string) map[string]bool {
	m := map[string]bool{}
	for _, n := range names {
		m[n] = true
	}
	return m
}

// xmlText writes the character data of the elements named in text (all
// elements when text is nil), with a line break after each element in breaks.
func xmlText(b []byte, w *limitWriter, text, breaks map[string]bool) error {
	d := xml.NewDecoder(bytes.NewReader(b))
	d.Strict = false
	depth := 0 // inside a text element
	for {
		tok, err := d.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if text != nil && text[t.Name.Local] {
				depth++
			}
		case xml.EndElement:
			if text != nil && text[t.Name.Local] && depth > 0 {
				depth--
			}
			if breaks[t.Name.Local] {
				sep := "\n"
				if t.Name.Local == "tab" {
					sep = "\t"
				}
				if err := w.WriteString(sep); err != nil {
					return err
				}
			}
		case xml.CharData:
			if text == nil || depth > 0 {
				if err := w.WriteString(string(t)); err != nil {
					return err
				}
			}
		}
	}
}

// sharedStrings reads xlsx's shared string table: one string per <si>.
func sharedStrings(b []byte) []string {
	d := xml.NewDecoder(bytes.NewReader(b))
	d.Strict = false
	var out []string
	var cur strings.Builder
	inT := false
	for {
		tok, err := d.Token()
		if err != nil {
			return out
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local == "t" {
				inT = true
			}
		case xml.EndElement:
			switch t.Name.Local {
			case "t":
				inT = false
			case "si":
				out = append(out, cur.String())
				cur.Reset()
			}
		case xml.CharData:
			if inT && cur.Len() < 1<<16 {
				cur.Write(t)
			}
		}
	}
}

// sheetText writes a worksheet's cells, a row per line and tab between cells.
func sheetText(b []byte, shared []string, w *limitWriter) error {
	d := xml.NewDecoder(bytes.NewReader(b))
	d.Strict = false
	var cellType string
	inV, inT := false, false
	var val strings.Builder
	first := true
	for {
		tok, err := d.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "c":
				cellType = ""
				for _, a := range t.Attr {
					if a.Name.Local == "t" {
						cellType = a.Value
					}
				}
				val.Reset()
			case "v":
				inV = true
			case "t":
				inT = true
			}
		case xml.EndElement:
			switch t.Name.Local {
			case "v":
				inV = false
			case "t":
				inT = false
			case "c":
				s := val.String()
				if cellType == "s" {
					if i, err := strconv.Atoi(strings.TrimSpace(s)); err == nil && i >= 0 && i < len(shared) {
						s = shared[i]
					}
				}
				if s = strings.TrimSpace(s); s != "" {
					if !first {
						if err := w.WriteString("\t"); err != nil {
							return err
						}
					}
					if err := w.WriteString(s); err != nil {
						return err
					}
					first = false
				}
			case "row":
				if !first {
					if err := w.WriteString("\n"); err != nil {
						return err
					}
				}
				first = true
			}
		case xml.CharData:
			if (inV || inT) && val.Len() < 1<<16 {
				val.Write(t)
			}
		}
	}
}

// natLess orders names with numbers by value (slide2 before slide10).
func natLess(a, b string) bool {
	na, nb := trailingNum(a), trailingNum(b)
	da, db := path.Dir(a), path.Dir(b)
	if da != db {
		return da < db
	}
	if na != nb {
		return na < nb
	}
	return a < b
}

var numRe = regexp.MustCompile(`(\d+)\D*$`)

func trailingNum(s string) int {
	m := numRe.FindStringSubmatch(s)
	if m == nil {
		return -1
	}
	n, _ := strconv.Atoi(m[1])
	return n
}
