package extract

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net/http"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Kind is how a file is read.
type Kind string

const (
	KindPDF         Kind = "pdf"
	KindImage       Kind = "image"
	KindAudio       Kind = "audio"
	KindVideo       Kind = "video"
	KindOffice      Kind = "office"
	KindText        Kind = "text"
	KindHTML        Kind = "html"
	KindUnsupported Kind = ""
)

// Classify decides how to read a file from its attachment type, declared MIME
// type, name and first bytes. The bytes win over what the sender declared.
func Classify(attType, mime, name string, head []byte) Kind {
	attType = strings.ToLower(attType)
	mime = strings.ToLower(strings.TrimSpace(strings.SplitN(mime, ";", 2)[0]))
	ext := strings.ToLower(filepath.Ext(name))
	switch attType {
	case "sticker", "carousel":
		return KindUnsupported
	}
	if len(head) > 0 {
		switch {
		case bytes.HasPrefix(head, []byte("%PDF-")):
			return KindPDF
		case bytes.HasPrefix(head, []byte("PK\x03\x04")):
			switch ext {
			case ".docx", ".xlsx", ".pptx", ".odt", ".ods", ".odp", ".epub", ".docm", ".xlsm", ".pptm":
				return KindOffice
			}
			if strings.Contains(mime, "officedocument") || strings.Contains(mime, "opendocument") || mime == "application/epub+zip" {
				return KindOffice
			}
			return KindUnsupported // a plain archive
		}
		sniffed := http.DetectContentType(head)
		switch {
		case strings.HasPrefix(sniffed, "image/"):
			return KindImage
		case strings.HasPrefix(sniffed, "audio/") || sniffed == "application/ogg" || isAudioHead(head):
			return KindAudio
		case strings.HasPrefix(sniffed, "video/") || isVideoHead(head):
			if attType == "voice" || attType == "audio" || strings.HasPrefix(mime, "audio/") {
				return KindAudio // m4a sniffs as video/mp4
			}
			return KindVideo
		case strings.HasPrefix(sniffed, "text/html"):
			return KindHTML
		}
	}
	switch {
	case attType == "voice" || attType == "audio" || strings.HasPrefix(mime, "audio/"):
		return KindAudio
	case attType == "video" || strings.HasPrefix(mime, "video/"):
		return KindVideo
	case attType == "image" || strings.HasPrefix(mime, "image/"):
		if mime == "image/gif" || mime == "image/svg+xml" {
			return KindUnsupported
		}
		return KindImage
	case mime == "application/pdf" || ext == ".pdf":
		return KindPDF
	case mime == "text/html" || ext == ".html" || ext == ".htm":
		return KindHTML
	case strings.HasPrefix(mime, "text/") || mime == "application/json":
		return KindText
	}
	switch ext {
	case ".txt", ".csv", ".md", ".json", ".log", ".tsv", ".ics", ".vcf":
		return KindText
	}
	return KindUnsupported
}

// isVideoHead spots MP4 and QuickTime files Go's sniffer misses (it only
// knows brands starting "mp4").
func isVideoHead(h []byte) bool {
	if len(h) < 12 || !bytes.Equal(h[4:8], []byte("ftyp")) {
		return false
	}
	switch string(h[8:12]) {
	case "isom", "iso2", "iso4", "iso5", "iso6", "mp41", "mp42", "qt  ", "avc1", "3gp4", "3gp5", "3gp6", "3g2a", "M4V ", "dash", "mmp4", "MSNV":
		return true
	}
	return false
}

func isAudioHead(h []byte) bool {
	return len(h) >= 12 && bytes.Equal(h[4:8], []byte("ftyp")) && (bytes.Contains(h[8:12], []byte("M4A")) || bytes.Contains(h[8:12], []byte("M4B")))
}

// Config sets what the extractors use.
type Config struct {
	Sandbox Sandbox
	// OCRLangs is the tesseract language list, e.g. "eng" or "eng+ind+chi_sim".
	OCRLangs string
	// OCRMinConf drops OCR words below this confidence (0-100).
	OCRMinConf float64
	// PDFOCRPages is how many pages of a PDF without a text layer are OCR'd.
	PDFOCRPages int
	// WhisperBin and WhisperModel are paths inside the sandbox (under /tools).
	WhisperBin   string
	WhisperModel string
	// AudioMaxSeconds is how much of a recording is transcribed at most.
	AudioMaxSeconds int
	// ChunkSeconds is how much of a recording one sandboxed run transcribes;
	// progress is saved after each, so a long recording survives restarts.
	ChunkSeconds int
	// VideoFrames is how many frames of a video are OCR'd for on-screen text.
	VideoFrames int
	// Threads for whisper.
	Threads int
}

// Result is the text read from a file.
type Result struct {
	Text      string
	Extractor string
	Note      string // e.g. "first 600s", "truncated"
}

var langsRe = regexp.MustCompile(`^[a-z_]+(\+[a-z_]+)*$`)

// Extract reads the text of the file at path as kind.
func Extract(ctx context.Context, c Config, kind Kind, path string) (Result, error) {
	sb := &c.Sandbox
	langs := c.OCRLangs
	if !langsRe.MatchString(langs) {
		langs = "eng"
	}
	switch kind {
	case KindPDF:
		out, trunc, err := sb.Run(ctx, path, 3*time.Minute, nil, "pdftotext", "-q", "-enc", "UTF-8", "-l", "300", Input, "-")
		if err != nil {
			return Result{}, err
		}
		text := clean(string(out))
		if wordCount(text) >= 20 {
			return Result{Text: text, Extractor: "pdftotext", Note: note(trunc)}, nil
		}
		// No text layer worth having: OCR the first pages.
		pages := max(c.PDFOCRPages, 1)
		script := `pdftoppm -q -r 150 -gray -png -l "$1" /in/f /tmp/p || exit 1
for p in /tmp/p*.png; do [ -f "$p" ] || continue; tesseract "$p" - -l "$2" --psm 3 tsv 2>/dev/null; rm -f "$p"; done`
		out, trunc, err = sb.Run(ctx, path, time.Duration(pages)*2*time.Minute, nil, "sh", "-c", script, "sh", strconv.Itoa(pages), langs)
		if err != nil {
			return Result{}, err
		}
		return Result{Text: OCRText(out, c.OCRMinConf), Extractor: "pdftoppm+tesseract", Note: note(trunc)}, nil
	case KindImage:
		out, trunc, err := sb.Run(ctx, path, 3*time.Minute, nil, "tesseract", Input, "-", "-l", langs, "--psm", "3", "tsv")
		if err != nil {
			return Result{}, err
		}
		return Result{Text: OCRText(out, c.OCRMinConf), Extractor: "tesseract", Note: note(trunc)}, nil
	case KindAudio, KindVideo:
		return Transcribe(ctx, c, kind, path, Progress{}, nil)
	case KindOffice, KindText, KindHTML:
		if sb.Helper == "" {
			return Result{}, fmt.Errorf("no helper binary")
		}
		out, trunc, err := sb.Run(ctx, path, 2*time.Minute, nil, "/sbx/helper", HelperArg, string(kind), Input)
		if err != nil {
			return Result{}, err
		}
		return Result{Text: clean(string(out)), Extractor: string(kind), Note: note(trunc)}, nil
	}
	return Result{}, fmt.Errorf("unsupported")
}

func note(truncated bool) string {
	if truncated {
		return "truncated"
	}
	return ""
}

// clean makes extracted text valid UTF-8 without control characters and
// collapses runs of blank lines.
func clean(s string) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "")
	}
	s = strings.Map(func(r rune) rune {
		switch {
		case r == '\n' || r == '\t':
			return r
		case r == '\f' || r == '\r' || r == '\v':
			return '\n'
		case r < 0x20 || r == 0x7f:
			return -1
		}
		return r
	}, s)
	lines := strings.Split(s, "\n")
	out := make([]string, 0, len(lines))
	blank := 0
	for _, l := range lines {
		l = strings.TrimRight(l, " \t")
		if strings.TrimSpace(l) == "" {
			blank++
			if blank > 1 {
				continue
			}
		} else {
			blank = 0
		}
		out = append(out, l)
	}
	return strings.TrimSpace(strings.Join(out, "\n"))
}

func wordCount(s string) int { return len(strings.Fields(s)) }

// OCRText rebuilds text from tesseract TSV output, keeping words recognised
// with at least minConf confidence. A photo with no writing yields "" instead
// of a line of noise.
func OCRText(tsv []byte, minConf float64) string {
	sc := bufio.NewScanner(bytes.NewReader(tsv))
	sc.Buffer(make([]byte, 64*1024), 1<<20)
	var b strings.Builder
	lastLine, lastPar := "", ""
	kept, total := 0, 0
	for sc.Scan() {
		f := strings.Split(sc.Text(), "\t")
		if len(f) < 12 || f[0] != "5" { // level 5 = word; skips headers
			continue
		}
		word := strings.TrimSpace(f[11])
		if word == "" {
			continue
		}
		total++
		conf, err := strconv.ParseFloat(f[10], 64)
		if err != nil || conf < minConf {
			continue
		}
		par := f[1] + "/" + f[2] + "/" + f[3]
		line := par + "/" + f[4]
		switch {
		case b.Len() == 0:
		case par != lastPar:
			b.WriteString("\n\n")
		case line != lastLine:
			b.WriteString("\n")
		default:
			b.WriteString(" ")
		}
		b.WriteString(word)
		lastLine, lastPar = line, par
		kept++
	}
	// Mostly unreadable: a photo, not a document. Count only real words (two or
	// more letters or digits), so a few confident specks are not kept as text.
	if real := realWords(b.String()); real < 3 || (total > 0 && float64(kept)/float64(total) < 0.3 && real < 10) {
		return ""
	}
	return clean(b.String())
}

var wordRe = regexp.MustCompile(`[\p{L}\p{N}]{2,}`)

func realWords(s string) int {
	n := 0
	for _, w := range strings.Fields(s) {
		if wordRe.MatchString(w) {
			n++
		}
	}
	return n
}

var whisperNoise = regexp.MustCompile(`(?i)^\s*[\[(](blank_audio|music|silence|no speech|inaudible|applause|laughter)[\])]\s*$`)

// whisperText drops whisper's markers for silence and music.
func whisperText(s string) string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		l = strings.TrimSpace(l)
		if l == "" || whisperNoise.MatchString(l) {
			continue
		}
		out = append(out, l)
	}
	return clean(strings.Join(out, "\n"))
}

// ocrListScript OCRs /in/0 .. /in/<n-1> in one tesseract run, so the language
// models load once. Arguments: n, languages.
const ocrListScript = `i=0; while [ "$i" -lt "$1" ]; do echo "/in/$i"; i=$((i+1)); done > /tmp/list.txt
exec tesseract /tmp/list.txt - -l "$2" --psm 3 tsv`

// OCRImages OCRs several images in one sandboxed tesseract run and returns
// one text per image, in order. If the output cannot be split into exactly one
// page per image (a file tesseract could not read, or one with several
// frames), it returns an error and the caller reads them one at a time.
func OCRImages(ctx context.Context, c Config, paths []string) ([]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	langs := c.OCRLangs
	if !langsRe.MatchString(langs) {
		langs = "eng"
	}
	out, trunc, err := c.Sandbox.RunMany(ctx, paths, time.Duration(len(paths))*time.Minute+2*time.Minute, nil,
		"sh", "-c", ocrListScript, "sh", strconv.Itoa(len(paths)), langs)
	if err != nil {
		return nil, err
	}
	if trunc {
		return nil, fmt.Errorf("output truncated")
	}
	pages, err := splitTSVPages(out, len(paths))
	if err != nil {
		return nil, err
	}
	texts := make([]string, len(paths))
	for i, p := range pages {
		texts[i] = OCRText(p, c.OCRMinConf)
	}
	return texts, nil
}

// splitTSVPages splits tesseract TSV by page_num into n pages, each with its
// own rows. Every page has a level-1 row, so a count other than n means the
// pages do not line up with the inputs.
func splitTSVPages(tsv []byte, n int) ([][]byte, error) {
	pages := make([][]byte, n)
	seen := 0
	for _, line := range bytes.Split(tsv, []byte("\n")) {
		f := bytes.SplitN(line, []byte("\t"), 3)
		if len(f) < 3 {
			continue
		}
		pg, err := strconv.Atoi(string(f[1]))
		if err != nil {
			continue // the header
		}
		if pg < 1 || pg > n {
			return nil, fmt.Errorf("page %d of %d", pg, n)
		}
		if string(f[0]) == "1" {
			seen++
		}
		pages[pg-1] = append(append(pages[pg-1], line...), '\n')
	}
	if seen != n {
		return nil, fmt.Errorf("%d pages for %d images", seen, n)
	}
	return pages, nil
}
