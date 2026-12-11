package extract

import (
	"archive/zip"
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The test binary doubles as the sandboxed helper.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == HelperArg {
		os.Exit(HelperMain(os.Args[2:]))
	}
	os.Exit(m.Run())
}

func TestClassify(t *testing.T) {
	cases := []struct {
		typ, mime, name string
		head            []byte
		want            Kind
	}{
		{"file", "", "x.bin", []byte("%PDF-1.7\n"), KindPDF},
		{"file", "application/octet-stream", "report.docx", []byte("PK\x03\x04rest"), KindOffice},
		{"document", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "", []byte("PK\x03\x04"), KindOffice},
		{"file", "application/zip", "a.zip", []byte("PK\x03\x04"), KindUnsupported},
		{"image", "image/jpeg", "", []byte("\xff\xd8\xff\xe0\x00\x10JFIF"), KindImage},
		{"file", "image/png", "", []byte("\x89PNG\r\n\x1a\n"), KindImage},
		{"voice", "audio/ogg; codecs=opus", "", []byte("OggS\x00\x02"), KindAudio},
		{"audio", "audio/mp4", "", []byte("\x00\x00\x00\x20ftypM4A \x00\x00"), KindAudio},
		{"video", "video/mp4", "", []byte("\x00\x00\x00\x20ftypisom"), KindVideo},
		{"document", "", "clip.mp4", []byte("\x00\x00\x00\x18ftypisom\x00\x00\x02\x00isomiso2"), KindVideo},
		{"sticker", "video/webm", "", nil, KindUnsupported},
		{"sticker", "image/webp", "", []byte("RIFF\x00\x00\x00\x00WEBP"), KindUnsupported},
		{"file", "text/csv", "a.csv", []byte("a,b\n1,2\n"), KindText},
		{"file", "", "page.html", []byte("<!DOCTYPE html><html>"), KindHTML},
		// A file named .pdf that is really a JPEG is read as an image.
		{"file", "application/pdf", "fake.pdf", []byte("\xff\xd8\xff\xe0\x00\x10JFIF"), KindImage},
	}
	for _, c := range cases {
		if got := Classify(c.typ, c.mime, c.name, c.head); got != c.want {
			t.Errorf("Classify(%q,%q,%q) = %q, want %q", c.typ, c.mime, c.name, got, c.want)
		}
	}
}

func TestOCRText(t *testing.T) {
	tsv := "level\tpage_num\tblock_num\tpar_num\tline_num\tword_num\tleft\ttop\twidth\theight\tconf\ttext\n" +
		"1\t1\t0\t0\t0\t0\t0\t0\t100\t100\t-1\t\n" +
		"5\t1\t1\t1\t1\t1\t0\t0\t1\t1\t96.1\tTotal\n" +
		"5\t1\t1\t1\t1\t2\t0\t0\t1\t1\t91.0\tdue\n" +
		"5\t1\t1\t1\t2\t1\t0\t0\t1\t1\t88.0\tFriday\n" +
		"5\t1\t1\t1\t2\t2\t0\t0\t1\t1\t12.0\t~~#\n" +
		"5\t1\t2\t1\t1\t1\t0\t0\t1\t1\t90.0\tThanks\n"
	got := OCRText([]byte(tsv), 60)
	want := "Total due\nFriday\n\nThanks"
	if got != want {
		t.Fatalf("OCRText = %q, want %q", got, want)
	}
	noise := "5\t1\t1\t1\t1\t1\t0\t0\t1\t1\t30\tx\n5\t1\t1\t1\t1\t2\t0\t0\t1\t1\t70\tab\n"
	if got := OCRText([]byte(noise), 60); got != "" {
		t.Fatalf("photo noise kept: %q", got)
	}
}

func TestWhisperText(t *testing.T) {
	got := whisperText(" [BLANK_AUDIO]\n Meet me at the station at six.\n(music)\n")
	if got != "Meet me at the station at six." {
		t.Fatalf("whisperText = %q", got)
	}
}

func writeZip(t *testing.T, files map[string]string) string {
	t.Helper()
	var b bytes.Buffer
	zw := zip.NewWriter(&b)
	for name, body := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		w.Write([]byte(body))
	}
	zw.Close()
	p := filepath.Join(t.TempDir(), "doc")
	if err := os.WriteFile(p, b.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func helperOut(t *testing.T, kind, path string) string {
	t.Helper()
	cmd := exec.Command(os.Args[0], HelperArg, kind, path)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		t.Fatalf("helper %s: %v: %s", kind, err, errb.String())
	}
	return out.String()
}

func TestHelperOffice(t *testing.T) {
	docx := writeZip(t, map[string]string{
		"[Content_Types].xml": "<Types/>",
		"word/document.xml": `<w:document xmlns:w="w"><w:body><w:p><w:r><w:t>Lease agreement</w:t></w:r></w:p>` +
			`<w:p><w:r><w:t xml:space="preserve">Rent is </w:t></w:r><w:r><w:t>due monthly</w:t></w:r></w:p></w:body></w:document>`,
	})
	if got := helperOut(t, "office", docx); !strings.Contains(got, "Lease agreement\nRent is due monthly") {
		t.Fatalf("docx = %q", got)
	}
	xlsx := writeZip(t, map[string]string{
		"xl/workbook.xml":      "<workbook/>",
		"xl/sharedStrings.xml": `<sst><si><t>Item</t></si><si><t>Price</t></si><si><r><t>Sofa</t></r></si></sst>`,
		"xl/worksheets/sheet1.xml": `<worksheet><sheetData><row><c t="s"><v>0</v></c><c t="s"><v>1</v></c></row>` +
			`<row><c t="s"><v>2</v></c><c><v>450</v></c></row><row><c t="inlineStr"><is><t>Note</t></is></c></row></sheetData></worksheet>`,
	})
	if got := helperOut(t, "office", xlsx); got != "Item\tPrice\nSofa\t450\nNote\n" {
		t.Fatalf("xlsx = %q", got)
	}
	pptx := writeZip(t, map[string]string{
		"ppt/presentation.xml":    "<p/>",
		"ppt/slides/slide10.xml":  `<p:sld><a:p><a:r><a:t>Tenth</a:t></a:r></a:p></p:sld>`,
		"ppt/slides/slide2.xml":   `<p:sld><a:p><a:r><a:t>Second</a:t></a:r></a:p></p:sld>`,
		"ppt/slideLayouts/x1.xml": `<a:t>layout</a:t>`,
	})
	got := helperOut(t, "office", pptx)
	if !strings.Contains(got, "Second") || strings.Index(got, "Second") > strings.Index(got, "Tenth") || strings.Contains(got, "layout") {
		t.Fatalf("pptx = %q", got)
	}
}

func TestHelperHTMLAndText(t *testing.T) {
	p := filepath.Join(t.TempDir(), "h")
	os.WriteFile(p, []byte(`<html><head><style>x{}</style><script>alert(1)</script></head><body><p>Visible words</p></body></html>`), 0o600)
	got := helperOut(t, "html", p)
	if !strings.Contains(got, "Visible words") || strings.Contains(got, "alert") {
		t.Fatalf("html = %q", got)
	}
	os.WriteFile(p, []byte("plain \xff text"), 0o600)
	if got := helperOut(t, "text", p); got != "plain  text" {
		t.Fatalf("text = %q", got)
	}
}

func TestHelperZipBombCapped(t *testing.T) {
	// A sheet that inflates far beyond the output cap stops at the cap.
	big := "<worksheet><sheetData>" + strings.Repeat(`<row><c t="inlineStr"><is><t>AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA</t></is></c></row>`, 100000) + "</sheetData></worksheet>"
	p := writeZip(t, map[string]string{"xl/workbook.xml": "<w/>", "xl/worksheets/sheet1.xml": big})
	if got := helperOut(t, "office", p); len(got) > helperMaxOut {
		t.Fatalf("output %d bytes over the cap", len(got))
	}
}

// sandboxOrSkip returns a sandbox that works here, or skips.
func sandboxOrSkip(t *testing.T) Sandbox {
	t.Helper()
	sb := Sandbox{Helper: os.Args[0], MaxOutput: 1 << 20, MemBytes: 2 << 30, CPUSeconds: 60}
	sb.LookTools()
	if sb.Bwrap == "" {
		t.Skip("bwrap not installed")
	}
	p := filepath.Join(t.TempDir(), "probe")
	os.WriteFile(p, []byte("x"), 0o600)
	if _, _, err := sb.Run(context.Background(), p, 10*time.Second, nil, "true"); err != nil {
		t.Skipf("bwrap cannot run here: %v", err)
	}
	return sb
}

func TestSandboxConfines(t *testing.T) {
	sb := sandboxOrSkip(t)
	p := filepath.Join(t.TempDir(), "in")
	os.WriteFile(p, []byte("hello"), 0o600)
	ctx := context.Background()
	out, _, err := sb.Run(ctx, p, 10*time.Second, nil, "cat", Input)
	if err != nil || string(out) != "hello" {
		t.Fatalf("cat = %q %v", out, err)
	}
	home, _ := os.UserHomeDir()
	if _, _, err := sb.Run(ctx, p, 10*time.Second, nil, "ls", home); err == nil {
		t.Fatal("home directory visible in the sandbox")
	}
	if _, _, err := sb.Run(ctx, p, 10*time.Second, nil, "sh", "-c", "echo x > /in/f"); err == nil {
		t.Fatal("input writable in the sandbox")
	}
	if _, _, err := sb.Run(ctx, p, 2*time.Second, nil, "sleep", "30"); err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("no timeout: %v", err)
	}
	sb.MaxOutput = 10
	out, trunc, err := sb.Run(ctx, p, 10*time.Second, nil, "sh", "-c", "yes | head -c 100000")
	if err != nil || len(out) != 10 || !trunc {
		t.Fatalf("output cap: %d %v %v", len(out), trunc, err)
	}
	// The Go helper runs inside the sandbox.
	sb.MaxOutput = 1 << 20
	docx := writeZip(t, map[string]string{"word/document.xml": `<w:document><w:p><w:t>Sandboxed doc</w:t></w:p></w:document>`})
	res, err := Extract(ctx, Config{Sandbox: sb}, KindOffice, docx)
	if err != nil || res.Text != "Sandboxed doc" {
		t.Fatalf("office in sandbox = %+v %v", res, err)
	}
}

func TestNoSandboxRefuses(t *testing.T) {
	sb := Sandbox{}
	if _, _, err := sb.Run(context.Background(), "/etc/hostname", time.Second, nil, "cat", Input); err != ErrNoSandbox {
		t.Fatalf("err = %v", err)
	}
}

// TestRealFiles reads files named in SBX_REAL ("path,path,…") through the full
// pipeline, for checking a deployment by hand. It prints sizes and timings,
// never the text.
func TestRealFiles(t *testing.T) {
	list := os.Getenv("SBX_REAL")
	if list == "" {
		t.Skip("SBX_REAL not set")
	}
	sb := sandboxOrSkip(t)
	sb.Wrap = strings.Fields(os.Getenv("SBX_WRAP"))
	sb.ToolsDir = os.Getenv("SBX_TOOLS")
	sb.MemBytes = 3 << 30
	cfg := Config{Sandbox: sb, OCRLangs: envOr("SBX_LANGS", "eng"), OCRMinConf: 60, PDFOCRPages: 3, AudioMaxSeconds: 600, Threads: 2}
	if sb.ToolsDir != "" {
		cfg.WhisperBin, cfg.WhisperModel = "/tools/bin/whisper-cli", "/tools/models/"+envOr("SBX_MODEL", "ggml-base-q5_1.bin")
	}
	mask := strings.NewReplacer("0", "#", "1", "#", "2", "#", "3", "#", "4", "#", "5", "#", "6", "#", "7", "#", "8", "#", "9", "#")
	for _, p := range strings.Split(list, ",") {
		head, _ := readHead(p, 512)
		kind := Classify("file", "", "", head)
		start := time.Now()
		res, err := Extract(context.Background(), cfg, kind, p)
		words := strings.Fields(res.Text)
		e := ""
		if err != nil {
			e = mask.Replace(err.Error())
		}
		t.Logf("%s kind=%s extractor=%s took=%s chars=%d words=%d err=%s",
			filepath.Base(p)[:8], kind, res.Extractor, time.Since(start).Round(time.Millisecond), len(res.Text), len(words), e)
	}
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
