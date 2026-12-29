package lark

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	lark "github.com/larksuite/oapi-sdk-go/v3"

	"github.com/seahyc/switchboard-oss/internal/connectors"
)

// fakeLarkFiles is the Lark Open API for uploads and bot sends, in memory.
type fakeLarkFiles struct {
	mu          sync.Mutex
	refuseImage bool
	uploads     []string // "image" or "file:<type>:<name>"
	sends       []map[string]any
	paths       []string
}

func (f *fakeLarkFiles) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	f.paths = append(f.paths, r.Method+" "+r.URL.Path)
	switch {
	case strings.HasSuffix(r.URL.Path, "/tenant_access_token/internal"):
		_, _ = io.WriteString(w, `{"code":0,"tenant_access_token":"t-test","expire":7200}`)
	case r.URL.Path == "/open-apis/im/v1/images":
		if f.refuseImage {
			_, _ = io.WriteString(w, `{"code":234011,"msg":"image type not supported"}`)
			return
		}
		_ = r.ParseMultipartForm(32 << 20)
		f.uploads = append(f.uploads, "image:"+r.FormValue("image_type"))
		_, _ = io.WriteString(w, `{"code":0,"data":{"image_key":"img_1"}}`)
	case r.URL.Path == "/open-apis/im/v1/files":
		_ = r.ParseMultipartForm(32 << 20)
		f.uploads = append(f.uploads, "file:"+r.FormValue("file_type")+":"+r.FormValue("file_name"))
		_, _ = io.WriteString(w, `{"code":0,"data":{"file_key":"file_1"}}`)
	default: // a send or a reply
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		body["path"] = r.URL.Path
		f.sends = append(f.sends, body)
		_, _ = io.WriteString(w, `{"code":0,"data":{"message_id":"om_new"}}`)
	}
}

func fileConnector(t *testing.T, fake *fakeLarkFiles) *Connector {
	t.Helper()
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	return &Connector{client: lark.NewClient("cli_app", "secret", lark.WithOpenBaseUrl(srv.URL)), log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

var png1x1 = []byte("\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x06\x00\x00\x00\x1f\x15\xc4\x89")

func TestBotSendFileImageAndFile(t *testing.T) {
	fake := &fakeLarkFiles{}
	c := fileConnector(t, fake)
	ctx := context.Background()
	sent, err := c.BotSendFile(ctx, connectors.BotFileRequest{ChatID: "lark:oc_1", ReplyTo: "lark:om_ask", InThread: true, Key: "k", Name: "chart.png", Data: png1x1})
	if err != nil || sent.Format != "image" || sent.SentID != "lark:om_new" {
		t.Fatalf("image: %+v %v", sent, err)
	}
	if fake.uploads[0] != "image:message" || fake.sends[0]["msg_type"] != "image" || fake.sends[0]["path"] != "/open-apis/im/v1/messages/om_ask/reply" ||
		fake.sends[0]["reply_in_thread"] != true || !strings.Contains(fake.sends[0]["content"].(string), "img_1") || fake.sends[0]["uuid"] == nil {
		t.Fatalf("image send: %v %v", fake.uploads, fake.sends[0])
	}
	sent, err = c.BotSendFile(ctx, connectors.BotFileRequest{ChatID: "lark:oc_1", Name: "Q4 report.PDF", Data: []byte("%PDF-1.4 ...")})
	if err != nil || sent.Format != "file" {
		t.Fatalf("file: %+v %v", sent, err)
	}
	if fake.uploads[1] != "file:pdf:Q4 report.PDF" || fake.sends[1]["msg_type"] != "file" || fake.sends[1]["receive_id"] != "oc_1" ||
		!strings.Contains(fake.sends[1]["content"].(string), "file_1") {
		t.Fatalf("file send: %v %v", fake.uploads, fake.sends[1])
	}
}

// Lark refuses an mp4 or opus upload sent as a plain file (code 230055).
func TestBotSendFileVideoAndVoice(t *testing.T) {
	for name, want := range map[string]string{"film.MP4": "media", "note.opus": "audio", "notes.txt": "file"} {
		fake := &fakeLarkFiles{}
		sent, err := fileConnector(t, fake).BotSendFile(context.Background(), connectors.BotFileRequest{ChatID: "lark:oc_1", Name: name, Data: []byte("data")})
		if err != nil || sent.Format != "file" || fake.sends[0]["msg_type"] != want || !strings.Contains(fake.sends[0]["content"].(string), "file_1") {
			t.Errorf("%s: %+v %v %v", name, sent, err, fake.sends)
		}
	}
}

// box is an mp4 box around its content.
func box(kind string, content []byte) []byte {
	return append(append(binary.BigEndian.AppendUint32(nil, uint32(8+len(content))), kind...), content...)
}

// Lark stores a video without a cover as an unsupported message.
func TestBotSendFileVideoHasACoverAndALength(t *testing.T) {
	head := make([]byte, 100)
	binary.BigEndian.PutUint32(head[12:], 1000)
	binary.BigEndian.PutUint32(head[16:], 19840)
	film := append(box("ftyp", []byte("isom")), box("moov", box("mvhd", head))...)
	fake := &fakeLarkFiles{}
	if _, err := fileConnector(t, fake).BotSendFile(context.Background(), connectors.BotFileRequest{ChatID: "lark:oc_1", Name: "film.mp4", Data: film}); err != nil {
		t.Fatal(err)
	}
	var content map[string]any
	_ = json.Unmarshal([]byte(fake.sends[0]["content"].(string)), &content)
	if fake.sends[0]["msg_type"] != "media" || content["image_key"] != "img_1" || content["file_key"] != "file_1" || content["duration"] != 19840.0 {
		t.Fatalf("%v %v", fake.uploads, content)
	}
	long := make([]byte, 100)
	long[0] = 1
	binary.BigEndian.PutUint32(long[20:], 90000)
	binary.BigEndian.PutUint64(long[24:], 180000)
	if got := mp4Duration(box("moov", box("mvhd", long))); got != 2000 {
		t.Errorf("64-bit header: %d", got)
	}
	for _, broken := range [][]byte{nil, []byte("moov"), {0, 0, 0, 2, 'm', 'o', 'o', 'v'}, {0xff, 0xff, 0xff, 0xff, 'm', 'o', 'o', 'v'}, box("moov", box("mvhd", nil)), film[:len(film)-50]} {
		if got := mp4Duration(broken); got != 0 {
			t.Errorf("broken file: %d", got)
		}
	}
}

func TestBotSendFileRefusedImageGoesAsAFile(t *testing.T) {
	fake := &fakeLarkFiles{refuseImage: true}
	c := fileConnector(t, fake)
	sent, err := c.BotSendFile(context.Background(), connectors.BotFileRequest{ChatID: "lark:oc_1", Name: "chart.png", Data: png1x1})
	if err != nil || sent.Format != "file" || len(fake.uploads) != 1 || fake.uploads[0] != "file:stream:chart.png" {
		t.Fatalf("%+v %v %v", sent, err, fake.uploads)
	}
}

func TestBotSendFileRefusesBadRequests(t *testing.T) {
	c := fileConnector(t, &fakeLarkFiles{})
	for name, req := range map[string]connectors.BotFileRequest{
		"another platform": {ChatID: "telegram:1", Name: "a", Data: []byte("x")},
		"empty":            {ChatID: "lark:oc_1", Name: "a"},
		"no name":          {ChatID: "lark:oc_1", Data: []byte("x")},
		"too big":          {ChatID: "lark:oc_1", Name: "a", Data: bytes.Repeat([]byte("x"), LarkFileMax+1)},
	} {
		if _, err := c.BotSendFile(context.Background(), req); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestLarkFileType(t *testing.T) {
	for name, want := range map[string]string{"a.pdf": "pdf", "a.DOCX": "doc", "a.xlsx": "xls", "a.pptx": "ppt", "a.mp4": "mp4", "a.opus": "opus", "a.csv": "stream", "noext": "stream"} {
		if got := larkFileType(name); got != want {
			t.Errorf("%s: %s want %s", name, got, want)
		}
	}
}
