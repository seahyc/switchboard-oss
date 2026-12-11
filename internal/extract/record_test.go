package extract

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseProbe(t *testing.T) {
	out := "codec_type=video\nDISPOSITION:default=1\nDISPOSITION:attached_pic=1\ncodec_type=audio\nDISPOSITION:attached_pic=0\nduration=612.480000\n"
	p := parseProbe([]byte(out))
	if !p.HasAudio || p.HasVideo || p.Seconds != 612.48 {
		t.Fatalf("audio with cover art: %+v", p)
	}
	p = parseProbe([]byte("codec_type=video\nDISPOSITION:attached_pic=0\nduration=N/A\n"))
	if p.HasAudio || !p.HasVideo || p.Seconds != 0 {
		t.Fatalf("silent video: %+v", p)
	}
}

func TestFrameTimes(t *testing.T) {
	if got := frameTimes(100, 3); len(got) != 3 || got[0] != 10 || got[1] != 50 || got[2] != 90 {
		t.Fatalf("frames %v", got)
	}
	if got := frameTimes(0, 3); len(got) != 1 {
		t.Fatalf("unknown length %v", got)
	}
}

// TestTranscribeInChunks runs the real chunking with ffmpeg in the sandbox and
// a stand-in for whisper that reports the size of each chunk it is given.
func TestTranscribeInChunks(t *testing.T) {
	sb := sandboxOrSkip(t)
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	dir := t.TempDir()
	audio := filepath.Join(dir, "rec.ogg")
	if out, err := exec.Command("ffmpeg", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", "sine=frequency=440:duration=150",
		"-c:a", "libvorbis", audio).CombinedOutput(); err != nil {
		t.Skipf("ffmpeg cannot make a test file: %v %s", err, out)
	}
	tools := filepath.Join(dir, "tools")
	os.MkdirAll(filepath.Join(tools, "bin"), 0o755)
	fake := "#!/bin/sh\n# -m model -f file ...\nf=\"$4\"\necho \"chunk of $(stat -c %s \"$f\") bytes\"\necho \"[BLANK_AUDIO]\"\n"
	if err := os.WriteFile(filepath.Join(tools, "bin", "whisper"), []byte(fake), 0o755); err != nil {
		t.Fatal(err)
	}
	sb.ToolsDir = tools
	c := Config{Sandbox: sb, WhisperBin: "/tools/bin/whisper", WhisperModel: "/tools/m.bin", ChunkSeconds: 60, AudioMaxSeconds: 3600, Threads: 1}
	ctx := context.Background()

	var saved []Progress
	res, err := Transcribe(ctx, c, KindAudio, audio, Progress{}, func(p Progress) error { saved = append(saved, p); return nil })
	if err != nil {
		t.Fatal(err)
	}
	// 150 s in 60 s chunks: 60 + 60 + 30.
	lines := strings.Split(res.Text, "\n")
	if len(lines) != 3 || res.Extractor != "whisper" || res.Note != "" {
		t.Fatalf("text %q extractor %q note %q", res.Text, res.Extractor, res.Note)
	}
	if !strings.Contains(lines[0], "1920") || !strings.Contains(lines[2], "960") {
		t.Fatalf("chunk sizes %q", lines)
	}
	if len(saved) != 3 || saved[2].Offset != 180 || saved[2].Text != res.Text {
		t.Fatalf("progress %+v", saved)
	}

	// Resuming after the first chunk reads only the rest.
	res2, err := Transcribe(ctx, c, KindAudio, audio, saved[0], nil)
	if err != nil || res2.Text != res.Text {
		t.Fatalf("resume: %q %v", res2.Text, err)
	}

	// A cap stops early and says how much was read.
	c.AudioMaxSeconds = 60
	res3, err := Transcribe(ctx, c, KindAudio, audio, Progress{}, nil)
	if err != nil || len(strings.Split(res3.Text, "\n")) != 1 || res3.Note != "first 60s" {
		t.Fatalf("capped: %q %q %v", res3.Text, res3.Note, err)
	}

	// A video without sound and without a tesseract-readable frame yields nothing, not an error.
	video := filepath.Join(dir, "clip.mp4")
	if out, err := exec.Command("ffmpeg", "-nostdin", "-loglevel", "error", "-f", "lavfi", "-i", "color=c=gray:s=320x240:d=3",
		"-pix_fmt", "yuv420p", video).CombinedOutput(); err != nil {
		t.Skipf("ffmpeg cannot make a test video: %v %s", err, out)
	}
	c.VideoFrames = 2
	res4, err := Transcribe(ctx, c, KindVideo, video, Progress{}, nil)
	if err != nil || res4.Text != "" || res4.Extractor != "tesseract" {
		t.Fatalf("silent video: %+v %v", res4, err)
	}
}

func TestSplitTSVPages(t *testing.T) {
	tsv := "level\tpage_num\tblock_num\tpar_num\tline_num\tword_num\tleft\ttop\twidth\theight\tconf\ttext\n" +
		"1\t1\t0\t0\t0\t0\t0\t0\t10\t10\t-1\t\n" +
		"5\t1\t1\t1\t1\t1\t0\t0\t1\t1\t96\talpha\n" +
		"1\t2\t0\t0\t0\t0\t0\t0\t10\t10\t-1\t\n" +
		"1\t3\t0\t0\t0\t0\t0\t0\t10\t10\t-1\t\n" +
		"5\t3\t1\t1\t1\t1\t0\t0\t1\t1\t96\tgamma\n"
	pages, err := splitTSVPages([]byte(tsv), 3)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(pages[0]), "alpha") || strings.Contains(string(pages[1]), "\t5\t") || !strings.Contains(string(pages[2]), "gamma") {
		t.Fatalf("pages %q", pages)
	}
	if _, err := splitTSVPages([]byte(tsv), 4); err == nil {
		t.Fatal("a missing page must not line up")
	}
	if _, err := splitTSVPages([]byte(tsv), 2); err == nil {
		t.Fatal("an extra page must not line up")
	}
}
