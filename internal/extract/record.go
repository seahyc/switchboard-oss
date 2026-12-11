package extract

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// Progress is how far a recording has been transcribed: the next offset in
// seconds and the text so far.
type Progress struct {
	Offset int
	Text   string
}

// Probe is what ffprobe says about a recording.
type Probe struct {
	Seconds  float64 // 0 when unknown
	HasAudio bool
	HasVideo bool
}

const (
	endMarker   = "@@sbx-end@@"
	frameMarker = "@@sbx-frame@@"
)

// chunkScript cuts one chunk of the audio track to 16 kHz mono and transcribes
// it. It prints endMarker when the chunk is the last (shorter than asked).
// Arguments: offset, length, whisper binary, model, threads.
const chunkScript = `ffmpeg -nostdin -hide_banner -loglevel error -ss "$1" -t "$2" -i /in/f -vn -ar 16000 -ac 1 -c:a pcm_s16le -f wav /tmp/a.wav || exit 1
n=$(stat -c %s /tmp/a.wav)
if [ "$n" -lt 16044 ]; then echo ` + endMarker + `; exit 0; fi
"$3" -m "$4" -f /tmp/a.wav -t "$5" -l auto -nt -np || exit 1
if [ "$n" -lt $(( $2 * 32000 )) ]; then echo ` + endMarker + `; fi`

// framesScript OCRs one frame at each of the given offsets.
// Arguments: languages, then offsets in seconds.
const framesScript = `l="$1"; shift
for t in "$@"; do
  echo ` + frameMarker + `
  ffmpeg -nostdin -hide_banner -loglevel error -ss "$t" -i /in/f -frames:v 1 -vf "scale='min(1600,iw)':-2" -f image2 /tmp/k.png 2>/dev/null || continue
  tesseract /tmp/k.png - -l "$l" --psm 3 tsv 2>/dev/null
  rm -f /tmp/k.png
done`

// ProbeRecording asks ffprobe, sandboxed, for a recording's length and streams.
func ProbeRecording(ctx context.Context, c Config, path string) (Probe, error) {
	out, _, err := c.Sandbox.Run(ctx, path, time.Minute, nil,
		"ffprobe", "-v", "error", "-show_entries", "format=duration:stream=codec_type,disposition", "-of", "default=nw=1", Input)
	if err != nil {
		return Probe{}, err
	}
	return parseProbe(out), nil
}

func parseProbe(out []byte) Probe {
	var p Probe
	attached := false
	sc := bufio.NewScanner(bytes.NewReader(out))
	kind := ""
	flush := func() {
		switch kind {
		case "audio":
			p.HasAudio = true
		case "video":
			if !attached { // cover art in an audio file is not a video
				p.HasVideo = true
			}
		}
		kind, attached = "", false
	}
	for sc.Scan() {
		k, v, ok := strings.Cut(strings.TrimSpace(sc.Text()), "=")
		if !ok {
			continue
		}
		switch k {
		case "codec_type":
			flush()
			kind = v
		case "DISPOSITION:attached_pic":
			attached = v == "1"
		case "duration":
			if x, err := strconv.ParseFloat(v, 64); err == nil && x > 0 && !math.IsInf(x, 0) {
				p.Seconds = x
			}
		}
	}
	flush()
	return p
}

// Transcribe reads a recording chunk by chunk, each in its own sandboxed run,
// starting from a saved Progress, and calls save after each chunk so a long
// recording resumes where it stopped. For a video it also OCRs a few frames.
func Transcribe(ctx context.Context, c Config, kind Kind, path string, from Progress, save func(Progress) error) (Result, error) {
	langs := c.OCRLangs
	if !langsRe.MatchString(langs) {
		langs = "eng"
	}
	probe, perr := ProbeRecording(ctx, c, path)
	if perr != nil {
		if ctx.Err() != nil {
			return Result{}, ctx.Err()
		}
		// ffprobe could not read it; try the audio anyway.
		probe = Probe{HasAudio: true}
	}
	if kind == KindAudio && perr == nil && !probe.HasAudio {
		return Result{}, fmt.Errorf("no audio stream")
	}

	var screen string
	if kind == KindVideo && probe.HasVideo && c.VideoFrames > 0 && from.Offset == 0 {
		args := []string{"sh", "-c", framesScript, "sh", langs}
		for _, t := range frameTimes(probe.Seconds, c.VideoFrames) {
			args = append(args, strconv.FormatFloat(t, 'f', 2, 64))
		}
		out, _, err := c.Sandbox.Run(ctx, path, time.Duration(c.VideoFrames)*time.Minute+time.Minute, nil, args...)
		if err != nil && ctx.Err() != nil {
			return Result{}, ctx.Err()
		}
		screen = framesText(out, c.OCRMinConf)
	}

	text, off := from.Text, from.Offset
	capped := false
	transcribed := false
	if probe.HasAudio {
		if c.WhisperBin == "" || c.WhisperModel == "" {
			if kind == KindAudio {
				return Result{}, fmt.Errorf("transcription not configured")
			}
		} else {
			chunk := max(c.ChunkSeconds, 30)
			limit := max(c.AudioMaxSeconds, chunk)
			threads := max(c.Threads, 1)
			sb := c.Sandbox
			// Transcription is slow on a busy CPU: allow CPU time in proportion.
			sb.CPUSeconds = max(sb.CPUSeconds, chunk*threads*6+300)
			transcribed = true
			for {
				if off >= limit {
					capped = probe.Seconds == 0 || float64(off) < probe.Seconds
					break
				}
				if probe.Seconds > 0 && float64(off) >= probe.Seconds {
					break
				}
				out, _, err := sb.Run(ctx, path, time.Duration(chunk)*8*time.Second+2*time.Minute, nil,
					"sh", "-c", chunkScript, "sh", strconv.Itoa(off), strconv.Itoa(chunk), c.WhisperBin, c.WhisperModel, strconv.Itoa(threads))
				if err != nil {
					return Result{}, fmt.Errorf("at %ds: %w", off, err)
				}
				s := string(out)
				end := strings.Contains(s, endMarker)
				text = joinText(text, whisperText(strings.ReplaceAll(s, endMarker, "")))
				off += chunk
				if save != nil {
					if err := save(Progress{Offset: off, Text: text}); err != nil {
						return Result{}, err
					}
				}
				if end {
					break
				}
			}
		}
	}

	res := Result{Text: text}
	switch {
	case transcribed && screen != "":
		res.Extractor = "whisper+tesseract"
	case transcribed:
		res.Extractor = "whisper"
	case screen != "" || kind == KindVideo:
		res.Extractor = "tesseract"
	default:
		return Result{}, fmt.Errorf("nothing to read")
	}
	if screen != "" {
		res.Text = joinText(res.Text, "[on screen]\n"+screen)
	}
	if capped {
		res.Note = fmt.Sprintf("first %ds", off)
	}
	return res, nil
}

// frameTimes spreads n frames over a video, avoiding the very start and end.
func frameTimes(seconds float64, n int) []float64 {
	if seconds <= 0 {
		return []float64{1}
	}
	if seconds < 2 || n <= 1 {
		return []float64{seconds / 2}
	}
	out := make([]float64, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, seconds*(0.1+0.8*float64(i)/float64(n-1)))
	}
	return out
}

// framesText OCRs each frame's TSV and keeps distinct text.
func framesText(out []byte, minConf float64) string {
	seen := map[string]bool{}
	var parts []string
	for _, f := range strings.Split(string(out), frameMarker) {
		t := OCRText([]byte(f), minConf)
		if t == "" || seen[t] {
			continue
		}
		seen[t] = true
		parts = append(parts, t)
	}
	return strings.Join(parts, "\n")
}

func joinText(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "":
		return a
	}
	return a + "\n" + b
}
