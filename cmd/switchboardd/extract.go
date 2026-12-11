package main

import (
	"flag"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/extract"
)

// Attachment and linked-document text extraction (docs/EXTRACT.md).
var (
	extractOn          = flag.Bool("extract", false, "extract text from attachments (PDF, Office, text, images by OCR, voice notes by transcription) and from linked Google and Lark documents, so search and grep find it; parsers run sandboxed with bubblewrap")
	extractWrap        = flag.String("extract-wrap", "nice -n 19 ionice -c 3", "command prefix for every parser, to lower its priority or place it in a capped group (e.g. systemd-run --user --quiet --scope --collect --slice=NAME.slice -- nice -n 19 ionice -c 3)")
	extractTools       = flag.String("extract-tools", "", "directory with bin/whisper-cli and models/ for transcription, mounted read-only in the sandbox (empty: no transcription)")
	extractModel       = flag.String("extract-whisper-model", "ggml-base-q5_1.bin", "whisper.cpp model file under <extract-tools>/models (base is about 4x faster than small on a busy ARM CPU)")
	extractThreads     = flag.Int("extract-threads", 2, "threads for transcription")
	extractOCRLangs    = flag.String("extract-ocr-langs", "eng", "tesseract languages, e.g. eng+ind+chi_sim")
	extractRate        = flag.Int("extract-rate-per-min", 6, "most attachments read per minute")
	extractEvicted     = flag.Int("extract-evicted-per-hour", 0, "attachments of important chats whose bytes were evicted before they were read, fetched again and read per hour, newest first (0 = none)")
	extractLinks       = flag.Int("extract-links-per-hour", 0, "documents linked from messages exported and read per hour, newest first (0 = none)")
	extractAudioMax    = flag.Int("extract-audio-max-seconds", 4*3600, "how much of a recording is transcribed at most")
	extractChunk       = flag.Int("extract-chunk-seconds", 120, "seconds of a recording transcribed per sandboxed run; progress is saved after each")
	extractFrames      = flag.Int("extract-video-frames", 3, "frames of a video OCR'd for on-screen text (0 = none)")
	extractMaxMB       = flag.Int("extract-max-file-mb", 64, "larger files are not read")
	extractMaxRecMB    = flag.Int("extract-max-recording-mb", 512, "larger recordings (voice, audio, video) are not read")
	extractBatch       = flag.Int("extract-batch", 8, "stored attachments taken at once; the images among them are OCR'd in one run")
	extractMinMemMB    = flag.Int("extract-min-mem-mb", 1536, "pause while less memory than this is available")
	extractMaxLoadCPU  = flag.Float64("extract-max-load-per-cpu", 8, "pause while the 1-minute load average per CPU is above this")
	extractMemLimitMB  = flag.Int("extract-mem-limit-mb", 3072, "address-space limit of a parser")
	extractCPUSeconds  = flag.Int("extract-cpu-seconds", 900, "CPU-time limit of a parser")
	extractOCRMinConf  = flag.Float64("extract-ocr-min-conf", 60, "OCR words recognised with less confidence are dropped")
	extractPDFOCRPages = flag.Int("extract-pdf-ocr-pages", 10, "pages of a PDF without a text layer that are OCR'd")
)

// runExtractHelper runs a sandboxed parser when the daemon is started as one.
func runExtractHelper() {
	if len(os.Args) > 1 && os.Args[1] == extract.HelperArg {
		os.Exit(extract.HelperMain(os.Args[2:]))
	}
}

// extractConfig builds the worker's settings from the flags; nil when off.
func extractConfig(logger *slog.Logger) *extract.WorkerConfig {
	if !*extractOn {
		return nil
	}
	self, err := os.Executable()
	if err == nil {
		self, err = filepath.EvalSymlinks(self)
	}
	if err != nil {
		logger.Warn("extract: cannot find own executable; office and text files will not be read", "err", err)
		self = ""
	}
	sb := extract.Sandbox{
		Wrap:       strings.Fields(*extractWrap),
		Helper:     self,
		ToolsDir:   *extractTools,
		MemBytes:   int64(*extractMemLimitMB) << 20,
		CPUSeconds: *extractCPUSeconds,
		TmpBytes:   512 << 20,
		MaxOutput:  2 << 20,
	}
	sb.LookTools()
	ec := extract.Config{
		Sandbox:         sb,
		OCRLangs:        *extractOCRLangs,
		OCRMinConf:      *extractOCRMinConf,
		PDFOCRPages:     *extractPDFOCRPages,
		AudioMaxSeconds: *extractAudioMax,
		ChunkSeconds:    *extractChunk,
		VideoFrames:     *extractFrames,
		Threads:         *extractThreads,
	}
	if *extractTools != "" {
		bin := filepath.Join(*extractTools, "bin", "whisper-cli")
		model := filepath.Join(*extractTools, "models", filepath.Base(*extractModel))
		if fileExists(bin) && fileExists(model) {
			ec.WhisperBin = "/tools/bin/whisper-cli"
			ec.WhisperModel = "/tools/models/" + filepath.Base(*extractModel)
		} else {
			logger.Warn("extract: whisper-cli or model missing; voice notes will not be transcribed", "tools", *extractTools)
		}
	}
	return &extract.WorkerConfig{
		Extract:           ec,
		RatePerMin:        *extractRate,
		EvictedPerHour:    *extractEvicted,
		LinksPerHour:      *extractLinks,
		MaxBytes:          int64(*extractMaxMB) << 20,
		MaxRecordingBytes: int64(*extractMaxRecMB) << 20,
		Batch:             *extractBatch,
		MinMemAvailMB:     int64(*extractMinMemMB),
		MaxLoadPerCPU:     *extractMaxLoadCPU,
		RetryAfter:        time.Hour,
	}
}

func fileExists(p string) bool {
	st, err := os.Stat(p)
	return err == nil && st.Mode().IsRegular()
}
