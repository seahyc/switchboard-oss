package extract

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// TestCalibrateBatch OCRs the SBX_CALIB images in batches of 8 and one by
// one, and checks the batch gives each image the same text, faster. Numbers only.
func TestCalibrateBatch(t *testing.T) {
	list := os.Getenv("SBX_CALIB")
	if list == "" {
		t.Skip("SBX_CALIB not set")
	}
	sb := sandboxOrSkip(t)
	sb.CPUSeconds = 600
	sb.Wrap = strings.Fields(os.Getenv("SBX_WRAP"))
	sb.MemBytes = 3 << 30
	c := Config{Sandbox: sb, OCRLangs: envOr("SBX_LANGS", "eng"), OCRMinConf: 60}
	b, err := os.ReadFile(list)
	if err != nil {
		t.Fatal(err)
	}
	var paths []string
	for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		if _, p, ok := strings.Cut(l, "\t"); ok {
			paths = append(paths, p)
		}
	}
	if len(paths) > 48 {
		paths = paths[:48]
	}
	ctx := context.Background()
	var batchTime, singleTime time.Duration
	same, differ := 0, 0
	for i := 0; i < len(paths); i += 8 {
		group := paths[i:min(i+8, len(paths))]
		start := time.Now()
		texts, err := OCRImages(ctx, c, group)
		batchTime += time.Since(start)
		if err != nil {
			t.Fatalf("batch %d: %v", i/8, err)
		}
		for k, p := range group {
			start := time.Now()
			r, err := Extract(ctx, c, KindImage, p)
			singleTime += time.Since(start)
			if err != nil {
				t.Fatalf("single: %v", err)
			}
			if r.Text == texts[k] {
				same++
			} else {
				differ++
			}
		}
	}
	fmt.Printf("images=%d same_text=%d different=%d batch=%.1fs single=%.1fs\n", len(paths), same, differ, batchTime.Seconds(), singleTime.Seconds())
	if differ > 0 {
		t.Errorf("%d images read differently in a batch", differ)
	}
}
