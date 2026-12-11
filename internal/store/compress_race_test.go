package store

import (
	"context"
	"encoding/json"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// Adding a dictionary while other goroutines decode must not disturb them.
func TestDictionaryChangeDuringDecodes(t *testing.T) {
	var input [][]byte
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 300; i++ {
		b, _ := json.Marshal(sampleMsg(i, base))
		input = append(input, b)
	}
	frame, err := z(0, input[0])
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := unz(frame); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	for i := 0; i < 5; i++ {
		d, err := buildDict(input[i*10:])
		if err != nil {
			t.Fatal(err)
		}
		id, _ := zstdDictID(d)
		if err := registerDict(id, d); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
}

// A process that opened the database before another one added a dictionary
// still reads rows written with it.
func TestDictionaryAddedByAnotherProcess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sb.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 300; i++ {
		if _, err := s.Append(ctx, sampleMsg(i, base), nil); err != nil {
			t.Fatal(err)
		}
	}
	s.Close()
	ro, err := OpenReadOnly(path)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	// "Another process": a daemon trains a dictionary and writes with it, then
	// this process forgets it, as if it had never loaded it.
	w, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := w.TrainDict(ctx, 300); err != nil || !ok {
		t.Fatalf("train: %v %v", ok, err)
	}
	m := sampleMsg(5000, base)
	if _, err := w.Append(ctx, m, nil); err != nil {
		t.Fatal(err)
	}
	id := w.dictID()
	w.Close()
	codec.mu.Lock()
	delete(codec.dicts, id)
	_ = rebuildDecoderLocked()
	codec.mu.Unlock()
	raw, err := ro.RawByEventID(ctx, m.ID)
	if err != nil || string(raw) != string(m.Raw) {
		t.Fatalf("read: %s %v", raw, err)
	}
}
