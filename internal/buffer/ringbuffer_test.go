package buffer

import (
	"path/filepath"
	"testing"
)

func TestRingBufferPersistenceAndFIFO(t *testing.T) {
	tmp := filepath.Join(t.TempDir(), "buf.ndjson")
	rb, err := New(tmp, 3)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	for i := 1; i <= 5; i++ {
		if err := rb.Push(map[string]int{"seq": i}); err != nil {
			t.Fatalf("Push %d failed: %v", i, err)
		}
	}
	if rb.Len() != 3 {
		t.Fatalf("expected cap=3, got %d", rb.Len())
	}

	// Reload from disk and verify FIFO kept 3, 4, 5
	rb2, err := New(tmp, 3)
	if err != nil {
		t.Fatalf("Reload failed: %v", err)
	}
	batch := rb2.PeekBatch(10)
	if len(batch) != 3 {
		t.Fatalf("expected 3 persisted items, got %d", len(batch))
	}
	if string(batch[0]) != `{"seq":3}` || string(batch[2]) != `{"seq":5}` {
		t.Fatalf("unexpected FIFO contents: %s .. %s", batch[0], batch[2])
	}

	if err := rb2.Ack(2); err != nil {
		t.Fatalf("Ack failed: %v", err)
	}
	if rb2.Len() != 1 {
		t.Fatalf("expected 1 remaining after ack, got %d", rb2.Len())
	}
}
