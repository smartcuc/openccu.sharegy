package buffer

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
)

// RingBuffer is a zero-CGO, disk-backed NDJSON Store-&-Forward queue for offline resilience.
type RingBuffer struct {
	mu         sync.Mutex
	path       string
	maxRecords int
	items      []json.RawMessage
}

// New creates or reloads a persistent offline telemetry queue.
func New(path string, maxRecords int) (*RingBuffer, error) {
	if maxRecords <= 0 {
		maxRecords = 20000
	}
	rb := &RingBuffer{
		path:       path,
		maxRecords: maxRecords,
		items:      make([]json.RawMessage, 0, 256),
	}
	if path != "" {
		if err := rb.load(); err != nil {
			return rb, err
		}
	}
	return rb, nil
}

func (rb *RingBuffer) load() error {
	f, err := os.Open(rb.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		cp := make([]byte, len(line))
		copy(cp, line)
		if json.Valid(cp) {
			rb.items = append(rb.items, json.RawMessage(cp))
		}
	}
	if len(rb.items) > rb.maxRecords {
		rb.items = rb.items[len(rb.items)-rb.maxRecords:]
	}
	return scanner.Err()
}

func (rb *RingBuffer) persistLocked() error {
	if rb.path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(rb.path), 0o755); err != nil {
		return err
	}
	tmp := rb.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	for _, raw := range rb.items {
		if _, err := w.Write(raw); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return err
		}
		if err := w.WriteByte('\n'); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return err
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, rb.path)
}

// Push appends a JSON payload to the FIFO buffer, evicting oldest entries when full.
func (rb *RingBuffer) Push(payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if len(rb.items) >= rb.maxRecords {
		drop := len(rb.items) - rb.maxRecords + 1
		rb.items = append([]json.RawMessage(nil), rb.items[drop:]...)
	}
	rb.items = append(rb.items, json.RawMessage(raw))
	return rb.persistLocked()
}

// PeekBatch returns up to n oldest queued frames without removing them.
func (rb *RingBuffer) PeekBatch(n int) []json.RawMessage {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if n <= 0 || len(rb.items) == 0 {
		return nil
	}
	if n > len(rb.items) {
		n = len(rb.items)
	}
	out := make([]json.RawMessage, n)
	copy(out, rb.items[:n])
	return out
}

// Ack removes the oldest n transmitted frames and persists the remaining queue.
func (rb *RingBuffer) Ack(n int) error {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if n <= 0 || len(rb.items) == 0 {
		return nil
	}
	if n >= len(rb.items) {
		rb.items = rb.items[:0]
	} else {
		rb.items = append([]json.RawMessage(nil), rb.items[n:]...)
	}
	return rb.persistLocked()
}

// Len returns the number of buffered offline frames.
func (rb *RingBuffer) Len() int {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	return len(rb.items)
}
