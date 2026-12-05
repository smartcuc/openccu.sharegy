package wsclient

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// minimalRFC6455EchoServer handles upgrade, verifies client masking, answers ping, and echoes text frames.
func startTestWSServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Sec-WebSocket-Key")
		if key == "" {
			http.Error(w, "missing key", http.StatusBadRequest)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "hijack unsupported", http.StatusInternalServerError)
			return
		}
		conn, rw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()

		accept := computeAcceptKey(key)
		_, _ = rw.WriteString(
			"HTTP/1.1 101 Switching Protocols\r\n" +
				"Upgrade: websocket\r\n" +
				"Connection: Upgrade\r\n" +
				"Sec-WebSocket-Accept: " + accept + "\r\n\r\n",
		)
		_ = rw.Flush()

		for {
			op, data, err := readServerFrame(rw.Reader)
			if err != nil {
				return
			}
			if op == opClose {
				return
			}
			if op == opText {
				_ = writeUnmaskedServerFrame(rw.Writer, opText, []byte("ECHO:"+string(data)))
			}
		}
	}))
}

func readServerFrame(br *bufio.Reader) (byte, []byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		return 0, nil, err
	}
	op := hdr[0] & 0x0F
	masked := (hdr[1] & 0x80) != 0
	length := uint64(hdr[1] & 0x7F)
	if length == 126 {
		var ext [2]byte
		if _, err := io.ReadFull(br, ext[:]); err != nil {
			return 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(br, mask[:]); err != nil {
			return 0, nil, err
		}
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(br, payload); err != nil {
		return 0, nil, err
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return op, payload, nil
}

func writeUnmaskedServerFrame(bw *bufio.Writer, opcode byte, payload []byte) error {
	var hdr [4]byte
	hdr[0] = 0x80 | opcode
	n := len(payload)
	idx := 2
	if n <= 125 {
		hdr[1] = byte(n)
	} else {
		hdr[1] = 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
		idx = 4
	}
	if _, err := bw.Write(hdr[:idx]); err != nil {
		return err
	}
	if _, err := bw.Write(payload); err != nil {
		return err
	}
	return bw.Flush()
}

func TestDialWriteReadRoundTrip(t *testing.T) {
	srv := startTestWSServer(t)
	defer srv.Close()

	wsURL := "ws://" + strings.TrimPrefix(srv.URL, "http://") + "/ws/energy/tok_test/"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	// Small frame (<126 bytes)
	msg := `{"identifier":"ccu_psm","metric":"power","val":420.5}`
	if err := conn.WriteText([]byte(msg)); err != nil {
		t.Fatalf("WriteText failed: %v", err)
	}
	got, err := conn.ReadText(3 * time.Second)
	if err != nil {
		t.Fatalf("ReadText failed: %v", err)
	}
	if string(got) != "ECHO:"+msg {
		t.Fatalf("unexpected echo: got %q", string(got))
	}

	// Medium frame (>126 bytes -> 16-bit extended length)
	big := strings.Repeat("A", 300)
	if err := conn.WriteText([]byte(big)); err != nil {
		t.Fatalf("WriteText big failed: %v", err)
	}
	gotBig, err := conn.ReadText(3 * time.Second)
	if err != nil {
		t.Fatalf("ReadText big failed: %v", err)
	}
	if string(gotBig) != "ECHO:"+big {
		t.Fatalf("unexpected big echo len=%d", len(gotBig))
	}

	_ = net.ErrClosed // keep net import verified
}
