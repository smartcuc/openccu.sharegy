package bridge

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/smartcuc/openccu.sharegy/internal/config"
)

func wsAccept(key string) string {
	h := sha1.New()
	_, _ = h.Write([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func readMaskedFrame(br *bufio.Reader) (byte, []byte, error) {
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

func writePlainFrame(bw *bufio.Writer, payload []byte) error {
	var hdr [4]byte
	hdr[0] = 0x81
	n := len(payload)
	idx := 2
	if n <= 125 {
		hdr[1] = byte(n)
	} else {
		hdr[1] = 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
		idx = 4
	}
	_, _ = bw.Write(hdr[:idx])
	_, _ = bw.Write(payload)
	return bw.Flush()
}

func TestBridgeTelemetryAndBidirectionalSwitch(t *testing.T) {
	var mu sync.Mutex
	var switchedToTrue bool
	var receivedPackets []map[string]any

	// Mock OpenCCU ReGaHSS
	regaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s := string(body)
		if strings.Contains(s, ".State(true)") {
			mu.Lock()
			switchedToTrue = true
			mu.Unlock()
			_, _ = w.Write([]byte("OK\n<xml></xml>"))
			return
		}
		_, _ = w.Write([]byte("V|0|650.25\nS|0|false\n<xml></xml>"))
	}))
	defer regaSrv.Close()

	// Mock Sharegy WSS Endpoint
	wsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "/ws/energy/tok_openccu_123/") || r.URL.Query().Get("client") != "openccu" {
			http.Error(w, "bad url", http.StatusForbidden)
			return
		}
		hj := w.(http.Hijacker)
		conn, rw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()

		_, _ = rw.WriteString(
			"HTTP/1.1 101 Switching Protocols\r\n" +
				"Upgrade: websocket\r\n" +
				"Connection: Upgrade\r\n" +
				"Sec-WebSocket-Accept: " + wsAccept(r.Header.Get("Sec-WebSocket-Key")) + "\r\n\r\n",
		)
		_ = rw.Flush()

		sentCmd := false
		for {
			op, data, err := readMaskedFrame(rw.Reader)
			if err != nil || op == 0x8 {
				return
			}
			var m map[string]any
			if err := json.Unmarshal(data, &m); err == nil {
				mu.Lock()
				receivedPackets = append(receivedPackets, m)
				mu.Unlock()
				if !sentCmd && m["identifier"] == "ccu_bwwp" {
					sentCmd = true
					cmd := `{"id":42,"method":"Switch.Set","identifier":"ccu_bwwp","params":{"on":true}}`
					_ = writePlainFrame(rw.Writer, []byte(cmd))
				}
			}
		}
	}))
	defer wsSrv.Close()

	ru, _ := url.Parse(regaSrv.URL)
	rPort, _ := strconv.Atoi(ru.Port())

	cfg := config.DefaultConfig()
	cfg.SharegyWSURL = "ws://" + strings.TrimPrefix(wsSrv.URL, "http://") + "/ws/energy/"
	cfg.HomeToken = "tok_openccu_123"
	cfg.CCUHost = ru.Hostname()
	cfg.CCURegaPort = rPort
	cfg.PollIntervalSec = 2
	cfg.BidirectionalEnabled = true
	cfg.BufferFile = filepath.Join(t.TempDir(), "buf.ndjson")
	cfg.Mappings = []config.DatapointMapping{
		{
			Kind:          "datapoint",
			Address:       "HmIP-RF.0001D3C99C9999:6.POWER",
			Identifier:    "ccu_bwwp",
			Metric:        "power",
			Unit:          "W",
			Role:          "consumer",
			Scale:         1.0,
			SwitchAddress: "HmIP-RF.0001D3C99C9999:3.STATE",
			Writable:      true,
			Enabled:       true,
		},
	}

	br, err := New(cfg, "")
	if err != nil {
		t.Fatalf("bridge.New failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go br.Run(ctx)

	deadline := time.Now().Add(2500 * time.Millisecond)
	for time.Now().Before(deadline) {
		mu.Lock()
		ok := switchedToTrue && len(receivedPackets) >= 3
		mu.Unlock()
		if ok {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	mu.Lock()
	defer mu.Unlock()
	if !switchedToTrue {
		t.Fatalf("expected OpenCCU actor to be switched ON via incoming Sharegy WSS command")
	}

	var sawTelemetry, sawFeedback, sawAck bool
	for _, p := range receivedPackets {
		if p["source"] == "openccu" && p["metric"] == "power" && p["val"] == 650.25 {
			sawTelemetry = true
		}
		if p["source"] == "openccu" && p["metric"] == "relay_state" && p["relay_state"] == true {
			sawFeedback = true
		}
		if res, ok := p["result"].(map[string]any); ok && res["status"] == "ok" {
			sawAck = true
		}
	}
	if !sawTelemetry || !sawFeedback || !sawAck {
		t.Fatalf("missing expected frames: telemetry=%v feedback=%v ack=%v (all=%+v)", sawTelemetry, sawFeedback, sawAck, receivedPackets)
	}
}

func TestDailyAndHourlyFrameCounterRollover(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.BufferFile = filepath.Join(t.TempDir(), "buf.ndjson")
	br, err := New(cfg, "")
	if err != nil {
		t.Fatalf("bridge.New failed: %v", err)
	}

	t1 := time.Date(2026, 12, 6, 23, 59, 0, 0, time.Local)
	t2 := time.Date(2026, 12, 6, 23, 59, 30, 0, time.Local)
	tNextDay := time.Date(2026, 12, 7, 0, 0, 5, 0, time.Local)
	tNextHour := time.Date(2026, 12, 7, 1, 0, 5, 0, time.Local)

	br.mu.Lock()
	br.recordFrameSentLocked(t1)
	br.recordFrameSentLocked(t2)
	if br.framesSentToday != 2 || br.framesSentHour != 2 {
		t.Fatalf("expected 2/2 before rollover, got today=%d hour=%d", br.framesSentToday, br.framesSentHour)
	}
	br.recordFrameSentLocked(tNextDay)
	if br.framesSentToday != 1 || br.framesSentHour != 1 {
		t.Fatalf("expected 1/1 after midnight rollover, got today=%d hour=%d", br.framesSentToday, br.framesSentHour)
	}
	br.recordFrameSentLocked(tNextHour)
	if br.framesSentToday != 2 || br.framesSentHour != 1 {
		t.Fatalf("expected today=2 hour=1 after hour rollover, got today=%d hour=%d", br.framesSentToday, br.framesSentHour)
	}
	br.mu.Unlock()
}
