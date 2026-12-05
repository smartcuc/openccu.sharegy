package wsclient

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

	opContinuation = 0x0
	opText         = 0x1
	opBinary       = 0x2
	opClose        = 0x8
	opPing         = 0x9
	opPong         = 0xA
)

// Conn is a pure-stdlib RFC 6455 WebSocket client supporting WSS (TLS 1.2+/1.3) and WS.
type Conn struct {
	netConn net.Conn
	br      *bufio.Reader
	bw      *bufio.Writer
	writeMu sync.Mutex
	closed  bool
	closeMu sync.Mutex
}

// Dial connects to a ws:// or wss:// endpoint and completes the HTTP/1.1 WebSocket upgrade handshake.
func Dial(ctx context.Context, rawURL string, tlsCfg *tls.Config) (*Conn, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid websocket url: %w", err)
	}
	if u.Scheme != "wss" && u.Scheme != "ws" {
		return nil, fmt.Errorf("unsupported websocket scheme %q", u.Scheme)
	}

	host := u.Hostname()
	port := u.Port()
	if port == "" {
		if u.Scheme == "wss" {
			port = "443"
		} else {
			port = "80"
		}
	}
	addr := net.JoinHostPort(host, port)

	dialer := &net.Dialer{Timeout: 12 * time.Second, KeepAlive: 30 * time.Second}
	var conn net.Conn
	if u.Scheme == "wss" {
		cfg := &tls.Config{
			ServerName: host,
			MinVersion: tls.VersionTLS12,
		}
		if tlsCfg != nil {
			cfg = tlsCfg.Clone()
			if cfg.ServerName == "" {
				cfg.ServerName = host
			}
			if cfg.MinVersion == 0 {
				cfg.MinVersion = tls.VersionTLS12
			}
		}
		tlsDialer := &tls.Dialer{NetDialer: dialer, Config: cfg}
		conn, err = tlsDialer.DialContext(ctx, "tcp", addr)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
	}

	keyBytes := make([]byte, 16)
	if _, err := rand.Read(keyBytes); err != nil {
		_ = conn.Close()
		return nil, err
	}
	secKey := base64.StdEncoding.EncodeToString(keyBytes)

	reqURI := u.RequestURI()
	if reqURI == "" {
		reqURI = "/"
	}
	hostHeader := u.Host
	if hostHeader == "" {
		hostHeader = addr
	}

	br := bufio.NewReaderSize(conn, 16*1024)
	bw := bufio.NewWriterSize(conn, 16*1024)

	handshake := fmt.Sprintf(
		"GET %s HTTP/1.1\r\n"+
			"Host: %s\r\n"+
			"Upgrade: websocket\r\n"+
			"Connection: Upgrade\r\n"+
			"Sec-WebSocket-Key: %s\r\n"+
			"Sec-WebSocket-Version: 13\r\n"+
			"User-Agent: sharegy-openccu/1.0\r\n"+
			"\r\n",
		reqURI, hostHeader, secKey,
	)
	if _, err := bw.WriteString(handshake); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("write handshake: %w", err)
	}
	if err := bw.Flush(); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("flush handshake: %w", err)
	}

	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("read handshake response: %w", err)
	}
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusSwitchingProtocols {
		_ = conn.Close()
		return nil, fmt.Errorf("websocket upgrade rejected: HTTP %d %s", resp.StatusCode, resp.Status)
	}

	expectedAccept := computeAcceptKey(secKey)
	gotAccept := strings.TrimSpace(resp.Header.Get("Sec-WebSocket-Accept"))
	if gotAccept != expectedAccept {
		_ = conn.Close()
		return nil, fmt.Errorf("invalid Sec-WebSocket-Accept header")
	}

	// Clear handshake deadline for steady-state streaming.
	_ = conn.SetDeadline(time.Time{})

	return &Conn{
		netConn: conn,
		br:      br,
		bw:      bw,
	}, nil
}

func computeAcceptKey(secKey string) string {
	h := sha1.New()
	_, _ = h.Write([]byte(secKey + wsGUID))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// WriteText sends a masked UTF-8 text frame to the server (RFC 6455 §5.3).
func (c *Conn) WriteText(payload []byte) error {
	return c.writeFrame(opText, payload)
}

// WritePing sends a WebSocket control ping frame.
func (c *Conn) WritePing(payload []byte) error {
	if len(payload) > 125 {
		payload = payload[:125]
	}
	return c.writeFrame(opPing, payload)
}

func (c *Conn) writeFrame(opcode byte, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if c.IsClosed() {
		return errors.New("websocket connection closed")
	}
	_ = c.netConn.SetWriteDeadline(time.Now().Add(10 * time.Second))

	var header [14]byte
	header[0] = 0x80 | (opcode & 0x0F) // FIN = 1
	n := len(payload)
	idx := 2
	switch {
	case n <= 125:
		header[1] = 0x80 | byte(n) // MASK = 1
	case n <= 65535:
		header[1] = 0x80 | 126
		binary.BigEndian.PutUint16(header[2:4], uint16(n))
		idx = 4
	default:
		header[1] = 0x80 | 127
		binary.BigEndian.PutUint64(header[2:10], uint64(n))
		idx = 10
	}

	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	copy(header[idx:idx+4], mask[:])
	idx += 4

	if _, err := c.bw.Write(header[:idx]); err != nil {
		return err
	}
	if n > 0 {
		masked := make([]byte, n)
		for i := 0; i < n; i++ {
			masked[i] = payload[i] ^ mask[i%4]
		}
		if _, err := c.bw.Write(masked); err != nil {
			return err
		}
	}
	return c.bw.Flush()
}

// ReadText reads the next complete text/binary message, automatically answering WebSocket Ping control frames.
func (c *Conn) ReadText(timeout time.Duration) ([]byte, error) {
	if timeout > 0 {
		_ = c.netConn.SetReadDeadline(time.Now().Add(timeout))
	} else {
		_ = c.netConn.SetReadDeadline(time.Time{})
	}

	var assembled []byte
	for {
		fin, opcode, data, err := c.readSingleFrame()
		if err != nil {
			return nil, err
		}
		switch opcode {
		case opPing:
			_ = c.writeFrame(opPong, data)
			continue
		case opPong:
			continue
		case opClose:
			_ = c.writeFrame(opClose, nil)
			_ = c.Close()
			return nil, io.EOF
		case opText, opBinary:
			assembled = append(assembled[:0], data...)
			if fin {
				return assembled, nil
			}
		case opContinuation:
			assembled = append(assembled, data...)
			if fin {
				return assembled, nil
			}
		}
	}
}

func (c *Conn) readSingleFrame() (bool, byte, []byte, error) {
	var hdr [2]byte
	if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
		return false, 0, nil, err
	}
	fin := (hdr[0] & 0x80) != 0
	opcode := hdr[0] & 0x0F
	masked := (hdr[1] & 0x80) != 0
	length := uint64(hdr[1] & 0x7F)

	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(c.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}

	if length > 8*1024*1024 {
		return false, 0, nil, fmt.Errorf("websocket frame too large: %d bytes", length)
	}

	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(c.br, mask[:]); err != nil {
			return false, 0, nil, err
		}
	}

	payload := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(c.br, payload); err != nil {
			return false, 0, nil, err
		}
		if masked {
			for i := range payload {
				payload[i] ^= mask[i%4]
			}
		}
	}
	return fin, opcode, payload, nil
}

// Close sends a close frame (best effort) and closes the underlying TCP/TLS socket.
func (c *Conn) Close() error {
	c.closeMu.Lock()
	if c.closed {
		c.closeMu.Unlock()
		return nil
	}
	c.closed = true
	c.closeMu.Unlock()

	_ = c.netConn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	return c.netConn.Close()
}

// IsClosed reports whether Close has been called.
func (c *Conn) IsClosed() bool {
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	return c.closed
}
