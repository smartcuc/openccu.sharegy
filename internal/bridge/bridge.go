package bridge

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand"
	"strings"
	"sync"
	"time"

	"github.com/smartcuc/openccu.sharegy/internal/buffer"
	"github.com/smartcuc/openccu.sharegy/internal/config"
	"github.com/smartcuc/openccu.sharegy/internal/rega"
	"github.com/smartcuc/openccu.sharegy/internal/wsclient"
)

// TelemetryPacket matches Sharegy's canonical WebSocket ingestion contract (`devices/consumers.py` + `generic.py`).
type TelemetryPacket struct {
	Identifier string  `json:"identifier"`
	Device     string  `json:"device"`
	Metric     string  `json:"metric"`
	Unit       string  `json:"unit,omitempty"`
	Role       string  `json:"role"`
	Val        any     `json:"val"`
	Value      any     `json:"value"`
	RelayState *bool   `json:"relay_state,omitempty"`
	Timestamp  int64   `json:"ts"`
	Source     string  `json:"source"`
	Client     string  `json:"client"`
	Version    string  `json:"version"`
}

// LiveReading caches the most recent transmitted value per mapping for the WebUI.
type LiveReading struct {
	Identifier string `json:"identifier"`
	Address    string `json:"address"`
	Metric     string `json:"metric"`
	Unit       string `json:"unit"`
	Role       string `json:"role"`
	Value      any    `json:"value"`
	RelayState *bool  `json:"relay_state,omitempty"`
	UpdatedAt  string `json:"updated_at"`
}

// StatusSnapshot is exposed to the embedded WebUI and health API.
type StatusSnapshot struct {
	Version              string        `json:"version"`
	Connected            bool          `json:"connected"`
	CCUReachable         bool          `json:"ccu_reachable"`
	BidirectionalEnabled bool          `json:"bidirectional_enabled"`
	ReconnectAttempts    int           `json:"reconnect_attempts"`
	BufferedFrames       int           `json:"buffered_frames"`
	FramesSent           int64         `json:"frames_sent"`
	FramesSentToday      int64         `json:"frames_sent_today"`
	FramesSentHour       int64         `json:"frames_sent_hour"`
	CommandsExecuted     int64         `json:"commands_executed"`
	LastSyncAt           string        `json:"last_sync_at"`
	LastError            string        `json:"last_error"`
	LiveReadings         []LiveReading `json:"live_readings"`
}

// Bridge manages OpenCCU polling, persistent Sharegy WSS streaming, offline buffering & bidirectional switching.
type Bridge struct {
	mu           sync.RWMutex
	cfg          *config.Config
	cfgPath      string
	regaClient   *rega.Client
	ringBuf      *buffer.RingBuffer
	reloadCh     chan struct{}

	connected        bool
	ccuReachable     bool
	reconnects       int
	framesDayKey     string
	framesSentToday  int64
	framesHourKey    string
	framesSentHour   int64
	commandsExecuted int64
	lastSyncAt       time.Time
	lastError        string
	lastHeartbeat    time.Time
	liveReadings     map[string]LiveReading
	logs             []string
}

// New creates a Bridge instance backed by the provided config & offline ring buffer.
func New(cfg *config.Config, cfgPath string) (*Bridge, error) {
	rb, err := buffer.New(cfg.BufferFile, cfg.BufferMaxRecords)
	if err != nil {
		log.Printf("[Sharegy-OpenCCU] Offline buffer warning: %v", err)
	}
	return &Bridge{
		cfg:          cfg,
		cfgPath:      cfgPath,
		regaClient:   rega.New(cfg),
		ringBuf:      rb,
		reloadCh:     make(chan struct{}, 1),
		liveReadings: make(map[string]LiveReading),
		logs:         make([]string, 0, 100),
	}, nil
}

func (b *Bridge) addLog(format string, args ...any) {
	msg := fmt.Sprintf("[%s] %s", time.Now().Format("15:04:05"), fmt.Sprintf(format, args...))
	log.Println("[Sharegy-OpenCCU]", msg)
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.logs) >= 120 {
		b.logs = append(b.logs[:0], b.logs[20:]...)
	}
	b.logs = append(b.logs, msg)
}

func (b *Bridge) setLastError(errMsg string) {
	b.mu.Lock()
	b.lastError = errMsg
	b.mu.Unlock()
}

// Config returns a copy of the active configuration.
func (b *Bridge) Config() config.Config {
	b.mu.RLock()
	defer b.mu.RUnlock()
	cp := *b.cfg
	cp.Mappings = append([]config.DatapointMapping(nil), b.cfg.Mappings...)
	return cp
}

// UpdateConfig persists new config and triggers an immediate reconnect/reload.
func (b *Bridge) UpdateConfig(next *config.Config) error {
	next.Normalize()
	if b.cfgPath != "" {
		if err := next.Save(b.cfgPath); err != nil {
			return err
		}
	}
	b.mu.Lock()
	b.cfg = next
	b.regaClient = rega.New(next)
	b.mu.Unlock()

	b.addLog("Configuration updated (%d mappings, poll=%ds, bidirectional=%v)", len(next.Mappings), next.PollIntervalSec, next.BidirectionalEnabled)
	select {
	case b.reloadCh <- struct{}{}:
	default:
	}
	return nil
}

// DiscoverOpenCCU queries OpenCCU for available HmIP/HM energy/temp/valve/switch channels and SysVars.
func (b *Bridge) DiscoverOpenCCU(ctx context.Context) ([]rega.DiscoveredItem, error) {
	b.mu.RLock()
	rc := b.regaClient
	b.mu.RUnlock()
	items, err := rc.Discover(ctx)
	if err != nil {
		b.addLog("OpenCCU discovery failed: %v", err)
		return nil, err
	}
	b.addLog("OpenCCU discovery found %d datapoints/sysvars", len(items))
	return items, nil
}

// TestCCU checks OpenCCU ReGaHSS reachability.
func (b *Bridge) TestCCU(ctx context.Context) error {
	b.mu.RLock()
	rc := b.regaClient
	b.mu.RUnlock()
	err := rc.Ping(ctx)
	b.mu.Lock()
	b.ccuReachable = (err == nil)
	b.mu.Unlock()
	return err
}

// recordFrameSentLocked updates daily and hourly packet counters, resetting automatically on calendar rollover.
func (b *Bridge) recordFrameSentLocked(now time.Time) {
	dayKey := now.Format("2006-01-02")
	if b.framesDayKey != dayKey {
		b.framesDayKey = dayKey
		b.framesSentToday = 0
	}
	hourKey := now.Format("2006-01-02 15")
	if b.framesHourKey != hourKey {
		b.framesHourKey = hourKey
		b.framesSentHour = 0
	}
	b.framesSentToday++
	b.framesSentHour++
}

// Snapshot returns thread-safe live status for the WebUI.
func (b *Bridge) Snapshot() StatusSnapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()

	now := time.Now()
	framesToday := b.framesSentToday
	if b.framesDayKey != now.Format("2006-01-02") {
		framesToday = 0
	}
	framesHour := b.framesSentHour
	if b.framesHourKey != now.Format("2006-01-02 15") {
		framesHour = 0
	}

	readings := make([]LiveReading, 0, len(b.liveReadings))
	for _, lr := range b.liveReadings {
		readings = append(readings, lr)
	}
	lastSync := ""
	if !b.lastSyncAt.IsZero() {
		lastSync = b.lastSyncAt.Format(time.RFC3339)
	}
	return StatusSnapshot{
		Version:              config.Version,
		Connected:            b.connected,
		CCUReachable:         b.ccuReachable,
		BidirectionalEnabled: b.cfg.BidirectionalEnabled,
		ReconnectAttempts:    b.reconnects,
		BufferedFrames:       b.ringBuf.Len(),
		FramesSent:           framesToday,
		FramesSentToday:      framesToday,
		FramesSentHour:       framesHour,
		CommandsExecuted:     b.commandsExecuted,
		LastSyncAt:           lastSync,
		LastError:            b.lastError,
		LiveReadings:         readings,
	}
}

// Logs returns the latest daemon log lines.
func (b *Bridge) Logs() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]string, len(b.logs))
	copy(out, b.logs)
	return out
}

// Run starts the persistent WSS + polling loop until ctx is canceled.
func (b *Bridge) Run(ctx context.Context) {
	b.addLog("Sharegy OpenCCU WSS Client v%s started", config.Version)

	for {
		if ctx.Err() != nil {
			return
		}

		cfg := b.Config()
		wsURL, err := cfg.EffectiveWSURL()
		if err != nil {
			b.setLastError("Home-Token fehlt – bitte in der WebUI konfigurieren.")
			b.mu.Lock()
			b.connected = false
			b.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-b.reloadCh:
			case <-time.After(5 * time.Second):
			}
			continue
		}

		sessionErr := b.runSession(ctx, wsURL)
		b.mu.Lock()
		b.connected = false
		b.mu.Unlock()

		if ctx.Err() != nil {
			return
		}
		if sessionErr != nil && sessionErr.Error() == "config_reloaded" {
			continue
		}

		b.mu.Lock()
		b.reconnects++
		attempt := b.reconnects
		if sessionErr != nil {
			b.lastError = sessionErr.Error()
		}
		b.mu.Unlock()

		// Exponential backoff: 2s -> max 30s + jitter
		delaySec := math.Min(30.0, 2.0*math.Pow(1.5, float64(minInt(attempt-1, 8)))) + rand.Float64()*0.7
		b.addLog("WSS disconnected (%v). Reconnecting in %.1fs (attempt #%d)...", sessionErr, delaySec, attempt)

		// Continue buffering OpenCCU readings while offline
		waitTimer := time.NewTimer(time.Duration(delaySec * float64(time.Second)))
		select {
		case <-ctx.Done():
			waitTimer.Stop()
			return
		case <-b.reloadCh:
			waitTimer.Stop()
		case <-waitTimer.C:
			b.pollAndBufferOffline(ctx)
		}
	}
}

func (b *Bridge) runSession(parentCtx context.Context, wsURL string) error {
	dialCtx, cancelDial := context.WithTimeout(parentCtx, 15*time.Second)
	conn, err := wsclient.Dial(dialCtx, wsURL, nil)
	cancelDial()
	if err != nil {
		return err
	}
	defer conn.Close()

	b.mu.Lock()
	b.connected = true
	b.reconnects = 0
	b.lastError = ""
	b.lastHeartbeat = time.Now()
	b.mu.Unlock()

	b.addLog("Connected to Sharegy WSS successfully!")

	sessionCtx, cancelSession := context.WithCancel(parentCtx)
	defer cancelSession()

	// 1. Flush offline ring buffer first
	if err := b.flushBuffer(conn); err != nil {
		return fmt.Errorf("flush offline buffer: %w", err)
	}

	errCh := make(chan error, 3)

	// 2. Incoming WSS reader (pong + bidirectional Sharegy commands)
	go func() {
		for {
			msg, err := conn.ReadText(50 * time.Second)
			if err != nil {
				errCh <- fmt.Errorf("ws read: %w", err)
				return
			}
			b.mu.Lock()
			b.lastHeartbeat = time.Now()
			b.mu.Unlock()
			b.handleIncomingFrame(sessionCtx, conn, msg)
		}
	}()

	// 3. Application-level heartbeat + watchdog (15s ping / 45s timeout)
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-sessionCtx.Done():
				return
			case <-ticker.C:
				if err := conn.WriteText([]byte(`{"method":"ping"}`)); err != nil {
					errCh <- fmt.Errorf("ping write: %w", err)
					return
				}
				b.mu.RLock()
				age := time.Since(b.lastHeartbeat)
				b.mu.RUnlock()
				if age > 45*time.Second {
					errCh <- fmt.Errorf("heartbeat watchdog timeout (>45s)")
					return
				}
			}
		}
	}()

	// 4. OpenCCU polling & streaming loop
	pollInterval := time.Duration(b.Config().PollIntervalSec) * time.Second
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	// Immediate first sync on connect
	if err := b.pollAndSend(sessionCtx, conn); err != nil {
		return err
	}

	for {
		select {
		case <-parentCtx.Done():
			return parentCtx.Err()
		case <-b.reloadCh:
			return fmt.Errorf("config_reloaded")
		case err := <-errCh:
			return err
		case <-ticker.C:
			if err := b.pollAndSend(sessionCtx, conn); err != nil {
				return err
			}
		}
	}
}

func (b *Bridge) collectPackets(ctx context.Context) ([]TelemetryPacket, error) {
	cfg := b.Config()
	b.mu.RLock()
	rc := b.regaClient
	b.mu.RUnlock()

	vals, swVals, err := rc.ReadBatch(ctx, cfg.Mappings)
	if err != nil {
		b.mu.Lock()
		b.ccuReachable = false
		b.mu.Unlock()
		return nil, err
	}

	b.mu.Lock()
	b.ccuReachable = true
	b.mu.Unlock()

	nowSec := time.Now().Unix()
	nowISO := time.Now().Format(time.RFC3339)
	packets := make([]TelemetryPacket, 0, len(cfg.Mappings))

	for i, m := range cfg.Mappings {
		if !m.Enabled || m.Address == "" || m.Identifier == "" {
			continue
		}
		res, ok := vals[i]
		if !ok || !res.Found {
			continue
		}

		var finalVal any
		var relayPtr *bool

		if m.Metric == "relay_state" {
			if !res.IsBool {
				continue
			}
			valBool := res.Bool
			finalVal = valBool
			relayPtr = &valBool
		} else {
			if !res.IsFloat {
				continue
			}
			v := res.Float * m.Scale
			if m.Invert {
				v = -v
			}
			// Round cleanly to 3 decimals
			v = math.Round(v*1000.0) / 1000.0
			finalVal = v
		}

		if swRes, hasSw := swVals[i]; hasSw && swRes.Found && swRes.IsBool {
			swVal := swRes.Bool
			relayPtr = &swVal
		}

		pkt := TelemetryPacket{
			Identifier: m.Identifier,
			Device:     m.Identifier,
			Metric:     m.Metric,
			Unit:       m.Unit,
			Role:       m.Role,
			Val:        finalVal,
			Value:      finalVal,
			RelayState: relayPtr,
			Timestamp:  nowSec,
			Source:     "openccu",
			Client:     "openccu",
			Version:    config.Version,
		}
		packets = append(packets, pkt)

		b.mu.Lock()
		b.liveReadings[m.Identifier+":"+m.Metric] = LiveReading{
			Identifier: m.Identifier,
			Address:    m.Address,
			Metric:     m.Metric,
			Unit:       m.Unit,
			Role:       m.Role,
			Value:      finalVal,
			RelayState: relayPtr,
			UpdatedAt:  nowISO,
		}
		b.mu.Unlock()
	}

	return packets, nil
}

func (b *Bridge) pollAndSend(ctx context.Context, conn *wsclient.Conn) error {
	packets, err := b.collectPackets(ctx)
	if err != nil {
		b.setLastError(fmt.Sprintf("OpenCCU Read Fehler: %v", err))
		return nil // keep WSS alive even if CCU is momentarily busy
	}

	for _, pkt := range packets {
		raw, err := json.Marshal(pkt)
		if err != nil {
			continue
		}
		if err := conn.WriteText(raw); err != nil {
			_ = b.ringBuf.Push(pkt)
			return fmt.Errorf("ws send: %w", err)
		}
		now := time.Now()
		b.mu.Lock()
		b.recordFrameSentLocked(now)
		b.lastSyncAt = now
		b.mu.Unlock()
	}

	if b.ringBuf.Len() > 0 {
		if err := b.flushBuffer(conn); err != nil {
			return err
		}
	}
	return nil
}

func (b *Bridge) pollAndBufferOffline(ctx context.Context) {
	pollCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	packets, err := b.collectPackets(pollCtx)
	if err != nil {
		return
	}
	for _, pkt := range packets {
		_ = b.ringBuf.Push(pkt)
	}
}

func (b *Bridge) flushBuffer(conn *wsclient.Conn) error {
	for {
		batch := b.ringBuf.PeekBatch(50)
		if len(batch) == 0 {
			return nil
		}
		sent := 0
		for _, raw := range batch {
			if err := conn.WriteText(raw); err != nil {
				if sent > 0 {
					_ = b.ringBuf.Ack(sent)
				}
				return err
			}
			sent++
			b.mu.Lock()
			b.recordFrameSentLocked(time.Now())
			b.mu.Unlock()
		}
		if err := b.ringBuf.Ack(sent); err != nil {
			return err
		}
		if sent < 50 {
			return nil
		}
	}
}

func (b *Bridge) handleIncomingFrame(ctx context.Context, conn *wsclient.Conn, raw []byte) {
	var msg map[string]any
	if err := json.Unmarshal(raw, &msg); err != nil {
		return
	}

	// Ignore pong / simple ACKs
	if t, _ := msg["type"].(string); t == "pong" || t == "schedule_sync" {
		return
	}
	if _, hasResult := msg["result"]; hasResult && msg["method"] == nil {
		return
	}

	cfg := b.Config()
	if !cfg.BidirectionalEnabled {
		b.addLog("Incoming command ignored (bidirectional control is disabled)")
		return
	}

	method, _ := msg["method"].(string)
	action, _ := msg["action"].(string)
	params, _ := msg["params"].(map[string]any)

	// Extract target identifier and desired boolean state
	identifier := firstString(msg["identifier"], msg["device"], msg["device_id"])
	if identifier == "" && params != nil {
		identifier = firstString(params["identifier"], params["device"], params["device_id"])
	}

	var targetOn *bool
	isToggle := strings.EqualFold(method, "Switch.Toggle")

	if !isToggle {
		for _, cand := range []any{
			msg["val"], msg["value"], msg["relay_state"], msg["state"],
			mapGet(params, "on"), mapGet(params, "state"), mapGet(params, "val"),
		} {
			if parsed, ok := parseBoolValue(cand); ok {
				targetOn = &parsed
				break
			}
		}
	}

	if targetOn == nil && !isToggle {
		return
	}

	// Find explicitly whitelisted writable mapping
	var target *config.DatapointMapping
	for i := range cfg.Mappings {
		m := &cfg.Mappings[i]
		if !m.Enabled || !m.Writable {
			continue
		}
		if identifier != "" && strings.EqualFold(m.Identifier, identifier) {
			target = m
			break
		}
	}

	// If Sharegy sent a channel-based Switch.Set / relay.set without identifier, allow fallback only if exactly 1 writable actor exists
	if target == nil && identifier == "" && (strings.HasPrefix(method, "Switch.") || method == "relay.set") {
		var writables []*config.DatapointMapping
		for i := range cfg.Mappings {
			if cfg.Mappings[i].Enabled && cfg.Mappings[i].Writable {
				writables = append(writables, &cfg.Mappings[i])
			}
		}
		if len(writables) == 1 {
			target = writables[0]
		}
	}

	if target == nil {
		b.addLog("Rejected command (%s/%s) for %q: not in writable allow-list", method, action, identifier)
		return
	}

	writeAddr := target.SwitchAddress
	writeKind := "datapoint"
	if writeAddr == "" {
		writeAddr = target.Address
		writeKind = target.Kind
	}

	b.mu.RLock()
	rc := b.regaClient
	b.mu.RUnlock()

	desired := false
	if isToggle {
		// Read current state first to invert
		vals, swVals, err := rc.ReadBatch(ctx, []config.DatapointMapping{*target})
		if err == nil {
			if sw, ok := swVals[0]; ok && sw.Found && sw.IsBool {
				desired = !sw.Bool
			} else if v, ok := vals[0]; ok && v.Found && v.IsBool {
				desired = !v.Bool
			}
		}
	} else {
		desired = *targetOn
	}

	if err := rc.SetState(ctx, writeKind, writeAddr, desired); err != nil {
		b.addLog("Failed to switch OpenCCU actor %s (%s): %v", target.Identifier, writeAddr, err)
		return
	}

	b.mu.Lock()
	b.commandsExecuted++
	b.mu.Unlock()
	b.addLog("Executed Sharegy command: %s (%s) -> %v", target.Identifier, writeAddr, desired)

	// Send immediate closed-loop relay_state feedback frame
	stateCopy := desired
	fb := TelemetryPacket{
		Identifier: target.Identifier,
		Device:     target.Identifier,
		Metric:     "relay_state",
		Role:       target.Role,
		Val:        desired,
		Value:      desired,
		RelayState: &stateCopy,
		Timestamp:  time.Now().Unix(),
		Source:     "openccu",
		Client:     "openccu",
		Version:    config.Version,
	}
	if rawFb, err := json.Marshal(fb); err == nil {
		_ = conn.WriteText(rawFb)
	}

	// Send JSON-RPC 2.0 ACK if request carried an id
	if reqID, hasID := msg["id"]; hasID {
		ack := map[string]any{
			"jsonrpc": "2.0",
			"id":      reqID,
			"result": map[string]any{
				"status":     "ok",
				"identifier": target.Identifier,
				"state":      desired,
			},
		}
		if rawAck, err := json.Marshal(ack); err == nil {
			_ = conn.WriteText(rawAck)
		}
	}
}

func firstString(vals ...any) string {
	for _, v := range vals {
		if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	return ""
}

func mapGet(m map[string]any, key string) any {
	if m == nil {
		return nil
	}
	return m[key]
}

func parseBoolValue(v any) (bool, bool) {
	switch t := v.(type) {
	case bool:
		return t, true
	case float64:
		if t == 1 {
			return true, true
		}
		if t == 0 {
			return false, true
		}
	case string:
		switch strings.ToLower(strings.TrimSpace(t)) {
		case "true", "1", "on":
			return true, true
		case "false", "0", "off":
			return false, true
		}
	}
	return false, false
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
