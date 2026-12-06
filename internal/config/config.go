package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const Version = "1.0.8"

// DatapointMapping maps a single OpenCCU/Homematic datapoint or SysVar to a Sharegy telemetry metric.
type DatapointMapping struct {
	// Kind is "datapoint" (e.g. "HmIP-RF.0001D3C99C1234:6.POWER") or "sysvar" (e.g. "PV_Leistung_W").
	Kind string `json:"kind"`
	// Address is the Homematic datapoint name/address (Interface.Serial:Ch.DP) or SysVar name.
	Address string `json:"address"`
	// Identifier is the Sharegy device identifier (e.g. "grid", "pv", "hmip_waschmaschine").
	Identifier string `json:"identifier"`
	// Metric is the Sharegy metric key ("power", "energy", "voltage", "current", "temperature", "soc", "relay_state").
	Metric string `json:"metric"`
	// Unit is the display/canonical unit ("W", "kWh", "V", "A", "°C", "%", "").
	Unit string `json:"unit"`
	// Role is the Sharegy role ("grid", "producer", "battery", "consumer", "sensor").
	Role string `json:"role"`
	// Scale multiplies numeric values before sending (default 1.0; e.g. 0.001 to convert Wh -> kWh).
	Scale float64 `json:"scale,omitempty"`
	// Invert negates numeric values if needed (e.g. inverted CT clamp or battery sign).
	Invert bool `json:"invert,omitempty"`
	// SwitchAddress optionally links an actuator STATE datapoint (e.g. "HmIP-RF.0001D3C99C1234:3.STATE")
	// for bidirectional Sharegy control when Writable is true.
	SwitchAddress string `json:"switch_address,omitempty"`
	// Writable explicitly whitelists this mapping for incoming Sharegy WSS switch commands.
	Writable bool `json:"writable,omitempty"`
	// Enabled toggles this mapping without deleting it.
	Enabled bool `json:"enabled"`
}

// Config holds the full persistent configuration for the Sharegy OpenCCU client.
type Config struct {
	// Sharegy Cloud WSS settings
	SharegyWSURL string `json:"sharegy_ws_url"`
	HomeToken    string `json:"home_token"`

	// OpenCCU / RaspberryMatic local or LAN connection settings
	CCUHost       string `json:"ccu_host"`
	CCURegaPort   int    `json:"ccu_rega_port"`
	CCUUseTLS     bool   `json:"ccu_use_tls"`
	CCUInsecure   bool   `json:"ccu_insecure_tls"`
	CCUUsername   string `json:"ccu_username,omitempty"`
	CCUPassword   string `json:"ccu_password,omitempty"`

	// Sync & resilience settings
	PollIntervalSec      int    `json:"poll_interval_sec"`
	BidirectionalEnabled bool   `json:"bidirectional_enabled"`
	BufferFile           string `json:"buffer_file"`
	BufferMaxRecords     int    `json:"buffer_max_records"`

	// Embedded WebUI settings
	WebUIEnabled bool   `json:"webui_enabled"`
	WebUIListen  string `json:"webui_listen"`

	// Configured OpenCCU datapoints & system variables
	Mappings []DatapointMapping `json:"mappings"`
}

var tokenRegex = regexp.MustCompile(`/ws/energy/([a-zA-Z0-9_-]+)`)

// DefaultConfig returns safe defaults for running natively on OpenCCU.
func DefaultConfig() *Config {
	return &Config{
		SharegyWSURL:         "wss://sharegy.de/ws/energy/",
		HomeToken:            "",
		CCUHost:              "127.0.0.1",
		CCURegaPort:          8181,
		CCUUseTLS:            false,
		CCUInsecure:          true,
		PollIntervalSec:      5,
		BidirectionalEnabled: false,
		BufferFile:           "/usr/local/addons/sharegy/data/offline_buffer.ndjson",
		BufferMaxRecords:     20000,
		WebUIEnabled:         true,
		WebUIListen:          "127.0.0.1:8789",
		Mappings:             []DatapointMapping{},
	}
}

// Load reads config JSON from path (creating defaults if missing) and applies ENV overrides.
func Load(path string) (*Config, error) {
	cfg := DefaultConfig()
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("read config %s: %w", path, err)
			}
		} else if len(strings.TrimSpace(string(raw))) > 0 {
			if err := json.Unmarshal(raw, cfg); err != nil {
				return nil, fmt.Errorf("parse config %s: %w", path, err)
			}
		}
	}
	cfg.ApplyEnvOverrides()
	cfg.Normalize()
	return cfg, nil
}

// Save writes the configuration atomically to disk.
func (c *Config) Save(path string) error {
	c.Normalize()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("mkdir config dir: %w", err)
	}
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0o600); err != nil {
		return fmt.Errorf("write temp config: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename temp config: %w", err)
	}
	return nil
}

// ApplyEnvOverrides lets Docker / systemd users configure the client purely via ENV vars.
func (c *Config) ApplyEnvOverrides() {
	if v := strings.TrimSpace(os.Getenv("SHAREGY_HOME_TOKEN")); v != "" {
		c.HomeToken = v
	}
	if v := strings.TrimSpace(os.Getenv("SHAREGY_WS_URL")); v != "" {
		c.SharegyWSURL = v
	}
	if v := strings.TrimSpace(os.Getenv("OPENCCU_HOST")); v != "" {
		c.CCUHost = v
	}
	if v := strings.TrimSpace(os.Getenv("OPENCCU_USERNAME")); v != "" {
		c.CCUUsername = v
	}
	if v := strings.TrimSpace(os.Getenv("OPENCCU_PASSWORD")); v != "" {
		c.CCUPassword = v
	}
	if v := strings.TrimSpace(os.Getenv("SHAREGY_BUFFER_FILE")); v != "" {
		c.BufferFile = v
	}
	if v := strings.TrimSpace(os.Getenv("SHAREGY_WEBUI_LISTEN")); v != "" {
		c.WebUIListen = v
	}
	if v := strings.ToLower(strings.TrimSpace(os.Getenv("SHAREGY_BIDIRECTIONAL"))); v == "true" || v == "1" {
		c.BidirectionalEnabled = true
	} else if v == "false" || v == "0" {
		c.BidirectionalEnabled = false
	}
}

// Normalize sanitizes URL, extracts embedded token if pasted as full WSS URL, and clamps intervals.
func (c *Config) Normalize() {
	c.SharegyWSURL = strings.TrimSpace(c.SharegyWSURL)
	c.HomeToken = strings.TrimSpace(c.HomeToken)

	// Allow users to paste the full WSS URL directly into either field.
	if c.HomeToken == "" && c.SharegyWSURL != "" {
		if m := tokenRegex.FindStringSubmatch(c.SharegyWSURL); len(m) == 2 {
			c.HomeToken = m[1]
		}
	}
	if strings.HasPrefix(c.HomeToken, "wss://") || strings.HasPrefix(c.HomeToken, "ws://") {
		if m := tokenRegex.FindStringSubmatch(c.HomeToken); len(m) == 2 {
			c.SharegyWSURL = c.HomeToken
			c.HomeToken = m[1]
		}
	}

	if c.SharegyWSURL == "" {
		c.SharegyWSURL = "wss://sharegy.de/ws/energy/"
	}
	if c.CCUHost == "" {
		c.CCUHost = "127.0.0.1"
	}
	if c.CCURegaPort <= 0 {
		if c.CCUUseTLS {
			c.CCURegaPort = 48181
		} else {
			c.CCURegaPort = 8181
		}
	}
	if c.PollIntervalSec < 2 {
		c.PollIntervalSec = 2
	}
	if c.PollIntervalSec > 300 {
		c.PollIntervalSec = 300
	}
	if c.BufferMaxRecords <= 0 {
		c.BufferMaxRecords = 20000
	}
	if c.WebUIListen == "" {
		c.WebUIListen = "0.0.0.0:8789"
	}

	for i := range c.Mappings {
		m := &c.Mappings[i]
		m.Kind = strings.ToLower(strings.TrimSpace(m.Kind))
		if m.Kind != "sysvar" {
			m.Kind = "datapoint"
		}
		m.Address = strings.TrimSpace(m.Address)
		m.Identifier = strings.TrimSpace(m.Identifier)
		m.Metric = strings.ToLower(strings.TrimSpace(m.Metric))
		if m.Metric == "" {
			m.Metric = "power"
		}
		m.Role = strings.ToLower(strings.TrimSpace(m.Role))
		if m.Role == "" {
			m.Role = "consumer"
		}
		if m.Scale == 0 {
			m.Scale = 1.0
		}
		m.SwitchAddress = strings.TrimSpace(m.SwitchAddress)
	}
}

// EffectiveWSURL builds the final Sharegy WSS URL including token and client metadata query parameters.
func (c *Config) EffectiveWSURL() (string, error) {
	c.Normalize()
	if c.HomeToken == "" {
		return "", errors.New("home_token is not configured")
	}

	base := c.SharegyWSURL
	if !strings.HasPrefix(base, "wss://") && !strings.HasPrefix(base, "ws://") {
		base = "wss://" + base
	}

	// Strip existing query if any so we append cleanly.
	var queryPart string
	if idx := strings.Index(base, "?"); idx >= 0 {
		queryPart = base[idx+1:]
		base = base[:idx]
	}

	if !strings.HasSuffix(base, "/") {
		base += "/"
	}
	if !tokenRegex.MatchString(base) {
		base += c.HomeToken + "/"
	}

	meta := fmt.Sprintf("client=openccu&source=openccu&version=%s", Version)
	if queryPart != "" {
		return base + "?" + queryPart + "&" + meta, nil
	}
	return base + "?" + meta, nil
}

// RegaEndpointURL returns the OpenCCU ReGaHSS script endpoint URL.
func (c *Config) RegaEndpointURL() string {
	scheme := "http"
	if c.CCUUseTLS {
		scheme = "https"
	}
	return fmt.Sprintf("%s://%s:%d/tclrega.exe", scheme, c.CCUHost, c.CCURegaPort)
}
