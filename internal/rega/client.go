package rega

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/smartcuc/openccu.sharegy/internal/config"
)

// Client talks to OpenCCU / RaspberryMatic ReGaHSS (port 8181 / 48181) using lightweight batch scripts.
type Client struct {
	endpoint string
	username string
	password string
	http     *http.Client
}

// DiscoveredItem represents a Homematic/HmIP datapoint or SysVar found on OpenCCU.
type DiscoveredItem struct {
	Kind            string  `json:"kind"` // "datapoint" or "sysvar"
	Address         string  `json:"address"`
	DeviceName      string  `json:"device_name"`
	ChannelName     string  `json:"channel_name"`
	DatapointType   string  `json:"datapoint_type"`
	CurrentValue    string  `json:"current_value"`
	SuggestedIdent  string  `json:"suggested_identifier"`
	SuggestedRole   string  `json:"suggested_role"`
	SuggestedMetric string  `json:"suggested_metric"`
	SuggestedUnit   string  `json:"suggested_unit"`
	SuggestedScale  float64 `json:"suggested_scale"`
	SwitchAddress   string  `json:"switch_address,omitempty"`
}

// ReadResult holds one raw value returned by a batch ReGa read.
type ReadResult struct {
	Found   bool
	Raw     string
	Float   float64
	IsFloat bool
	Bool    bool
	IsBool  bool
}

var (
	safeAddressRe = regexp.MustCompile(`^[A-Za-z0-9._:/ -]{1,160}$`)
	identSanitize = regexp.MustCompile(`[^a-z0-9_]+`)
)

// New creates a new ReGaHSS HTTP(S) client from Config.
func New(cfg *config.Config) *Client {
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: cfg.CCUInsecure, //nolint:gosec // local CCU self-signed certificates
			MinVersion:         tls.VersionTLS12,
		},
		MaxIdleConns:    4,
		IdleConnTimeout: 60 * time.Second,
	}
	return &Client{
		endpoint: cfg.RegaEndpointURL(),
		username: cfg.CCUUsername,
		password: cfg.CCUPassword,
		http: &http.Client{
			Transport: tr,
			Timeout:   25 * time.Second,
		},
	}
}

func escapeRegaString(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	s = strings.ReplaceAll(s, "\r", "")
	s = strings.ReplaceAll(s, "\n", "")
	return s
}

// ExecScript executes a ReGaHSS script and strips the trailing <xml>...</xml> metadata block.
func (c *Client) ExecScript(ctx context.Context, script string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewBufferString(script))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "text/plain; charset=ISO-8859-1")
	if c.username != "" {
		req.SetBasicAuth(c.username, c.password)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("rega request to %s failed: %w", c.endpoint, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("rega HTTP %d from %s", resp.StatusCode, c.endpoint)
	}

	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
	if err != nil {
		return "", err
	}
	body := decodeRegaBody(bodyBytes)
	if idx := strings.LastIndex(body, "<xml>"); idx >= 0 {
		body = body[:idx]
	}
	return strings.TrimSpace(body), nil
}

// decodeRegaBody converts OpenCCU ISO-8859-1 responses cleanly into UTF-8 while keeping valid UTF-8 untouched.
func decodeRegaBody(b []byte) string {
	if utf8.Valid(b) {
		return string(b)
	}
	var sb strings.Builder
	sb.Grow(len(b) * 2)
	for _, c := range b {
		sb.WriteRune(rune(c))
	}
	return sb.String()
}

// Ping verifies OpenCCU ReGaHSS connectivity.
func (c *Client) Ping(ctx context.Context) error {
	out, err := c.ExecScript(ctx, `WriteLine("SHAREGY_PONG");`)
	if err != nil {
		return err
	}
	if !strings.Contains(out, "SHAREGY_PONG") {
		return fmt.Errorf("unexpected ReGa response: %q", out)
	}
	return nil
}

// ReadBatch fetches all configured datapoints and system variables in a single fast ReGaHSS call.
func (c *Client) ReadBatch(ctx context.Context, mappings []config.DatapointMapping) (map[int]ReadResult, map[int]ReadResult, error) {
	var sb strings.Builder
	activeIdx := make([]int, 0, len(mappings))

	for i, m := range mappings {
		if !m.Enabled || m.Address == "" {
			continue
		}
		activeIdx = append(activeIdx, i)
		addrEsc := escapeRegaString(m.Address)
		if m.Kind == "sysvar" {
			fmt.Fprintf(&sb,
				"object o%d = dom.GetObject(ID_SYSTEM_VARIABLES).Get(\"%s\"); if (o%d) { WriteLine(\"V|%d|\" # o%d.Value()); } else { WriteLine(\"M|%d\"); }\n",
				i, addrEsc, i, i, i, i,
			)
		} else {
			fmt.Fprintf(&sb,
				"object o%d = dom.GetObject(\"%s\"); if (o%d) { WriteLine(\"V|%d|\" # o%d.Value()); } else { WriteLine(\"M|%d\"); }\n",
				i, addrEsc, i, i, i, i,
			)
		}
		if m.SwitchAddress != "" {
			swEsc := escapeRegaString(m.SwitchAddress)
			fmt.Fprintf(&sb,
				"object s%d = dom.GetObject(\"%s\"); if (s%d) { WriteLine(\"S|%d|\" # s%d.Value()); }\n",
				i, swEsc, i, i, i,
			)
		}
	}

	values := make(map[int]ReadResult, len(activeIdx))
	switches := make(map[int]ReadResult)
	if len(activeIdx) == 0 {
		return values, switches, nil
	}

	raw, err := c.ExecScript(ctx, sb.String())
	if err != nil {
		return nil, nil, err
	}

	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, "|", 3)
		if len(parts) < 2 {
			continue
		}
		idx, err := strconv.Atoi(parts[1])
		if err != nil {
			continue
		}
		tag := parts[0]
		if tag == "M" {
			values[idx] = ReadResult{Found: false}
			continue
		}
		if len(parts) < 3 {
			continue
		}
		res := parseRawValue(parts[2])
		if tag == "V" {
			values[idx] = res
		} else if tag == "S" {
			switches[idx] = res
		}
	}
	return values, switches, nil
}

func parseRawValue(s string) ReadResult {
	s = strings.TrimSpace(s)
	res := ReadResult{Found: true, Raw: s}
	low := strings.ToLower(s)
	switch low {
	case "true", "on":
		res.Bool = true
		res.IsBool = true
		res.Float = 1.0
		res.IsFloat = true
		return res
	case "false", "off":
		res.Bool = false
		res.IsBool = true
		res.Float = 0.0
		res.IsFloat = true
		return res
	}
	if f, err := strconv.ParseFloat(strings.ReplaceAll(s, ",", "."), 64); err == nil {
		res.Float = f
		res.IsFloat = true
		if f == 0 || f == 1 {
			res.Bool = (f == 1)
			res.IsBool = true
		}
	}
	return res
}

// SetState writes a boolean or numeric state to an explicitly whitelisted OpenCCU datapoint or SysVar.
func (c *Client) SetState(ctx context.Context, kind, address string, on bool) error {
	address = strings.TrimSpace(address)
	if !safeAddressRe.MatchString(address) {
		return fmt.Errorf("rejected unsafe OpenCCU address: %q", address)
	}
	valExpr := "false"
	if on {
		valExpr = "true"
	}
	addrEsc := escapeRegaString(address)
	var script string
	if kind == "sysvar" {
		script = fmt.Sprintf(
			"object o = dom.GetObject(ID_SYSTEM_VARIABLES).Get(\"%s\"); if (o) { o.State(%s); WriteLine(\"OK\"); } else { WriteLine(\"NOT_FOUND\"); }",
			addrEsc, valExpr,
		)
	} else {
		script = fmt.Sprintf(
			"object o = dom.GetObject(\"%s\"); if (o) { o.State(%s); WriteLine(\"OK\"); } else { WriteLine(\"NOT_FOUND\"); }",
			addrEsc, valExpr,
		)
	}
	out, err := c.ExecScript(ctx, script)
	if err != nil {
		return err
	}
	if !strings.Contains(out, "OK") {
		return fmt.Errorf("OpenCCU datapoint %q not found or rejected", address)
	}
	return nil
}

var supportedDatapointTypes = map[string]bool{
	"POWER":                 true,
	"IEC_POWER":             true,
	"ENERGY_COUNTER":        true,
	"IEC_ENERGY_COUNTER":    true,
	"CURRENT":               true,
	"VOLTAGE":               true,
	"ACTUAL_TEMPERATURE":    true,
	"SET_POINT_TEMPERATURE": true,
	"TEMPERATURE":           true,
	"HUMIDITY":              true,
	"ACTUAL_HUMIDITY":       true,
	"LEVEL":                 true,
	"VALVE_STATE":           true,
	"STATE":                 true,
	"WINDOW_STATE":          true,
}

// Discover scans OpenCCU for energy/power/temperature/valve/level/switch datapoints and system variables.
// Uses exact OpenCCU/XML-API ReGaHSS idioms (oDev.Channels() returns a tab-separated ID string, NOT an enum;
// oChn.DPs() returns an enum requiring .EnumUsedIDs(); zero unparenthesized ||/&& operators in ReGaScript).
func (c *Client) Discover(ctx context.Context) ([]DiscoveredItem, error) {
	script := `
string sDevId;
string sChnId;
string sDPId;
foreach(sDevId, root.Devices().EnumUsedIDs()) {
  object oDev = dom.GetObject(sDevId);
  if (oDev) {
    string sDevName = oDev.Name();
    foreach(sChnId, oDev.Channels()) {
      object oChn = dom.GetObject(sChnId);
      if (oChn) {
        string sChnName = oChn.Name();
        foreach(sDPId, oChn.DPs().EnumUsedIDs()) {
          object oDP = dom.GetObject(sDPId);
          if (oDP) {
            string sDPName = oDP.Name();
            string sDPType = sDPName.StrValueByIndex(".", 2);
            WriteLine("DP|" # sDPName # "|" # sDevName # "|" # sChnName # "|" # sDPType # "|" # oDP.Value() # "|" # oDP.Operations());
          }
        }
      }
    }
  }
}
string sSvId;
foreach(sSvId, dom.GetObject(ID_SYSTEM_VARIABLES).EnumUsedIDs()) {
  object oSv = dom.GetObject(sSvId);
  if (oSv) {
    WriteLine("SV|" # oSv.Name() # "|Systemvariable|" # oSv.Name() # "|" # oSv.ValueType() # "|" # oSv.Value() # "|");
  }
}
`
	raw, err := c.ExecScript(ctx, script)
	if err != nil {
		return nil, err
	}

	type rawDP struct {
		tag     string
		addr    string
		devName string
		chName  string
		dpType  string
		curVal  string
		extra   string
	}

	rows := make([]rawDP, 0, 64)
	deviceSwitchAddr := make(map[string]string)

	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "|")
		if len(parts) < 6 {
			continue
		}
		r := rawDP{
			tag:     parts[0],
			addr:    strings.TrimSpace(parts[1]),
			devName: strings.TrimSpace(parts[2]),
			chName:  strings.TrimSpace(parts[3]),
			dpType:  strings.TrimSpace(parts[4]),
			curVal:  strings.TrimSpace(parts[5]),
		}
		if len(parts) >= 7 {
			r.extra = strings.TrimSpace(parts[6])
		}
		rows = append(rows, r)

		// Detect writable actuator STATE channel per device (Homematic OPERATION_WRITE = 2)
		if r.tag == "DP" && r.dpType == "STATE" && !strings.Contains(r.addr, ":0.") {
			if ops, err := strconv.Atoi(r.extra); err == nil && (ops&2) != 0 {
				if _, exists := deviceSwitchAddr[r.devName]; !exists {
					deviceSwitchAddr[r.devName] = r.addr
				}
			}
		}
	}

	items := make([]DiscoveredItem, 0, 32)
	for _, r := range rows {
		if r.tag == "DP" {
			if !supportedDatapointTypes[r.dpType] {
				continue
			}
			// Skip :0 maintenance channel STATE datapoints
			if r.dpType == "STATE" && strings.Contains(r.addr, ":0.") {
				continue
			}
			swAddr := ""
			// Support either direct switch address (legacy/test) or inferred from device writable STATE
			if strings.Contains(r.extra, ".") {
				swAddr = r.extra
			} else if inferred, ok := deviceSwitchAddr[r.devName]; ok {
				swAddr = inferred
			}
			metric, unit, role, scale := suggestMapping(r.devName, r.dpType)
			ident := slugifyIdentifier(r.devName)
			items = append(items, DiscoveredItem{
				Kind:            "datapoint",
				Address:         r.addr,
				DeviceName:      r.devName,
				ChannelName:     r.chName,
				DatapointType:   r.dpType,
				CurrentValue:    r.curVal,
				SuggestedIdent:  ident,
				SuggestedRole:   role,
				SuggestedMetric: metric,
				SuggestedUnit:   unit,
				SuggestedScale:  scale,
				SwitchAddress:   swAddr,
			})
		} else if r.tag == "SV" {
			// ValueType 2=logic/bool, 4=float/number, 16=value-list (or "SYSVAR" in mock tests)
			if r.dpType != "2" && r.dpType != "4" && r.dpType != "16" && r.dpType != "SYSVAR" {
				continue
			}
			metric, unit, role, scale := suggestMapping(r.addr, "SYSVAR")
			ident := slugifyIdentifier(r.addr)
			items = append(items, DiscoveredItem{
				Kind:            "sysvar",
				Address:         r.addr,
				DeviceName:      "Systemvariable",
				ChannelName:     r.addr,
				DatapointType:   "SYSVAR",
				CurrentValue:    r.curVal,
				SuggestedIdent:  ident,
				SuggestedRole:   role,
				SuggestedMetric: metric,
				SuggestedUnit:   unit,
				SuggestedScale:  scale,
			})
		}
	}
	return items, nil
}

func suggestMapping(devName, dpType string) (metric, unit, role string, scale float64) {
	lowName := strings.ToLower(devName)
	role = "consumer"
	scale = 1.0
	switch {
	case strings.Contains(lowName, "grid") || strings.Contains(lowName, "netz") || strings.Contains(lowName, "zähler") || strings.Contains(lowName, "zaehler") || strings.Contains(lowName, "stromz"):
		role = "grid"
	case strings.Contains(lowName, "pv") || strings.Contains(lowName, "solar") || strings.Contains(lowName, "wechselrichter"):
		role = "producer"
	case strings.Contains(lowName, "batterie") || strings.Contains(lowName, "speicher") || strings.Contains(lowName, "akku"):
		role = "battery"
	}

	switch dpType {
	case "POWER", "IEC_POWER":
		return "power", "W", role, 1.0
	case "ENERGY_COUNTER":
		return "energy", "kWh", role, 0.001
	case "IEC_ENERGY_COUNTER":
		return "energy", "kWh", role, 1.0
	case "VOLTAGE":
		return "voltage", "V", role, 1.0
	case "CURRENT":
		return "current", "A", role, 1.0
	case "ACTUAL_TEMPERATURE", "TEMPERATURE":
		return "temperature", "°C", "sensor", 1.0
	case "SET_POINT_TEMPERATURE":
		return "target_temperature", "°C", "sensor", 1.0
	case "HUMIDITY", "ACTUAL_HUMIDITY":
		return "humidity", "%", "sensor", 1.0
	case "LEVEL":
		// HmIP valve/dimmer level is 0.0 .. 1.0 -> scale x100 to 0 .. 100 %
		return "level", "%", "sensor", 100.0
	case "VALVE_STATE":
		// Classic HM valve state is already 0 .. 99 %
		return "level", "%", "sensor", 1.0
	case "STATE", "WINDOW_STATE":
		return "relay_state", "", role, 1.0
	default:
		if strings.Contains(lowName, "ventil") || strings.Contains(lowName, "level") {
			return "level", "%", "sensor", 1.0
		}
		if strings.Contains(lowName, "temp") {
			return "temperature", "°C", "sensor", 1.0
		}
		if strings.Contains(lowName, "soc") {
			return "soc", "%", "battery", 1.0
		}
		return "power", "W", role, 1.0
	}
}

func slugifyIdentifier(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	repl := strings.NewReplacer("ä", "ae", "ö", "oe", "ü", "ue", "ß", "ss")
	s = repl.Replace(s)
	s = identSanitize.ReplaceAllString(s, "_")
	s = strings.Trim(s, "_")
	if s == "" {
		return "openccu_device"
	}
	return "ccu_" + s
}
