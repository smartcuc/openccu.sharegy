package rega

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"github.com/smartcuc/openccu.sharegy/internal/config"
)

func makeMockRegaClient(t *testing.T, handler http.HandlerFunc) (*Client, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(handler)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, _ := strconv.Atoi(u.Port())
	cfg := config.DefaultConfig()
	cfg.CCUHost = u.Hostname()
	cfg.CCURegaPort = port
	return New(cfg), srv
}

func TestReadBatchAndSetState(t *testing.T) {
	var lastScript string
	client, srv := makeMockRegaClient(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		lastScript = string(body)
		if strings.Contains(lastScript, "SHAREGY_PONG") {
			_, _ = w.Write([]byte("SHAREGY_PONG\r\n<xml><exec>/tclrega.exe</exec></xml>"))
			return
		}
		if strings.Contains(lastScript, ".State(true)") {
			_, _ = w.Write([]byte("OK\r\n<xml></xml>"))
			return
		}
		_, _ = w.Write([]byte("V|0|1842.500000\nS|0|true\nV|1|52.4\n<xml><sessionId></sessionId></xml>"))
	})
	defer srv.Close()

	if err := client.Ping(context.Background()); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	mappings := []config.DatapointMapping{
		{
			Kind:          "datapoint",
			Address:       "HmIP-RF.0001D3C99C1234:6.POWER",
			Identifier:    "ccu_waschmaschine",
			Metric:        "power",
			Unit:          "W",
			Role:          "consumer",
			Scale:         1.0,
			SwitchAddress: "HmIP-RF.0001D3C99C1234:3.STATE",
			Writable:      true,
			Enabled:       true,
		},
		{
			Kind:       "sysvar",
			Address:    "Pufferspeicher_Temp",
			Identifier: "ccu_puffer",
			Metric:     "temperature",
			Unit:       "°C",
			Role:       "sensor",
			Scale:      1.0,
			Enabled:    true,
		},
	}

	vals, sws, err := client.ReadBatch(context.Background(), mappings)
	if err != nil {
		t.Fatalf("ReadBatch failed: %v", err)
	}
	if !vals[0].Found || vals[0].Float != 1842.5 {
		t.Fatalf("unexpected vals[0]: %+v", vals[0])
	}
	if !sws[0].Found || !sws[0].Bool {
		t.Fatalf("unexpected sws[0]: %+v", sws[0])
	}
	if !vals[1].Found || vals[1].Float != 52.4 {
		t.Fatalf("unexpected vals[1]: %+v", vals[1])
	}

	if err := client.SetState(context.Background(), "datapoint", "HmIP-RF.0001D3C99C1234:3.STATE", true); err != nil {
		t.Fatalf("SetState failed: %v", err)
	}

	// Reject script-injection attempt
	if err := client.SetState(context.Background(), "datapoint", `bad"); system.Exec("rm -rf"); //`, true); err == nil {
		t.Fatalf("expected injection address to be rejected")
	}
}

func TestDiscoverParsing(t *testing.T) {
	var sentScript string
	client, srv := makeMockRegaClient(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		sentScript = string(b)
		// Mix valid datapoints, ignored noise datapoints, ISO-8859-1 umlauts (Küche -> 0xFC), writable STATE (ops=7), and SysVars
		payload := []byte(
			"DP|HmIP-RF.0001D3C99C1234:0.UNREACH|Waschmaschine|Waschmaschine:0|UNREACH|false|5\n" +
				"DP|HmIP-RF.0001D3C99C1234:3.STATE|Waschmaschine|Waschmaschine:3|STATE|true|7\n" +
				"DP|HmIP-RF.0001D3C99C1234:6.POWER|Waschmaschine|Waschmaschine:6|POWER|12.4|5\n" +
				"DP|HmIP-RF.003FA0C9900001:2.IEC_POWER|Stromz\xe4hler Haus|Stromz\xe4hler:2|IEC_POWER|485.0|5\n" +
				"DP|HmIP-RF.000A1234567890:1.LEVEL|Heizk\xf6rper K\xfcche|K\xfcche:1|LEVEL|0.45|7\n" +
				"DP|BidCos-RF.OEQ0123456:4.VALVE_STATE|Thermostat Bad|Bad:4|VALVE_STATE|62|5\n" +
				"SV|PV_Leistung|Systemvariable|PV_Leistung|4|3120.5|\n" +
				"SV|Notiz_Text|Systemvariable|Notiz_Text|20|ignored string var|\n" +
				"<xml></xml>",
		)
		_, _ = w.Write(payload)
	})
	defer srv.Close()

	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatalf("Discover failed: %v", err)
	}
	// Guard against ReGaHSS scripting traps
	if strings.Contains(sentScript, "Channels().EnumUsedIDs") {
		t.Fatalf("ReGaScript must NOT call .EnumUsedIDs() on Channels()")
	}
	if strings.Contains(sentScript, "||") || strings.Contains(sentScript, "&&") {
		t.Fatalf("ReGaScript should avoid fragile ||/&& operator precedence chains")
	}
	if len(items) != 6 {
		t.Fatalf("expected 6 items (STATE+POWER+IEC_POWER+LEVEL+VALVE_STATE+numeric SV), got %d: %+v", len(items), items)
	}
	// Verify Waschmaschine POWER got SwitchAddress inferred from writable STATE (ops=7)
	var powerItem, gridItem, levelItem, valveItem, svItem DiscoveredItem
	for _, it := range items {
		switch it.DatapointType {
		case "POWER":
			powerItem = it
		case "IEC_POWER":
			gridItem = it
		case "LEVEL":
			levelItem = it
		case "VALVE_STATE":
			valveItem = it
		case "SYSVAR":
			svItem = it
		}
	}
	if powerItem.SwitchAddress != "HmIP-RF.0001D3C99C1234:3.STATE" || powerItem.SuggestedMetric != "power" {
		t.Fatalf("unexpected powerItem: %+v", powerItem)
	}
	if gridItem.DeviceName != "Stromzähler Haus" || gridItem.SuggestedRole != "grid" {
		t.Fatalf("expected ISO-8859-1 decoded Stromzähler with role=grid, got %+v", gridItem)
	}
	if levelItem.DeviceName != "Heizkörper Küche" || levelItem.SuggestedMetric != "level" || levelItem.SuggestedUnit != "%" || levelItem.SuggestedScale != 100.0 {
		t.Fatalf("expected HmIP LEVEL valve to map to level/%%/scale=100, got %+v", levelItem)
	}
	if valveItem.SuggestedMetric != "level" || valveItem.SuggestedUnit != "%" || valveItem.SuggestedScale != 1.0 {
		t.Fatalf("expected HM VALVE_STATE to map to level/%%/scale=1, got %+v", valveItem)
	}
	if svItem.Kind != "sysvar" || svItem.SuggestedRole != "producer" {
		t.Fatalf("unexpected svItem: %+v", svItem)
	}
}
