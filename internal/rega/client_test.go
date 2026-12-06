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
	client, srv := makeMockRegaClient(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(
			"DP|HmIP-RF.0001D3C99C1234:6.POWER|Waschmaschine|Waschmaschine:6|POWER|12.4|HmIP-RF.0001D3C99C1234:3.STATE\n" +
				"DP|HmIP-RF.003FA0C9900001:2.IEC_POWER|Stromzähler Haus|Stromzähler:2|IEC_POWER|485.0|\n" +
				"DP|HmIP-RF.000A1234567890:1.LEVEL|Heizkörper Wohnzimmer|Wohnzimmer:1|LEVEL|0.45|\n" +
				"DP|BidCos-RF.OEQ0123456:4.VALVE_STATE|Thermostat Bad|Bad:4|VALVE_STATE|62|\n" +
				"SV|PV_Leistung|Systemvariable|PV_Leistung|SYSVAR|3120.5|\n" +
				"<xml></xml>",
		))
	})
	defer srv.Close()

	items, err := client.Discover(context.Background())
	if err != nil {
		t.Fatalf("Discover failed: %v", err)
	}
	if len(items) != 5 {
		t.Fatalf("expected 5 items, got %d", len(items))
	}
	if items[0].SwitchAddress != "HmIP-RF.0001D3C99C1234:3.STATE" || items[0].SuggestedMetric != "power" {
		t.Fatalf("unexpected item[0]: %+v", items[0])
	}
	if items[1].SuggestedRole != "grid" {
		t.Fatalf("expected Stromzähler to map to role=grid, got %s", items[1].SuggestedRole)
	}
	if items[2].SuggestedMetric != "level" || items[2].SuggestedUnit != "%" || items[2].SuggestedScale != 100.0 {
		t.Fatalf("expected HmIP LEVEL valve to map to level/%%/scale=100, got %+v", items[2])
	}
	if items[3].SuggestedMetric != "level" || items[3].SuggestedUnit != "%" || items[3].SuggestedScale != 1.0 {
		t.Fatalf("expected HM VALVE_STATE to map to level/%%/scale=1, got %+v", items[3])
	}
	if items[4].Kind != "sysvar" || items[4].SuggestedRole != "producer" {
		t.Fatalf("unexpected item[4]: %+v", items[4])
	}
}
