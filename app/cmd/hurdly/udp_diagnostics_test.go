package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
)

func TestPoolDiagnosticsIncludeUDPOnlyServers(t *testing.T) {
	last := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	state := pool.Snapshot{
		Active: []pool.Member{{ID: "tcp"}}, Reserve: []pool.Member{{ID: "reserve"}},
		UDPActive: []pool.Member{{ID: "udp"}},
		UDPStatuses: []pool.UDPStatus{
			{ID: "udp", Method: "stun", State: "qualified", LastSuccess: last, Latency: 12 * time.Millisecond, Successes: 2, Attempts: 3},
			{ID: "tcp", Method: "stun", State: "excluded", Reason: "expired", Failures: 3},
		},
		UDPProviders: []pool.UDPProviderStatus{{ID: "secret.example", Method: "stun", State: "reachable"}},
	}
	p, servers := poolDiagnostics("pool", "", state, 7)
	if p.UDPActive != 1 || p.UDPBlocked != 7 || p.UDPLastSuccess == nil || !p.UDPLastSuccess.Equal(last) || len(servers) != 3 {
		t.Fatalf("pool %+v servers %+v", p, servers)
	}
	byID := make(map[string]bool)
	for _, server := range servers {
		byID[server.Name] = server.TCPAvailable == (server.Name == "tcp") && server.UDPAvailable == (server.Name == "udp")
	}
	if !byID["tcp"] || !byID["udp"] || !byID["reserve"] {
		t.Fatalf("transport availability: %+v", servers)
	}
	data, err := json.Marshal(p)
	if err != nil || strings.Contains(string(data), "secret.example") {
		t.Fatalf("provider identity exposed: %s, %v", data, err)
	}
}

func TestUDPMetricsUseBoundedLabels(t *testing.T) {
	state := pool.Snapshot{
		UDPStatuses:  []pool.UDPStatus{{ID: "private-server", Method: "stun", State: "excluded", Reason: "private.example"}},
		UDPProviders: []pool.UDPProviderStatus{{ID: "private.example", Method: "private.example", State: "private.example"}},
	}
	var body strings.Builder
	writeUDPMetrics(&body, 2, summarizeUDP(state, 4))
	output := body.String()
	if strings.Contains(output, "private") || !strings.Contains(output, `hurdly_pool_udp_blocked_total{pool="2"} 4`) || !strings.Contains(output, `hurdly_pool_udp_exclusions{pool="2",reason="unknown"} 1`) {
		t.Fatalf("unexpected metrics: %s", output)
	}
}
