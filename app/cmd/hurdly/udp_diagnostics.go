package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/management"
	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
)

type udpMetrics struct {
	Active         int                       `json:"active"`
	Blocked        uint64                    `json:"blocked_udp_total"`
	LastSuccess    *float64                  `json:"last_success_timestamp_seconds"`
	LatencySeconds *float64                  `json:"latency_seconds"`
	States         map[string]int            `json:"states"`
	Exclusions     map[string]int            `json:"exclusions"`
	ProviderStates map[string]map[string]int `json:"provider_states"`
}

func summarizeUDP(state pool.Snapshot, blocked uint64) udpMetrics {
	m := udpMetrics{
		Active: len(state.UDPActive), Blocked: blocked, States: make(map[string]int),
		Exclusions: make(map[string]int), ProviderStates: make(map[string]map[string]int),
	}
	var latency time.Duration
	var measured int
	for _, status := range state.UDPStatuses {
		m.States[udpState(status.State)]++
		if status.State == "excluded" {
			reason := udpReason(status.Reason)
			if reason == "" {
				reason = "unknown"
			}
			m.Exclusions[reason]++
		}
		if !status.LastSuccess.IsZero() {
			last := float64(status.LastSuccess.Unix())
			if m.LastSuccess == nil || last > *m.LastSuccess {
				m.LastSuccess = &last
			}
			latency += status.Latency
			measured++
		}
	}
	if measured > 0 {
		seconds := latency.Seconds() / float64(measured)
		m.LatencySeconds = &seconds
	}
	for _, provider := range state.UDPProviders {
		method, state := udpMethod(provider.Method), udpProviderState(provider.State)
		if m.ProviderStates[method] == nil {
			m.ProviderStates[method] = make(map[string]int)
		}
		m.ProviderStates[method][state]++
	}
	return m
}

func writeUDPMetrics(body *strings.Builder, index int, m udpMetrics) {
	fmt.Fprintf(body, "hurdly_pool_udp_active{pool=\"%d\"} %d\n", index, m.Active)
	fmt.Fprintf(body, "hurdly_pool_udp_blocked_total{pool=\"%d\"} %d\n", index, m.Blocked)
	last, latency := 0.0, 0.0
	if m.LastSuccess != nil {
		last = *m.LastSuccess
	}
	if m.LatencySeconds != nil {
		latency = *m.LatencySeconds
	}
	fmt.Fprintf(body, "hurdly_pool_udp_last_success_timestamp_seconds{pool=\"%d\"} %g\n", index, last)
	fmt.Fprintf(body, "hurdly_pool_udp_latency_seconds{pool=\"%d\"} %g\n", index, latency)
	for _, state := range []string{"qualified", "degraded", "excluded", "unknown"} {
		fmt.Fprintf(body, "hurdly_pool_udp_servers{pool=\"%d\",state=\"%s\"} %d\n", index, state, m.States[state])
	}
	for _, reason := range []string{"threshold", "unsupported", "expired", "candidate_failed", "inconclusive", "unknown"} {
		if count := m.Exclusions[reason]; count > 0 {
			fmt.Fprintf(body, "hurdly_pool_udp_exclusions{pool=\"%d\",reason=\"%s\"} %d\n", index, reason, count)
		}
	}
	for _, method := range []string{"echo", "dns", "stun", "unknown"} {
		for _, state := range []string{"reachable", "unconfirmed", "unknown"} {
			if count := m.ProviderStates[method][state]; count > 0 {
				fmt.Fprintf(body, "hurdly_pool_udp_providers{pool=\"%d\",method=\"%s\",state=\"%s\"} %d\n", index, method, state, count)
			}
		}
	}
}

func poolDiagnostics(name, selected string, state pool.Snapshot, blocked uint64) (management.Pool, []management.Server) {
	p := management.Pool{Name: name, Ready: state.State == pool.Ready, Selected: selected, UDPActive: len(state.UDPActive), UDPBlocked: blocked}
	var servers []management.Server
	indices := make(map[string]int)
	serverIndex := func(id string) int {
		if i, ok := indices[id]; ok {
			return i
		}
		i := len(servers)
		indices[id] = i
		servers = append(servers, management.Server{Name: id, Pool: name})
		return i
	}
	for _, member := range state.Active {
		i := serverIndex(member.ID)
		servers[i].Available, servers[i].TCPAvailable = true, true
	}
	for _, member := range state.Reserve {
		serverIndex(member.ID)
	}
	for _, member := range state.UDPActive {
		i := serverIndex(member.ID)
		servers[i].UDPAvailable = true
	}
	for _, status := range state.UDPStatuses {
		i := serverIndex(status.ID)
		udp := &management.UDPStatus{
			Method: udpMethod(status.Method), State: udpState(status.State), Reason: udpReason(status.Reason),
			Failures: status.Failures, Successes: status.Successes, Attempts: status.Attempts,
		}
		if !status.LastSuccess.IsZero() {
			last := status.LastSuccess
			udp.LastSuccess = &last
			if p.UDPLastSuccess == nil || last.After(*p.UDPLastSuccess) {
				p.UDPLastSuccess = &last
			}
			latency := status.Latency.Seconds()
			udp.LatencySeconds = &latency
		}
		if !status.Expires.IsZero() {
			expires := status.Expires
			udp.Expires = &expires
		}
		servers[i].UDP = udp
	}
	for _, provider := range state.UDPProviders {
		sum := sha256.Sum256([]byte(provider.ID))
		p.UDPProviders = append(p.UDPProviders, management.UDPProvider{
			ID: hex.EncodeToString(sum[:16]), Method: udpMethod(provider.Method), State: udpProviderState(provider.State),
		})
	}
	return p, servers
}

func udpMethod(method string) string {
	switch method {
	case "echo", "dns", "stun":
		return method
	default:
		return "unknown"
	}
}

func udpState(state string) string {
	switch state {
	case "qualified", "degraded", "excluded":
		return state
	default:
		return "unknown"
	}
}

func udpReason(reason string) string {
	switch reason {
	case "", "threshold", "unsupported", "expired", "candidate_failed", "inconclusive":
		return reason
	default:
		return "unknown"
	}
}

func udpProviderState(state string) string {
	switch state {
	case "reachable", "unconfirmed":
		return state
	default:
		return "unknown"
	}
}
