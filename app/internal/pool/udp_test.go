package pool

import (
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/health"
)

func TestUDPAdmissionExpiresDespiteAuxiliaryDNSReplies(t *testing.T) {
	probe := &health.UDPProbe{Mode: "auto", Interval: time.Minute}
	p := Pool{activeLimit: 1}
	at := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	qualified := udpResult{id: "a", decision: health.Decision{
		UDPAvailable: true,
		UDPResults: []health.UDPMeasurement{
			{Method: "stun", Provider: "s", Measurement: health.Measurement{OK: true, At: at.Add(-2 * time.Millisecond), Duration: time.Millisecond}},
			{Method: "stun", Provider: "s", Measurement: health.Measurement{OK: true, At: at.Add(-time.Millisecond), Duration: time.Millisecond}},
		},
	}}
	failed := udpResult{id: "a", decision: health.Decision{UDPResults: []health.UDPMeasurement{
		{Method: "stun", Provider: "s"},
		{Method: "dns", Provider: "d", Measurement: health.Measurement{OK: true}},
	}}}
	p.applyUDPResults(probe, []udpResult{qualified}, at)
	p.applyUDPResults(probe, []udpResult{failed, {id: "new", decision: failed.decision}}, at.Add(time.Minute))
	if a, newcomer := p.udpStatuses["a"], p.udpStatuses["new"]; a.State != "degraded" || a.LastSuccess != at || newcomer.State != "excluded" {
		t.Fatalf("unexpected degraded admission: a=%+v new=%+v", a, newcomer)
	}
	if got := p.udpActiveLocked(at.Add(3*time.Minute - time.Nanosecond)); len(got) != 1 || got[0].ID != "a" {
		t.Fatalf("retained rotation before expiry = %+v", got)
	}
	if got := p.udpActiveLocked(at.Add(3 * time.Minute)); len(got) != 0 {
		t.Fatalf("expired rotation = %+v", got)
	}
	p.applyUDPResults(probe, []udpResult{failed}, at.Add(3*time.Minute))
	if a := p.udpStatuses["a"]; a.Reason != "expired" || a.LastSuccess != at || a.Failures != 2 {
		t.Fatalf("unexpected expiry: %+v", a)
	}
	for i := range qualified.decision.UDPResults {
		qualified.decision.UDPResults[i].At = qualified.decision.UDPResults[i].At.Add(4 * time.Minute)
	}
	p.applyUDPResults(probe, []udpResult{qualified}, at.Add(4*time.Minute))
	if a := p.udpStatuses["a"]; a.State != "qualified" || a.Failures != 0 || len(p.udpActiveLocked(at.Add(4*time.Minute))) != 1 {
		t.Fatalf("unexpected restored admission: %+v", a)
	}

	peer := qualified
	peer.id = "b"
	p.applyUDPResults(probe, []udpResult{failed, peer}, at.Add(5*time.Minute))
	if a := p.udpStatuses["a"]; a.Reason != "candidate_failed" || a.State != "excluded" || a.Latency != time.Millisecond {
		t.Fatalf("corroborated failure retained: %+v", a)
	}
}
