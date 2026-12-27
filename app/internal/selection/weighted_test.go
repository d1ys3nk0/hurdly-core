package selection

import (
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/pool"
)

func TestWeightedRespondsToEachMeasurement(t *testing.T) {
	cases := []struct {
		name  string
		a, b  pool.Member
		loadA uint64
	}{
		{"latency", pool.Member{ID: "a", Median: time.Millisecond, ProbeSuccesses: 10, ProbeAttempts: 10}, pool.Member{ID: "b", Median: 2 * time.Millisecond, ProbeSuccesses: 10, ProbeAttempts: 10}, 0},
		{"reliability", pool.Member{ID: "a", Median: time.Millisecond, ProbeSuccesses: 10, ProbeAttempts: 10}, pool.Member{ID: "b", Median: time.Millisecond, ProbeSuccesses: 5, ProbeAttempts: 10}, 0},
		{"load", pool.Member{ID: "a", Median: time.Millisecond, ProbeSuccesses: 10, ProbeAttempts: 10}, pool.Member{ID: "b", Median: time.Millisecond, ProbeSuccesses: 10, ProbeAttempts: 10}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := &Selector{mode: "weighted", loads: map[string]uint64{"a": tc.loadA}}
			counts := map[string]int{}
			for i := 0; i < 600; i++ {
				id, err := s.selectID(pool.Snapshot{Active: []pool.Member{tc.a, tc.b}})
				if err != nil {
					t.Fatal(err)
				}
				counts[id]++
			}
			if tc.name == "load" {
				if counts["b"] < 395 || counts["b"] > 405 {
					t.Fatalf("distribution: %v", counts)
				}
			} else if counts["a"] < 395 || counts["a"] > 405 {
				t.Fatalf("distribution: %v", counts)
			}
		})
	}
}
