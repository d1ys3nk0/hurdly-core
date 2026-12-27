package config

import (
	"testing"
	"time"
)

func TestAutoUDPDefaults(t *testing.T) {
	p := (HealthProfile{UDP: &HealthUDPProbe{Mode: "auto"}}).Profile().UDP
	if p.Timeout != 3*time.Second || p.EffectiveInterval() != 300*time.Second || p.QualificationMethod() != "stun" || len(p.Providers) != 3 {
		t.Fatalf("unexpected defaults: %+v", p)
	}
	p = (HealthProfile{UDP: &HealthUDPProbe{Mode: "auto", Strategies: []string{"dns"}}}).Profile().UDP
	if p.QualificationMethod() != "dns" || len(p.Providers) != 2 || p.Providers[0].Method != "dns" || p.Providers[1].Method != "dns" {
		t.Fatalf("unexpected dns defaults: %+v", p)
	}
}
