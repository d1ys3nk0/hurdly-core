package config_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
)

func TestExamples(t *testing.T) {
	for _, name := range []string{"shared.json", "gateway.json"} {
		c, err := config.Load(filepath.Join("..", "..", "examples", name))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		source := "nodes.json"
		if name == "gateway.json" {
			source = filepath.Join("secrets", "nodes.json")
		}
		want, err := filepath.Abs(filepath.Join("..", "..", "examples", source))
		if err != nil {
			t.Fatal(err)
		}
		if c.Sources[0].Path != want {
			t.Fatalf("path = %q, want %q", c.Sources[0].Path, want)
		}
		if !c.Policies[0].KillSwitchEnabled() {
			t.Fatal("kill switch must default enabled")
		}
	}
}

func TestInvalidConfiguration(t *testing.T) {
	base := `{"sources":[{"name":"s","path":"nodes.json"}],"health_profiles":[{"name":"h","rounds":3,"successes":2}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r"}],"listeners":[{"name":"l","type":"socks5","listen":"127.0.0.1:1080","pool":"p","policy":"r"}]}`
	cases := map[string]string{
		"reference":         strings.Replace(base, `"health_profile":"h"`, `"health_profile":"missing"`, 1),
		"threshold":         strings.Replace(base, `"successes":2`, `"successes":4`, 1),
		"ranking negative":  strings.Replace(base, `"successes":2`, `"successes":2,"dynamic_ranking_switch_threshold_percent":-1`, 1),
		"ranking excessive": strings.Replace(base, `"successes":2`, `"successes":2,"dynamic_ranking_switch_threshold_percent":100`, 1),
		"listener":          strings.Replace(base, `"listeners":[`, `"listeners":[{"name":"other","type":"http","listen":"127.0.0.1:1080","pool":"p","policy":"r"},`, 1),
		"username":          strings.Replace(base, `"health_profile":"h"`, `"health_profile":"h","affinity":"username"`, 1),
		"fallback":          strings.Replace(base, `"name":"r"`, `"name":"r","fallback":"unknown"`, 1),
		"udp":               strings.Replace(base, `"type":"socks5"`, `"type":"http","udp":true`, 1),
		"strategy":          strings.Replace(base, `"health_profile":"h"`, `"health_profile":"h","strategy":"unknown"`, 1),
		"unknown":           strings.Replace(base, `"name":"r"`, `"name":"r","secret":"do-not-leak"`, 1),
		"tun username":      strings.Replace(strings.Replace(base, `"health_profile":"h"`, `"health_profile":"h","affinity":"username"`, 1), `"type":"socks5","listen":"127.0.0.1:1080"`, `"type":"tun","authentication":true`, 1),
		"case duplicate":    strings.Replace(base, `"name":"r"`, `"name":"r","kill_switch":true,"Kill_Switch":false`, 1),
		"normalized port":   strings.Replace(base, `"listeners":[`, `"listeners":[{"name":"other","type":"http","listen":"127.0.0.1:01080","pool":"p","policy":"r"},`, 1),
		"wildcard":          strings.Replace(base, `"listeners":[`, `"listeners":[{"name":"other","type":"http","listen":"0.0.0.0:1080","pool":"p","policy":"r"},`, 1),
		"duplicate tun":     strings.Replace(base, `"listeners":[`, `"listeners":[{"name":"one","type":"tun","pool":"p","policy":"r"},{"name":"two","type":"tun","pool":"p","policy":"r"},`, 1),
		"duplicate key":     strings.Replace(base, `"name":"r"`, `"name":"r","name":"r"`, 1),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := config.Load(path); err == nil {
				t.Fatal("accepted invalid configuration")
			} else if strings.Contains(err.Error(), "do-not-leak") {
				t.Fatal("secret in error")
			}
		})
	}
}

func TestPoolReferenceDiagnostics(t *testing.T) {
	base := `{"sources":[{"name":"s","path":"nodes"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r"}],"listeners":[{"name":"l","type":"http","listen":"127.0.0.1:8080","pool":"p","policy":"r"}]}`
	for _, tc := range []struct{ old, replacement, want string }{
		{`"health_profile":"h"`, `"health_profile":"secret-value"`, "pools[0]: unknown health profile reference"},
		{`"sources":["s"]`, `"sources":["secret-value"]`, "pools[0]: unknown source reference"},
	} {
		path := filepath.Join(t.TempDir(), "config.json")
		if err := os.WriteFile(path, []byte(strings.Replace(base, tc.old, tc.replacement, 1)), 0600); err != nil {
			t.Fatal(err)
		}
		_, err := config.Load(path)
		if err == nil || err.Error() != tc.want {
			t.Fatalf("got %v, want %q", err, tc.want)
		}
	}
}

func TestHealthTargets(t *testing.T) {
	data := `{"sources":[{"name":"s","path":"nodes"}],"health_profiles":[{"name":"h","rounds":1,"successes":1,"targets":[{"url":"http://127.0.0.1:8081/health","bytes":4}]}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r"}],"listeners":[{"name":"l","type":"http","listen":"127.0.0.1:8080","pool":"p","policy":"r"}]}`
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	p := c.HealthProfiles[0].Profile()
	if len(p.Targets) != 1 || !p.Targets[0].Required || p.Targets[0].Probe.Status != 200 || p.Targets[0].Probe.Timeout != 5*time.Second {
		t.Fatalf("defaults: %+v", p)
	}
}

func TestRoutingConfiguration(t *testing.T) {
	base := `{"sources":[{"name":"s","path":"nodes"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r","default_action":"proxy","rules":[{"domain":"example.test","action":"direct"},{"cidr":"192.0.2.0/24","action":"block"}]}],"listeners":[{"name":"l","type":"http","listen":"127.0.0.1:8080","pool":"p","policy":"r","authentication":true,"users":[{"username":"alice","password":"secret"}],"allowed_sources":["127.0.0.0/8"]},{"name":"t","type":"tun","pool":"p","policy":"r","tun_address":["172.30.0.1/30"],"tun_routes":["198.18.0.0/15"]}]}`
	cases := map[string]struct {
		data  string
		valid bool
	}{
		"valid":          {base, true},
		"bad action":     {strings.Replace(base, `"action":"direct"`, `"action":"other"`, 1), false},
		"bad cidr":       {strings.Replace(base, `192.0.2.0/24`, `invalid`, 1), false},
		"ambiguous rule": {strings.Replace(base, `"domain":"example.test"`, `"domain":"example.test","cidr":"192.0.2.0/24"`, 1), false},
		"bad source":     {strings.Replace(base, `127.0.0.0/8`, `invalid`, 1), false},
		"empty password": {strings.Replace(base, `"password":"secret"`, `"password":""`, 1), false},
		"bad tun":        {strings.Replace(base, `172.30.0.1/30`, `bad`, 1), false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, []byte(tc.data), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := config.Load(path)
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v, error=%v", tc.valid, err)
			}
		})
	}
}

func TestPoolStrategy(t *testing.T) {
	base := `{"sources":[{"name":"s","path":"nodes"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h","strategy":"round-robin"}],"policies":[{"name":"r"}],"listeners":[{"name":"l","type":"http","listen":"127.0.0.1:8080","pool":"p","policy":"r"}]}`
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(base), 0600); err != nil {
		t.Fatal(err)
	}
	for _, strategy := range []string{"round-robin", "least-connections", "weighted", "sticky"} {
		data := strings.Replace(base, "round-robin", strategy, 1)
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		c, err := config.Load(path)
		if err != nil || c.Pools[0].Strategy != strategy {
			t.Fatalf("strategy %s: %v", strategy, err)
		}
	}
}

func TestUDPRelayValidation(t *testing.T) {
	base := config.Listener{Type: "socks5", Listen: "0.0.0.0:1080", UDP: true, UDPRelay: &config.UDPRelay{PortStart: 30000, PortEnd: 30255, AdvertiseAddress: "127.0.0.1"}}
	if err := base.ValidateUDPRelay(); err != nil {
		t.Fatal(err)
	}
	tests := map[string]func(*config.Listener){
		"disabled":       func(l *config.Listener) { l.UDP = false },
		"wrong listener": func(l *config.Listener) { l.Type = "http" },
		"zero port":      func(l *config.Listener) { l.UDPRelay.PortStart = 0 },
		"large range":    func(l *config.Listener) { l.UDPRelay.PortEnd++ },
		"inverted":       func(l *config.Listener) { l.UDPRelay.PortEnd = l.UDPRelay.PortStart - 1 },
		"unspecified":    func(l *config.Listener) { l.UDPRelay.AdvertiseAddress = "0.0.0.0" },
		"multicast":      func(l *config.Listener) { l.UDPRelay.AdvertiseAddress = "224.0.0.1" },
		"family":         func(l *config.Listener) { l.UDPRelay.AdvertiseAddress = "::1" },
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			l := base
			relay := *base.UDPRelay
			l.UDPRelay = &relay
			change(&l)
			if l.ValidateUDPRelay() == nil {
				t.Fatal("accepted invalid relay")
			}
		})
	}
}

func TestUDPTimeoutValidation(t *testing.T) {
	for _, tc := range []struct {
		kind    string
		udp     bool
		timeout int
		valid   bool
	}{
		{"socks5", true, 1, true}, {"tun", true, 3600, true}, {"socks5", true, 0, true},
		{"socks5", false, 1, false}, {"http", true, 1, false}, {"tun", true, -1, false}, {"tun", true, 3601, false},
	} {
		l := config.Listener{Type: tc.kind, UDP: tc.udp, UDPTimeoutSeconds: tc.timeout}
		if err := l.ValidateUDPRelay(); (err == nil) != tc.valid {
			t.Fatalf("%+v: %v", tc, err)
		}
	}
}

func TestResilientGatewayLimits(t *testing.T) {
	path := filepath.Join("..", "..", "examples", "resilient.json")
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	original := cfg.Pools[0]
	for _, change := range []func(*config.Pool){
		func(p *config.Pool) { p.ActiveLimit = 4097 },
		func(p *config.Pool) { p.ProbeParallelism = 101 },
		func(p *config.Pool) { p.SurveyTimeoutSeconds = -1 },
	} {
		cfg.Pools[0] = original
		change(&cfg.Pools[0])
		data, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		bad := filepath.Join(t.TempDir(), "invalid.json")
		if err := os.WriteFile(bad, data, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := config.Load(bad); err == nil || !strings.Contains(err.Error(), "survey limits") {
			t.Errorf("expected invalid survey limits, got %v", err)
		}
	}
}

func TestFallbackMigration(t *testing.T) {
	base := `{"sources":[{"name":"s","path":"nodes"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r"%s}],"listeners":[{"name":"l","type":"http","listen":"127.0.0.1:8080","pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]}]}`
	for _, tc := range []struct {
		name, fields string
		valid        bool
	}{
		{"default", "", true}, {"direct", `,"fallback":"direct"`, true},
		{"legacy true", `,"kill_switch":true`, true}, {"legacy false", `,"kill_switch":false`, true},
		{"legacy direct", `,"kill_switch":false,"fallback":"direct"`, true},
		{"conflict", `,"kill_switch":true,"fallback":"direct"`, false}, {"unknown", `,"fallback":"unknown"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(path, []byte(fmt.Sprintf(base, tc.fields)), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := config.Load(path)
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v, error=%v", tc.valid, err)
			}
		})
	}
}

func TestSourceRefreshIntervalConfiguration(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "examples", "gateway.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		field string
		want  time.Duration
		valid bool
	}{
		{"", 15 * time.Minute, true}, {`"source_refresh_interval_seconds":30,`, 30 * time.Second, true},
		{`"source_refresh_interval_seconds":-1,`, 0, false}, {`"source_refresh_interval_seconds":86401,`, 0, false},
	} {
		path := filepath.Join(t.TempDir(), "config.json")
		content := strings.Replace(string(data), "{", "{"+tc.field, 1)
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
		c, err := config.Load(path)
		if (err == nil) != tc.valid {
			t.Fatalf("field %s: %v", tc.field, err)
		}
		if err == nil && c.SourceRefreshInterval() != tc.want {
			t.Fatalf("field %s: interval %v", tc.field, c.SourceRefreshInterval())
		}
	}
}
