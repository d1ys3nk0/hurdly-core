package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/d1ys3nk0/hurdly/app/internal/config"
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
		"reference":       strings.Replace(base, `"health_profile":"h"`, `"health_profile":"missing"`, 1),
		"threshold":       strings.Replace(base, `"successes":2`, `"successes":4`, 1),
		"listener":        strings.Replace(base, `"listeners":[`, `"listeners":[{"name":"other","type":"http","listen":"127.0.0.1:1080","pool":"p","policy":"r"},`, 1),
		"username":        strings.Replace(base, `"health_profile":"h"`, `"health_profile":"h","affinity":"username"`, 1),
		"fallback":        strings.Replace(base, `"name":"r"`, `"name":"r","fallback":"direct"`, 1),
		"udp":             strings.Replace(base, `"type":"socks5"`, `"type":"http","udp":true`, 1),
		"unknown":         strings.Replace(base, `"name":"r"`, `"name":"r","secret":"do-not-leak"`, 1),
		"tun username":    strings.Replace(strings.Replace(base, `"health_profile":"h"`, `"health_profile":"h","affinity":"username"`, 1), `"type":"socks5","listen":"127.0.0.1:1080"`, `"type":"tun","authentication":true`, 1),
		"case duplicate":  strings.Replace(base, `"name":"r"`, `"name":"r","kill_switch":true,"Kill_Switch":false`, 1),
		"normalized port": strings.Replace(base, `"listeners":[`, `"listeners":[{"name":"other","type":"http","listen":"127.0.0.1:01080","pool":"p","policy":"r"},`, 1),
		"wildcard":        strings.Replace(base, `"listeners":[`, `"listeners":[{"name":"other","type":"http","listen":"0.0.0.0:1080","pool":"p","policy":"r"},`, 1),
		"duplicate tun":   strings.Replace(base, `"listeners":[`, `"listeners":[{"name":"one","type":"tun","pool":"p","policy":"r"},{"name":"two","type":"tun","pool":"p","policy":"r"},`, 1),
		"duplicate key":   strings.Replace(base, `"name":"r"`, `"name":"r","name":"r"`, 1),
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
