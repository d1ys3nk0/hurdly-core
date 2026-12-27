package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestExportPortablePolicy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	input := `{"sources":[{"name":"s","path":"secret-path"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h"}],"policies":[{"name":"r","fallback":"direct","rules":[{"domain":"Example.COM.","action":"direct"},{"cidr":"192.0.2.0/24","action":"block"}]}],"listeners":[{"name":"l","type":"http","listen":"127.0.0.1:8080","pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]}]}`
	if err := os.WriteFile(path, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}
	out, err := export(path)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Version int    `json:"version"`
		Digest  string `json:"digest"`
		Policy  struct {
			Policies []struct {
				Fallback string `json:"fallback"`
				Rules    []struct {
					Domain string `json:"domain"`
				} `json:"rules"`
			} `json:"policies"`
			Listeners []struct {
				Effective string `json:"effective_fallback"`
			} `json:"listeners"`
		} `json:"policy"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	if got.Version != 1 || !strings.HasPrefix(got.Digest, "sha256:") || got.Policy.Policies[0].Rules[0].Domain != "example.com" || got.Policy.Listeners[0].Effective != "direct" {
		t.Fatalf("unexpected export: %s", out)
	}
	if strings.Contains(string(out), "secret-path") {
		t.Fatal("source path leaked")
	}
	second, err := export(path)
	if err != nil || string(second) != string(out) {
		t.Fatal("unstable export")
	}
}

func TestRejectRawAndInvalidConfiguration(t *testing.T) {
	for _, input := range []string{`{"inbounds":[]}`, `{"policies":[{"name":"x","fallback":"unsafe"}]}`} {
		path := filepath.Join(t.TempDir(), "config.json")
		if err := os.WriteFile(path, []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := export(path); err == nil {
			t.Fatalf("accepted invalid input %s", input)
		}
	}
}

func TestManualPoolSuppressesDirectFallback(t *testing.T) {
	input := `{"sources":[{"name":"s","path":"x"}],"health_profiles":[{"name":"h","rounds":1,"successes":1}],"pools":[{"name":"p","sources":["s"],"health_profile":"h","strategy":"manual"}],"policies":[{"name":"r","fallback":"direct"}],"listeners":[{"name":"l","type":"http","listen":"127.0.0.1:8080","pool":"p","policy":"r","allowed_sources":["127.0.0.0/8"]}]}`
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}
	out, err := export(path)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Policy struct {
			Listeners []struct {
				Effective string `json:"effective_fallback"`
			} `json:"listeners"`
		} `json:"policy"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	if got.Policy.Listeners[0].Effective != "block" {
		t.Fatalf("manual selection widened fallback: %s", out)
	}
}
