package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
)

func TestConfigInitUDP(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := runConfigInit([]string{"init", "--udp"}, &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	var template struct {
		HealthProfiles []struct {
			UDP struct {
				Mode string `json:"mode"`
			} `json:"udp"`
		} `json:"health_profiles"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &template); err != nil {
		t.Fatal(err)
	}
	if len(template.HealthProfiles) != 1 || template.HealthProfiles[0].UDP.Mode != "auto" {
		t.Fatal("template must enable automatic UDP checks")
	}
	path := filepath.Join(t.TempDir(), "gateway.json")
	if err := os.WriteFile(path, stdout.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := config.Load(path); err != nil {
		t.Fatalf("generated configuration: %v", err)
	}
	if !strings.Contains(stderr.String(), "subscription") || !strings.Contains(stderr.String(), "TCP") {
		t.Fatalf("missing setup instructions: %q", stderr.String())
	}
}

func TestConfigInitRejectsUnknownArguments(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := runConfigInit([]string{"init", "--udp", "--unknown"}, &stdout, &stderr); err == nil || stdout.Len() != 0 {
		t.Fatal("invalid arguments must fail without emitting a configuration")
	}
}

func TestUDPContainerExample(t *testing.T) {
	path := filepath.Join("..", "..", "examples", "udp-gateway.json")
	c, err := config.Load(path)
	if err != nil {
		t.Fatalf("container example: %v", err)
	}
	if len(c.Listeners) != 2 || !c.Listeners[1].UDP {
		t.Fatal("container example must enable SOCKS UDP")
	}
}
