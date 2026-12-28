package main

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckConfigurationFromEnvironment(t *testing.T) {
	input, err := os.ReadFile("../../examples/resilient.json")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HURDLY_CONFIG_BASE64", base64.StdEncoding.EncodeToString(input))
	if err := checkConfiguration("--config-env"); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"", "synthetic-secret!", base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", (1<<20)+1)))} {
		t.Setenv("HURDLY_CONFIG_BASE64", value)
		if err := checkConfiguration("--config-env"); err == nil || strings.Contains(err.Error(), "synthetic-secret!") {
			t.Fatal("expected a redacted configuration error")
		}
	}
}

func TestCheckSourceInputOptions(t *testing.T) {
	example, err := os.ReadFile("../../examples/resilient.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, source string
		valid        bool
	}{
		{"environment", `"env_base64":"HURDLY_FIXTURE_SOURCE"`, true},
		{"ambiguous", `"path":"source","env_base64":"HURDLY_FIXTURE_SOURCE"`, false},
		{"missing", `"skip_invalid":true`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := strings.Replace(string(example), `"path": "secrets/nodes.json", "skip_invalid": true`, tc.source, 1)
			t.Setenv("HURDLY_CONFIG_BASE64", base64.StdEncoding.EncodeToString([]byte(input)))
			if err := checkConfiguration("--config-env"); (err == nil) != tc.valid {
				t.Fatalf("unexpected validation result: %v", err)
			}
		})
	}
}

func TestControlCredentialsFromEnvironment(t *testing.T) {
	const token = "synthetic-control-token-0123456789"
	t.Setenv("HURDLY_CONTROL_TOKEN_BASE64", base64.StdEncoding.EncodeToString([]byte(token)))
	if _, got, err := controlSettings(); err != nil || got != token {
		t.Fatal("could not load Base64 control token")
	}
	t.Setenv("HURDLY_CONTROL_TOKEN", token)
	if _, _, err := controlSettings(); err == nil || strings.Contains(err.Error(), token) {
		t.Fatal("expected a redacted conflict error")
	}
}

func TestMixedManagementCredentials(t *testing.T) {
	const token = "synthetic-control-token-0123456789"
	path := filepath.Join(t.TempDir(), "control")
	if err := os.WriteFile(path, []byte(token+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HURDLY_CONTROL_TOKEN_FILE", path)
	if _, got, err := controlSettings(); err != nil || got != token {
		t.Fatal("could not load private file token")
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := controlSettings(); err == nil {
		t.Fatal("accepted a token file readable by other users")
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HURDLY_METRICS_TOKEN_BASE64", base64.StdEncoding.EncodeToString([]byte(token)))
	if _, _, err := startManaged(context.Background(), "", nil); err == nil || !strings.Contains(err.Error(), "must differ") {
		t.Fatal("expected duplicate tokens across input modes to be rejected before starting")
	}
	for _, value := range []string{"", "synthetic-secret!", strings.Repeat("x", 4097)} {
		t.Setenv("HURDLY_METRICS_TOKEN_BASE64", value)
		if _, _, err := startManaged(context.Background(), "", nil); err == nil || strings.Contains(err.Error(), "synthetic-secret!") {
			t.Fatal("expected a redacted metrics credential error")
		}
	}
}
